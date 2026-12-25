use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ffi::CStr,
    iter::repeat_n,
    mem::replace,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    permits::Permits,
    priority::Priority,
    promise::Promise,
};

use crate::{
    backlog::{Backlog, BacklogFlaw},
    census::{Census, Part},
    channel::Channel,
    identity::Id,
    jobs::{Crew, Job},
    moves::{MoveLedger, new_move_id},
    partition::{Partition, covers, span},
    rate::Rate,
    relocation::{Agenda, Hold, Moment, Order, Relocation},
    relocator::relocate,
    tally::Tally,
    urgency::{Appetite, Motive, Priorities},
    workload::{Busyness, BusynessFlaw, Effort, Labour},
    world::World,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum Setback {
    RemoteTeamNotReady,
    NoHealthyPrimaryTeam,
    NoHealthyRemoteTeam,
    RemoteTeamFull,
    RemoteTeamUnhealthy,
    NoPhysicalShard,
    NothingHealthy,
    Overloaded,
    TooManyAttempts,
}

impl Setback {
    const COUNT: usize = 9;
}

#[derive(Debug, Default)]
pub struct Setbacks([Cell<i64>; Setback::COUNT]);

impl Setbacks {
    pub fn count(&self, setback: Setback) {
        let count = &self.0[setback as usize];
        count.set(count.get() + 1);
    }

    pub fn take(&self, setback: Setback) -> i64 {
        self.0[setback as usize].take()
    }
}

pub struct Mailbox {
    pub orders: Channel<Order>,
    pub located: Channel<Relocation>,
    pub transferred: Channel<Relocation>,
    pub landed: Channel<Relocation>,
    pub settled: Channel<KeyRange>,
    pub inquiries: Channel<Box<dyn FnOnce(i64)>>,
    pub failure: Promise<()>,
}

pub struct Pace {
    announced: Cell<f64>,
    muted: Cell<i64>,
}

pub struct Announcement {
    pub severity: Severity,
    pub muted: i64,
}

impl Pace {
    pub fn announce(&self, now: f64) -> Announcement {
        let muted = self.muted.get();
        match now - self.announced.get() < 1.0 {
            true => {
                self.muted.set(muted + 1);
                Announcement {
                    severity: Severity::Debug,
                    muted: muted + 1,
                }
            }
            false => {
                self.announced.set(now);
                self.muted.set(0);
                Announcement {
                    severity: Severity::Info,
                    muted,
                }
            }
        }
    }
}

pub struct Flights {
    pub planned: Partition<Option<Relocation>>,
    pub copied: Agenda,
    pub active: i64,
}

impl Flights {
    pub fn commit(&mut self, relocation: &Relocation) {
        let segment = self.planned.containing(relocation.keys.begin());
        assert!(
            segment.range() == relocation.keys,
            "a relocation owns its whole range"
        );
        let flight = self.flight(&relocation.keys);
        assert!(
            flight.trace == relocation.trace,
            "a relocation owns its range alone"
        );
        flight.hold = Hold::Committed;
    }

    pub fn flight(&mut self, keys: &KeyRange) -> &mut Relocation {
        self.planned
            .value_mut(keys.begin())
            .as_mut()
            .expect("a relocation is in flight")
    }
}

struct Workers {
    fetches: Partition<Option<Job>>,
    flights: Partition<Option<Job>>,
}

fn live(job: &Option<Job>) -> bool {
    job.as_ref().is_some_and(Job::is_running)
}

enum Verdict {
    Overlapped,
    Crowded,
    Clear,
}

pub struct RelocationQueue<W: World> {
    pub world: W,
    pub priorities: Priorities,
    pub effort: Effort,
    pub tally: Tally,
    pub moves: Rc<MoveLedger<W>>,
    pub crew: Crew,
    pub mailbox: Mailbox,
    pub pace: Pace,
    pub setbacks: Setbacks,
    pub reused_shards: Cell<i64>,
    pub created_shards: Cell<i64>,
    pub flights: RefCell<Flights>,
    pub labour: RefCell<Labour>,
    pub census: RefCell<Census>,
    pub rate: RefCell<Rate>,
    pub backlog: RefCell<Backlog>,
    last_sources: RefCell<BTreeMap<Id, f64>>,
    workers: RefCell<Workers>,
    fetching: Rc<Permits<W>>,
}

fn problem(kind: &'static CStr, problem: &'static str) -> Event {
    Event::error(kind).unnamed().detail(c"Problem", problem)
}

pub fn whole() -> KeyRange {
    span(&Bytes::new(), &Bytes::from_static(b"\xff\xff"))
}

impl<W: World> RelocationQueue<W> {
    pub fn new(world: W) -> Rc<Self> {
        let whole = whole();
        let tuning = world.tuning().clone();
        let priorities =
            Priorities::new(tuning.urgencies).expect("every motive has its own urgency");
        Rc::new(Self {
            effort: Effort::new(&tuning),
            tally: Tally::new(priorities.clone()),
            moves: MoveLedger::new(world.clone(), &whole),
            crew: Crew::default(),
            mailbox: Mailbox {
                orders: Channel::default(),
                located: Channel::default(),
                transferred: Channel::default(),
                landed: Channel::default(),
                settled: Channel::default(),
                inquiries: Channel::default(),
                failure: Promise::default(),
            },
            pace: Pace {
                announced: Cell::new(0.0),
                muted: Cell::new(0),
            },
            setbacks: Setbacks::default(),
            reused_shards: Cell::new(0),
            created_shards: Cell::new(0),
            flights: RefCell::new(Flights {
                planned: Partition::new(&whole, None),
                copied: Agenda::default(),
                active: 0,
            }),
            labour: RefCell::default(),
            census: RefCell::default(),
            rate: RefCell::new(Rate::new(
                tuning.rate_interval,
                tuning.window_samples as usize,
                world.now(),
            )),
            backlog: RefCell::new(Backlog::new(&whole)),
            last_sources: RefCell::default(),
            workers: RefCell::new(Workers {
                fetches: Partition::new(&whole, None),
                flights: Partition::new(&whole, None),
            }),
            fetching: Permits::new(world.clone(), i64::from(tuning.source_fetches)),
            priorities,
            world,
        })
    }

    pub fn relocation(&self, order: &Order) -> Relocation {
        let trace = match order.trace {
            Id::NONE => self.world.random_id(),
            trace => trace,
        };
        let start = Moment(self.world.now());
        Relocation {
            trace,
            ..Relocation::new(order, &self.priorities, start)
        }
    }

    pub fn request(self: &Rc<Self>, relocation: Relocation) -> Vec<Id> {
        let revision = self.backlog.borrow_mut().request(
            relocation,
            &self.priorities,
            &self.tally,
            &self.world,
        );
        self.employ(&revision.disturbed, None, |workers| &mut workers.fetches);
        revision.seeking.into_iter().for_each(|relocation| {
            let keys = relocation.keys.clone();
            let job = Job::start(locate(self.clone(), relocation));
            self.employ(&keys, Some(job), |workers| &mut workers.fetches);
        });
        revision.freed
    }

    pub fn accept(&self, located: &Relocation) {
        self.backlog.borrow_mut().located(located);
        self.used_as_sources(&located.sources);
        self.census
            .borrow_mut()
            .count(&located.sources, located.cause, Part::QueuedSource);
    }

    pub fn launch(self: &Rc<Self>, candidates: Agenda) {
        let began = self.world.now();
        candidates
            .into_iter()
            .for_each(|relocation| self.consider(relocation));
        let elapsed = self.world.now() - began;
        if elapsed > 0.001 && self.world.uniform() < 0.001 {
            self.world.report(
                Event::new(Severity::Alarm, c"LaunchingQueueSlowx1000")
                    .unnamed()
                    .detail(c"Elapsed", elapsed),
            );
        }
        self.validate();
    }

    pub fn used_as_sources(&self, servers: &[Id]) {
        self.last_sources.borrow_mut().extend(
            servers
                .iter()
                .copied()
                .zip(repeat_n(self.world.now(), servers.len())),
        );
    }

    pub fn is_throttled(&self, servers: &[Id]) -> bool {
        let tuning = self.world.tuning();
        let last = self.last_sources.borrow();
        servers.iter().any(|server| {
            last.get(server).is_some_and(|last| {
                (self.world.now() - last) * f64::from(tuning.read_moves_per_source)
                    < tuning.metrics_interval
            })
        })
    }

    pub fn dismiss(&self) {
        let whole = whole();
        self.moves.dismiss(&whole);
        self.discharge(&whole, |workers| &mut workers.flights);
        self.discharge(&whole, |workers| &mut workers.fetches);
        self.crew.dismiss();
    }

    pub fn validate(&self) {
        if self.world.is_suspicious() {
            self.flaws()
                .into_iter()
                .for_each(|flaw| self.world.report(flaw));
            let backlog = self.backlog.borrow();
            assert_eq!(
                backlog.len(),
                backlog.counted(),
                "every queued relocation is counted"
            );
            assert_eq!(
                self.flights.borrow().active + backlog.len(),
                self.tally.total(),
                "every relocation is tallied until it ends"
            );
        }
    }

    fn flaws(&self) -> Vec<Event> {
        let (backlog, flights, labour, workers) = (
            self.backlog.borrow(),
            self.flights.borrow(),
            self.labour.borrow(),
            self.workers.borrow(),
        );
        let (backlog, labour) = (&*backlog, &*labour);
        let queued = backlog.flaws().map(|flaw| match flaw {
            BacklogFlaw::SeekingWithSources => problem(
                c"DDQueueValidateError1",
                "relocates in the fetching queue do not have src servers yet",
            ),
            BacklogFlaw::SeekingWithWork => problem(
                c"DDQueueValidateError2",
                "relocates in the fetching queue do not have a work factor yet",
            ),
            BacklogFlaw::SeekingUnmapped => problem(
                c"DDQueueValidateError3",
                "relocates in the fetching queue are in the queueMap",
            ),
        });
        let flown = flights.planned.segments().flat_map(|segment| {
            let range = segment.range();
            let aloft = live(workers.flights.containing(segment.begin).value);
            segment.value.iter().flat_map(move |flight| {
                let rank = flight.rank();
                let sources = flight.sources.iter().flat_map(|id| {
                    [
                        (!labour.sources.knows(*id)).then(|| {
                            problem(
                                c"DDQueueValidateError8",
                                "each server in the inFlight map is in the busymap",
                            )
                        }),
                        backlog.is_waiting(*id, &rank).then(|| {
                            problem(
                                c"DDQueueValidateError9",
                                "relocate data that is inFlight is not also in the queue",
                            )
                        }),
                    ]
                });
                let destinations = flight.destinations.iter().map(|id| {
                    (!labour.destinations.knows(*id)).then(|| {
                        problem(
                            c"DDQueueValidateError10",
                            "each server in the inFlight map is in the destBusymap",
                        )
                    })
                });
                let whole_flight = [
                    flight.sources.is_empty().then(|| {
                        problem(
                            c"DDQueueValidateError11",
                            "in flight relocates have source servers",
                        )
                    }),
                    (aloft && flight.keys != range).then(|| {
                        problem(
                            c"DDQueueValidateError12",
                            "the key range in the inFlight map matches the key range in the RelocateData message",
                        )
                    }),
                    (!aloft && flight.hold == Hold::Revocable).then(|| {
                        problem(
                            c"DDQueueValidateError13",
                            "key range is cancellable but not in flight!",
                        )
                        .detail(c"Range", &range)
                    }),
                ];
                sources
                    .chain(destinations)
                    .chain(whole_flight)
                    .flatten()
                    .collect::<Vec<_>>()
            })
        });
        let ledgers = [
            (
                &labour.sources,
                c"DDQueueValidateError14",
                c"DDQueueValidateError15",
            ),
            (
                &labour.destinations,
                c"DDQueueValidateError16",
                c"DDQueueValidateError17",
            ),
        ];
        let worked = ledgers.iter().flat_map(|(workload, ascending, negative)| {
            workload
                .ledgers()
                .flat_map(Busyness::flaws)
                .map(|flaw| match flaw {
                    BusynessFlaw::Ascending { level, value, next } => {
                        problem(ascending, "ascending ledger problem")
                            .detail(c"LedgerLevel", level)
                            .detail(c"LedgerValueA", i64::from(value))
                            .detail(c"LedgerValueB", i64::from(next))
                    }
                    BusynessFlaw::Negative { level, value } => {
                        problem(negative, "negative ascending problem")
                            .detail(c"LedgerLevel", level)
                            .detail(c"LedgerValue", i64::from(value))
                    }
                })
        });
        queued.chain(flown).chain(worked).collect()
    }

    fn consider(self: &Rc<Self>, mut relocation: Relocation) {
        match self.verdict(&relocation) {
            Verdict::Overlapped => assert!(
                relocation.restored.is_none(),
                "a restored relocation overlaps nothing"
            ),
            Verdict::Crowded => {}
            Verdict::Clear => {
                if relocation.restored.is_none() {
                    self.backlog.borrow_mut().launched(&relocation, &self.world);
                    self.tally.finish(&relocation);
                }
                relocation.appetite = self.live_appetite(&relocation);
                self.take_off(relocation);
            }
        }
    }

    fn verdict(&self, relocation: &Relocation) -> Verdict {
        let flights = self.flights.borrow();
        let workers = self.workers.borrow();
        let keys = &relocation.keys;
        let unhealthy = self.priorities.urgency(Motive::TeamUnhealthy);
        let overlapped = relocation.claims.health < unhealthy
            && flights.planned.intersecting(keys).any(|segment| {
                segment.value.as_ref().is_some_and(|flight| {
                    flights.copied.contains(&flight.rank())
                        && live(workers.flights.containing(segment.begin).value)
                        && !covers(keys, &segment.range())
                        && flight.urgency >= relocation.urgency
                })
            });
        let superseded: Vec<Relocation> = flights
            .planned
            .contained(keys)
            .filter_map(|segment| segment.value.as_ref())
            .filter(|flight| flight.hold == Hold::Revocable)
            .cloned()
            .collect();
        let fits = || {
            let work = self.effort.of_source(relocation, &self.priorities);
            relocation.restored.is_some()
                || self.labour.borrow().can_leave(
                    relocation,
                    work,
                    self.effort.spare_servers,
                    &superseded,
                )
        };
        match overlapped {
            true => Verdict::Overlapped,
            false if fits() => Verdict::Clear,
            false => Verdict::Crowded,
        }
    }

    fn live_appetite(&self, relocation: &Relocation) -> Appetite {
        let workers = self.workers.borrow();
        self.flights
            .borrow()
            .planned
            .intersecting(&relocation.keys)
            .filter(|segment| live(workers.flights.containing(segment.begin).value))
            .filter_map(|segment| segment.value.as_ref())
            .fold(relocation.appetite, |appetite, flight| {
                appetite.max(flight.appetite)
            })
    }

    fn take_off(self: &Rc<Self>, relocation: Relocation) {
        let affected = self.disturbed_flights(&relocation.keys);
        let hull = span(affected[0].begin(), affected[affected.len() - 1].end());
        self.employ(&hull, None, |workers| &mut workers.flights);
        let cleared = match self.world.tuning().encoded_locations.is_on() {
            true => Job::start(self.moves.clone().clear(relocation.keys.clone())),
            false => Job::start(async { Ok(()) }),
        };
        self.flights
            .borrow_mut()
            .planned
            .assign(&relocation.keys, Some(relocation.clone()));
        affected.into_iter().for_each(|keys| {
            let shard = self.prepare(keys, &relocation);
            let keys = shard.keys.clone();
            let job = Job::start(relocate(self.clone(), shard, cleared.clone()));
            self.employ(&keys, Some(job), |workers| &mut workers.flights);
        });
    }

    fn prepare(&self, keys: KeyRange, launched: &Relocation) -> Relocation {
        let held = self.flights.borrow_mut().flight(&keys).clone();
        let tuning = self.world.tuning();
        let resumed = launched
            .restored
            .as_ref()
            .filter(|_| keys == launched.keys)
            .map(|restored| restored.mover);
        let mover = resumed.unwrap_or_else(|| {
            match (
                tuning.encoded_locations.is_on(),
                tuning.physical_shards.is_on(),
            ) {
                (false, _) => Id::ANONYMOUS_MOVE,
                (true, true) => Id::NONE,
                (true, false) => {
                    let mover = new_move_id(&self.world, self.world.random_bits());
                    self.world.report(
                        Event::info(c"NewDataMoveWithRandomDestID")
                            .unnamed()
                            .detail(c"DataMoveID", mover.to_string())
                            .detail(c"Range", &keys)
                            .detail(c"Reason", held.cause.name())
                            .detail(c"DataMoveReason", held.motive as i64),
                    );
                    mover
                }
            }
        });
        let mut shard = Relocation {
            keys,
            mover,
            restored: held.restored.clone().filter(|_| resumed.is_some()),
            ..held
        };
        let work = self.effort.of_source(&shard, &self.priorities);
        self.labour.borrow_mut().depart(&mut shard, work);
        let active = {
            let mut flights = self.flights.borrow_mut();
            flights.active += 1;
            *flights.flight(&shard.keys) = shard.clone();
            flights.active
        };
        let kind = c"InFlightRelocationChange";
        self.world
            .mention(Event::new(Severity::Verbose, kind), |event| {
                event
                    .unnamed()
                    .detail(c"Launch", shard.mover)
                    .detail(c"Total", active)
            });
        self.tally.begin(&shard);
        shard
    }

    fn disturbed_flights(&self, keys: &KeyRange) -> Vec<KeyRange> {
        let workers = self.workers.borrow();
        workers
            .flights
            .affected(keys)
            .into_iter()
            .filter(|range| range == keys || live(workers.flights.containing(range.begin()).value))
            .collect()
    }

    fn employ(
        &self,
        keys: &KeyRange,
        job: Option<Job>,
        roster: impl FnOnce(&mut Workers) -> &mut Partition<Option<Job>>,
    ) {
        let replaced = roster(&mut self.workers.borrow_mut()).assign(keys, job);
        drop(replaced);
    }

    fn discharge(
        &self,
        whole: &KeyRange,
        roster: impl FnOnce(&mut Workers) -> &mut Partition<Option<Job>>,
    ) {
        let vacant = Partition::new(whole, None);
        let discharged = replace(roster(&mut self.workers.borrow_mut()), vacant);
        drop(discharged);
    }
}

async fn locate<W: World>(
    queue: Rc<RelocationQueue<W>>,
    relocation: Relocation,
) -> Result<(), Fault> {
    let world = &queue.world;
    let rest = match queue.priorities.motive(relocation.urgency) {
        Some(Motive::MergeShard) => world.pause(0.5, Priority::DATA_DISTRIBUTION_VERY_LOW),
        _ => world.pause(0.0001, Priority::DATA_DISTRIBUTION_LAUNCH),
    };
    rest.await?;
    let _permit = queue
        .fetching
        .clone()
        .take(1, Priority::DATA_DISTRIBUTION_LAUNCH)
        .await?;
    let sources = world.sources(&relocation.keys).await?;
    queue.mailbox.located.send(Relocation {
        sources: sources.holding,
        complete_sources: sources.complete,
        ..relocation
    });
    Ok(())
}
