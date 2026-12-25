use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ffi::CStr,
    rc::Rc,
};

use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Hosted, Operation},
};
use crustacean_shard_movement::{
    database::Transaction,
    identity::Id,
    jobs::Job,
    lease::Lease,
    mover::{Mover, tag_book},
    partition::{Partition, covers},
    queue::whole,
    reasons::{
        AUDIT_CANCELLED, AUDIT_FAILED, AUDIT_LIMIT_EXCEEDED, AUDIT_MISMATCH, AUDIT_NOT_CANCELLED,
        NOT_IMPLEMENTED, TIMED_OUT,
    },
    region_map::{RegionMap, covered},
    scrub::{
        comparison::{Mismatch, coalesced},
        desk::{Desk, Opening, Order},
        office::{
            Census, Coverage, Exam, Examinee, Extent, Holding, Office, Place, Property, Review,
            Role, ScrubRules,
        },
        record::{Engine, Kind, Phase, Record, Stretch},
    },
    tuning::Switch,
};
use futures::FutureExt;

use crate::{
    clock::Clock,
    registry::{FakeMover, FakeTransaction, cell},
    trial::{CELLS, Trial, finish, server},
};

const MEMBERS: u64 = 5;
const REMOVED: u64 = 6;
const TWIN: u64 = 7;
const STRANGER: u64 = 50;
const WANTED: Engine = Engine(2);
const OTHER: Engine = Engine(1);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Flaw {
    Absent,
    At(usize),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Ruin {
    Absent,
    Total,
}

type Answers = Rc<RefCell<Vec<Result<Id, Fault>>>>;
type Progress = BTreeMap<(Id, Option<Id>), Partition<Phase>>;

struct Bureau {
    mover: FakeMover,
    clock: Clock,
    lease: Lease,
    rules: ScrubRules,
    flaw: Flaw,
    ruin: Ruin,
    records: RefCell<BTreeMap<Id, Record>>,
    progress: RefCell<Progress>,
    examining: Cell<i32>,
    examined: Cell<u64>,
    begun: Cell<u64>,
}

#[derive(Clone)]
struct FakeOffice(Rc<Bureau>);

#[derive(Clone, Debug)]
struct FakeServer(u64);

struct Examining(FakeOffice);

impl Examining {
    fn enter(office: &FakeOffice) -> Self {
        let Bureau {
            examining, rules, ..
        } = office.0.as_ref();
        examining.set(examining.get() + 1);
        assert!(examining.get() <= rules.tasks, "the budget bounds the work");
        Self(office.clone())
    }
}

impl Drop for Examining {
    fn drop(&mut self) {
        let examining = &self.0.0.examining;
        examining.set(examining.get() - 1);
    }
}

impl Examinee for FakeServer {
    fn id(&self) -> Id {
        server(self.0)
    }

    fn role(&self) -> Role {
        match self.0 {
            TWIN => Role::Twin,
            _ => Role::Storage,
        }
    }
}

impl FakeOffice {
    fn new(trial: &Trial, flaw: Flaw, ruin: Ruin) -> Self {
        Self(Rc::new(Bureau {
            mover: trial.mover.clone(),
            clock: trial.clock.clone(),
            lease: trial.lease,
            rules: ScrubRules {
                tasks: 1 + trial.dice.below(4) as i32,
                retries: match ruin {
                    Ruin::Absent => 1000,
                    Ruin::Total => 4,
                },
                bytes_per_second: 1000,
                verbose: Switch::On,
            },
            flaw,
            ruin,
            records: RefCell::default(),
            progress: RefCell::default(),
            examining: Cell::new(0),
            examined: Cell::new(0),
            begun: Cell::new(0),
        }))
    }

    fn phase(&self, id: Id) -> Phase {
        self.0.records.borrow()[&id].phase
    }

    fn spoils(&self, keys: &KeyRange) -> bool {
        match self.0.flaw {
            Flaw::Absent => false,
            Flaw::At(place) => keys.contains(&cell(place)),
        }
    }

    fn mark(&self, audit: Id, on: Option<Id>, keys: &KeyRange, phase: Phase) {
        let mut progress = self.0.progress.borrow_mut();
        let entry = progress.entry((audit, on));
        let map = entry.or_insert_with(|| Partition::new(&whole(), Phase::Unexamined));
        map.assign(keys, phase);
    }

    fn stretches(&self, audit: Id, on: Option<Id>, keys: &KeyRange, most: usize) -> Vec<Stretch> {
        assert!(covers(&whole(), keys), "the audit stays in range");
        let progress = self.0.progress.borrow();
        progress.get(&(audit, on)).map_or_else(
            || {
                vec![Stretch {
                    keys: keys.clone(),
                    phase: Phase::Unexamined,
                }]
            },
            |map| {
                map.intersecting(keys)
                    .take(most)
                    .map(|segment| Stretch {
                        keys: segment
                            .range()
                            .since(keys.begin().max(segment.range().begin()))
                            .until(keys.end().min(segment.range().end())),
                        phase: *segment.value,
                    })
                    .collect()
            },
        )
    }

    fn answer<T: Clone + 'static>(&self, value: T) -> Operation<T> {
        let clock = &self.0.clock;
        match clock.storms(40) {
            true => clock.after(0.1, || Err(Fault::genuine(TIMED_OUT))),
            false => clock.soon(value),
        }
    }

    fn check_covered(&self, record: &Record, on: Option<Id>, keys: &KeyRange) {
        let stretches = self.stretches(record.id, on, keys, usize::MAX);
        let unexamined = stretches
            .iter()
            .filter(|stretch| stretch.phase == Phase::Unexamined);
        assert_eq!(unexamined.count(), 0, "a sound audit examines every key");
    }
}

impl Hosted for FakeOffice {
    type Host = Clock;

    fn host(&self) -> &Clock {
        &self.0.clock
    }
}

impl Office for FakeOffice {
    type Database = FakeMover;
    type Server = FakeServer;

    fn id(&self) -> Id {
        Id([99, 1])
    }

    fn lease(&self) -> Lease {
        self.0.lease
    }

    fn rules(&self) -> &ScrubRules {
        &self.0.rules
    }

    fn database(&self) -> &FakeMover {
        &self.0.mover
    }

    fn resume(&self, _lease: Lease) -> Operation<Vec<Record>> {
        let records = self.0.records.borrow();
        let running = records
            .values()
            .filter(|record| record.phase == Phase::Running);
        self.0.clock.soon(running.cloned().collect())
    }

    fn begin(&self, record: &Record, _lease: Lease) -> Operation<Id> {
        let (office, record) = (self.clone(), record.clone());
        self.0.clock.after(0.05, move || {
            let begun = &office.0.begun;
            begun.set(begun.get() + 1);
            let id = Id([begun.get(), 5]);
            let record = Record { id, ..record };
            office.0.records.borrow_mut().insert(id, record);
            Ok(id)
        })
    }

    fn save(&self, record: &Record, _lease: Lease, _occasion: &'static CStr) -> Operation<()> {
        let (office, record) = (self.clone(), record.clone());
        let lost = self.0.clock.storms(10);
        self.0.clock.after(0.05, move || match lost {
            true => Err(Fault::genuine(TIMED_OUT)),
            false => {
                let mut records = office.0.records.borrow_mut();
                let kept = records.get_mut(&record.id);
                *kept.ok_or(Fault::genuine(AUDIT_CANCELLED))? = record;
                Ok(())
            }
        })
    }

    fn withdraw(&self, _kind: Kind, id: Id) -> Operation<()> {
        let removed = self.0.records.borrow_mut().remove(&id);
        let outcome = removed
            .map(|_| ())
            .ok_or(Fault::genuine(ErrorCode::KEY_TOO_LARGE));
        self.0.clock.after(0.05, move || outcome)
    }

    fn prune(&self, _kind: Kind, _latest: Id) {}

    fn note(&self, record: &Record) -> Operation<()> {
        let (office, record) = (self.clone(), record.clone());
        let lost = self.0.clock.storms(20);
        self.0.clock.after(0.05, move || match lost {
            true => Err(Fault::genuine(TIMED_OUT)),
            false => {
                office.mark(record.id, None, &record.keys, record.phase);
                Ok(())
            }
        })
    }

    fn progress(&self, record: &Record, keys: &KeyRange) -> Operation<Vec<Stretch>> {
        self.answer(self.stretches(record.id, None, keys, 3))
    }

    fn progress_on(&self, server: Id, record: &Record, keys: &KeyRange) -> Operation<Vec<Stretch>> {
        self.answer(self.stretches(record.id, Some(server), keys, 3))
    }

    fn coverage(&self, record: &Record, keys: &KeyRange) -> Operation<Coverage> {
        let stretches = self.stretches(record.id, None, keys, usize::MAX);
        self.answer(coverage(&stretches))
    }

    fn coverage_on(&self, server: Id, record: &Record, keys: &KeyRange) -> Review {
        let stretches = self.stretches(record.id, Some(server), keys, usize::MAX);
        Review {
            released: self.0.clock.soon(()),
            coverage: self.answer(coverage(&stretches)),
        }
    }

    fn servers(&self) -> Operation<Vec<FakeServer>> {
        self.answer((1..=TWIN).map(FakeServer).collect())
    }

    fn places(&self, keys: &KeyRange) -> Operation<Vec<Place<FakeServer>>> {
        let places = (0..CELLS)
            .map(|place| match place + 1 {
                CELLS => whole().since(&cell(place)),
                next => whole().since(&cell(place)).until(&cell(next)),
            })
            .enumerate()
            .filter(|(_, held)| held.begin() < keys.end() && keys.begin() < held.end())
            .take(4)
            .map(|(place, held)| {
                let member = |step: usize| FakeServer((place + step) as u64 % MEMBERS + 1);
                Place {
                    keys: held
                        .since(keys.begin().max(held.begin()))
                        .until(keys.end().min(held.end())),
                    groups: vec![vec![member(0), member(1)], vec![member(2)]],
                }
            });
        self.answer(places.collect())
    }

    fn engine(&self, server: &FakeServer) -> Operation<Result<Engine, Fault>> {
        self.0.clock.soon(match server.0 {
            1 => Err(Fault::genuine(TIMED_OUT)),
            2 => Ok(WANTED),
            _ => Ok(OTHER),
        })
    }

    fn examine(&self, server: &FakeServer, exam: &Exam) -> Operation<()> {
        let on = (exam.kind == Kind::Servers).then_some(server.id());
        assert!(!exam.targets.contains(&server.id()));
        assert!(covers(&whole(), &exam.keys), "the audit stays in range");
        let (office, exam) = (self.clone(), exam.clone());
        let examining = Examining::enter(self);
        self.0.examined.set(self.0.examined.get() + 1);
        let clock = &self.0.clock;
        let ruined = self.0.ruin == Ruin::Total || server.0 == REMOVED;
        let lost = ruined || clock.storms(6);
        let after = clock.uniform() * 3.0;
        let answer = clock.after(after, move || match (lost, office.spoils(&exam.keys)) {
            (true, _) => Err(Fault::genuine(TIMED_OUT)),
            (false, true) => {
                office.mark(exam.audit, on, &exam.keys, Phase::Mismatched);
                Err(Fault::genuine(AUDIT_MISMATCH))
            }
            (false, false) => {
                office.mark(exam.audit, on, &exam.keys, Phase::Complete);
                Ok(())
            }
        });
        async move {
            let _examining = examining;
            answer.await
        }
        .boxed_local()
    }

    fn is_removed(&self, id: Id) -> Operation<bool> {
        if id == server(REMOVED) {
            self.mark(Id([1, 5]), Some(id), &whole(), Phase::Complete);
        }
        self.0.clock.soon(id == server(REMOVED))
    }

    fn key_servers(&self, transaction: &FakeTransaction, keys: &KeyRange) -> Operation<Census> {
        let (office, transaction, keys) = (self.clone(), transaction.clone(), keys.clone());
        async move {
            let mover = &office.0.mover;
            let regions = RegionMap::key_servers()
                .read(&transaction, &keys, mover.rules().portion())
                .await?;
            let book = tag_book(mover, &transaction).await?;
            let version = transaction.read_version().await?;
            let mut held: BTreeMap<Id, Vec<KeyRange>> = BTreeMap::new();
            for region in &regions {
                let servers = book.decode(&region.value)?.servers();
                servers
                    .into_iter()
                    .for_each(|server| held.entry(server).or_default().push(region.keys.clone()));
            }
            if office.spoils(&covered(&regions)) {
                held.insert(server(STRANGER), vec![covered(&regions)]);
            }
            Ok(Census {
                extent: extent(covered(&regions), version, regions.len()),
                holdings: held
                    .into_iter()
                    .map(|(server, keys)| Holding { server, keys })
                    .collect(),
            })
        }
        .boxed_local()
    }

    fn server_keys(
        &self,
        transaction: &FakeTransaction,
        server: Id,
        keys: &KeyRange,
    ) -> Operation<Property> {
        let (office, transaction, keys) = (self.clone(), transaction.clone(), keys.clone());
        async move {
            let portion = office.0.mover.rules().portion();
            let map = RegionMap::server_keys(server);
            let regions = map.read(&transaction, &keys, portion).await?;
            let version = transaction.read_version().await?;
            let owned = regions.iter().filter(|region| {
                crustacean_shard_movement::placement::Holding::decode(&region.value)
                    .is_ok_and(|holding| holding.is_assigned())
            });
            Ok(Property {
                holding: Holding {
                    server,
                    keys: owned.map(|region| region.keys.clone()).collect(),
                },
                extent: extent(covered(&regions), version, regions.len()),
            })
        }
        .boxed_local()
    }
}

fn extent(keys: KeyRange, version: Version, regions: usize) -> Extent {
    Extent {
        keys,
        version,
        bytes: 40 * regions as i64,
    }
}

fn coverage(stretches: &[Stretch]) -> Coverage {
    let unexamined = |stretch: &Stretch| stretch.phase == Phase::Unexamined;
    match stretches.iter().any(unexamined) {
        true => Coverage::Partial,
        false => Coverage::Complete,
    }
}

fn order(trial: &Trial, kind: Kind) -> Order {
    Order {
        kind,
        keys: trial.keys(),
        engine: match kind {
            Kind::Regions | Kind::Replicas => [Engine::ANY, WANTED][trial.dice.below(2) as usize],
            Kind::Locations | Kind::Servers => Engine::ANY,
        },
    }
}

fn asked(
    clock: &Clock,
    desk: &Desk<FakeOffice>,
    order: &Order,
) -> Result<Result<Id, Fault>, Fault> {
    let answers = Answers::default();
    let place = answers.clone();
    let answer = Box::new(move |answer| place.borrow_mut().push(answer));
    let job = Job::start(desk.clone().request(order.clone(), answer));
    finish(clock, &job)?;
    let answered = answers.borrow().first().copied();
    Ok(answered.expect("a request that ends is answered"))
}

fn opened(clock: &Clock, office: &FakeOffice) -> Desk<FakeOffice> {
    let desk = Desk::new(office.clone());
    assert_eq!(desk.open(), Opening::Closed);
    assert_eq!(desk.open(), Opening::Opened);
    finish(clock, &Job::start(desk.clone().resume())).expect("the audits resume");
    desk
}

fn launched(clock: &Clock, office: &FakeOffice, order: &Order) -> (Desk<FakeOffice>, Id) {
    let desk = opened(clock, office);
    match asked(clock, &desk, order) {
        Ok(answer) => (desk, answer.expect("an audit starts")),
        Err(fault) => {
            assert_eq!(fault.code, AUDIT_FAILED);
            (opened(clock, office), Id([1, 5]))
        }
    }
}

fn check_audit(seed: u64, kind: Kind, flaw: Flaw) {
    let trial = Trial::begin(seed);
    let office = FakeOffice::new(&trial, flaw, Ruin::Absent);
    let order = order(&trial, kind);
    let (_desk, id) = launched(&trial.clock, &office, &order);
    trial.clock.run_for(4000.0);
    let record = office.0.records.borrow()[&id].clone();
    let relevant = match (kind, order.engine, flaw) {
        (_, _, Flaw::Absent) => false,
        (Kind::Locations | Kind::Servers, _, _) => true,
        (_, Engine::ANY, _) => office.spoils(&order.keys),
        (_, _, Flaw::At(place)) => {
            let members = [0, 1, 2].map(|step| (place as u64 + step) % MEMBERS + 1);
            assert!(kind != Kind::Replicas || record.phase != Phase::Running);
            match kind {
                Kind::Replicas => office.spoils(&order.keys) && members.contains(&2),
                _ => record.phase == Phase::Mismatched,
            }
        }
    };
    let expected = match relevant {
        true => Phase::Mismatched,
        false => Phase::Complete,
    };
    assert_eq!(record.phase, expected, "{kind:?} with seed {seed}");
    let whole = whole();
    match (expected, kind) {
        (Phase::Complete, Kind::Servers) => (1..=MEMBERS)
            .for_each(|number| office.check_covered(&record, Some(server(number)), &whole)),
        (Phase::Complete, Kind::Locations) => office.check_covered(&record, None, &whole),
        (Phase::Complete, _) => office.check_covered(&record, None, &order.keys),
        _ => {}
    }
    assert_eq!(office.0.examining.get(), 0);
    if flaw == Flaw::Absent {
        assert_eq!(trial.clock.faults(), Vec::<String>::new());
    }
}

#[test]
fn a_sound_audit_examines_every_key_and_completes() {
    (0..200).for_each(|seed| {
        Kind::ALL
            .into_iter()
            .for_each(|kind| check_audit(seed, kind, Flaw::Absent));
    });
}

#[test]
fn a_flaw_ends_an_audit_with_a_mismatch() {
    (0..200).for_each(|seed| {
        let flaw = Flaw::At(seed as usize % CELLS);
        Kind::ALL
            .into_iter()
            .for_each(|kind| check_audit(seed, kind, flaw));
    });
}

#[test]
fn an_audit_that_never_succeeds_ends_as_failed() {
    (0..20).for_each(|seed| {
        [Kind::Regions, Kind::Replicas, Kind::Servers]
            .into_iter()
            .for_each(|kind| {
                let trial = Trial::begin(seed);
                trial.clock.calm();
                let office = FakeOffice::new(&trial, Flaw::Absent, Ruin::Total);
                let order = Order {
                    engine: Engine::ANY,
                    ..order(&trial, kind)
                };
                let (_desk, id) = launched(&trial.clock, &office, &order);
                trial.clock.run_for(4000.0);
                assert_eq!(office.phase(id), Phase::Failed);
                assert_eq!(office.0.examining.get(), 0);
            });
    });
}

#[test]
fn a_running_audit_is_shared_and_blocks_wider_ones() {
    (0..200).for_each(|seed| {
        let trial = Trial::begin(seed);
        trial.clock.calm();
        let office = FakeOffice::new(&trial, Flaw::Absent, Ruin::Absent);
        let narrow = Order {
            kind: Kind::Replicas,
            keys: whole().since(&cell(2)).until(&cell(9)),
            engine: Engine::ANY,
        };
        let (desk, id) = launched(&trial.clock, &office, &narrow);
        if office.phase(id) == Phase::Running {
            let inner = Order {
                keys: narrow.keys.since(&cell(4)),
                ..narrow.clone()
            };
            assert!(covers(&narrow.keys, &inner.keys));
            let wide = Order {
                keys: whole(),
                ..narrow.clone()
            };
            let answers: Vec<Result<Id, Fault>> = [&inner, &wide]
                .map(|order| {
                    let answers = Answers::default();
                    let place = answers.clone();
                    let answer = Box::new(move |answer| place.borrow_mut().push(answer));
                    let job = Job::start(desk.clone().request(order.clone(), answer));
                    let answered = answers.borrow().first().copied();
                    assert!(!job.is_running());
                    answered.expect("a running audit answers at once")
                })
                .to_vec();
            let refusal = Err(Fault::genuine(AUDIT_LIMIT_EXCEEDED));
            assert_eq!(answers, [Ok(id), refusal]);
        }
        trial.clock.run_for(4000.0);
        assert_eq!(office.phase(id), Phase::Complete);
        let nothing = Order {
            keys: narrow.keys.since(narrow.keys.end()),
            ..narrow
        };
        let refusal = asked(&trial.clock, &desk, &nothing).expect("the desk stays open");
        assert_eq!(refusal, Err(Fault::genuine(AUDIT_FAILED)));
    });
}

#[test]
fn a_cancelled_audit_stops_asking() {
    (0..200).for_each(|seed| {
        Kind::ALL.into_iter().for_each(|kind| {
            let trial = Trial::begin(seed);
            trial.clock.calm();
            let office = FakeOffice::new(&trial, Flaw::Absent, Ruin::Absent);
            let (desk, id) = launched(&trial.clock, &office, &order(&trial, kind));
            let cancel = |id| {
                let answers = Answers::default();
                let place = answers.clone();
                let answer = Box::new(move |answer| place.borrow_mut().push(answer));
                let job = Job::start(desk.clone().cancel(kind, id, answer));
                finish(&trial.clock, &job).expect("a cancellation is answered");
                let answered = answers.borrow().first().copied();
                answered.expect("a cancellation is answered")
            };
            assert_eq!(cancel(id), Ok(id));
            assert_eq!(office.0.examining.get(), 0);
            let examined = office.0.examined.get();
            trial.clock.run_for(1000.0);
            assert_eq!(office.0.examined.get(), examined);
            assert!(!office.0.records.borrow().contains_key(&id));
            assert_eq!(cancel(id), Err(Fault::genuine(AUDIT_NOT_CANCELLED)));
        });
    });
}

#[test]
fn only_the_known_kinds_are_accepted() {
    let known: Vec<Result<Kind, ErrorCode>> = (0..6).map(Kind::try_from).collect();
    let refused = Err(NOT_IMPLEMENTED);
    let [regions, replicas, locations, servers] = Kind::ALL.map(Ok);
    assert_eq!(
        known,
        [refused, regions, replicas, locations, servers, refused]
    );
}

fn cells_of(ranges: &[KeyRange]) -> Vec<bool> {
    (0..CELLS)
        .map(|place| ranges.iter().any(|range| range.contains(&cell(place))))
        .collect()
}

#[test]
fn a_mismatch_is_found_exactly_when_the_keys_differ() {
    let trial = Trial::begin(3);
    let pieces = |count: u64| -> Vec<KeyRange> {
        let mut ranges: Vec<KeyRange> = (0..count).map(|_| trial.keys()).collect();
        ranges.sort_by(|left, right| left.begin().cmp(right.begin()));
        ranges.dedup_by(|next, last| next.begin() < last.end());
        ranges
    };
    let mut equal = 0;
    (0..20_000).for_each(|_| {
        let (left, right) = (pieces(1 + trial.dice.below(3)), pieces(trial.dice.below(4)));
        let same = cells_of(&left) == cells_of(&right);
        equal += u32::from(same);
        assert_eq!(Mismatch::find(&left, &right).is_none(), same);
        let merged = coalesced(left.iter().chain(&right).cloned().collect());
        assert!(
            merged
                .windows(2)
                .all(|pair| pair[0].end() < pair[1].begin())
        );
        let both: Vec<bool> = cells_of(&left)
            .into_iter()
            .zip(cells_of(&right))
            .map(|(left, right)| left || right)
            .collect();
        assert_eq!(cells_of(&merged), both);
    });
    assert!(equal > 50, "equal key sets were compared {equal} times");
}
