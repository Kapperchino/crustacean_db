use std::{
    collections::BTreeSet,
    convert::Infallible,
    future::poll_fn,
    rc::Rc,
    task::{Context, Poll},
};

use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    assertion::asserting,
    event::{Event, Severity},
    fault::Fault,
    host::Operation,
    priority::Priority,
    promise::Promised,
    trigger::Watched,
};
use futures::FutureExt;

use crate::{
    census::Overflow,
    identity::Id,
    jobs::{Job, Shifts},
    queue::{RelocationQueue, Setback},
    reasons::{Gravity, gravity},
    rebalance::Balancer,
    relocation::{Agenda, Order, Relocation, Task},
    tuning::Switch,
    urgency::{Condition, Motive},
    world::World,
};

enum Turn {
    Order(Order),
    LaunchDue,
    Located(Relocation),
    Transferred(Relocation),
    Landed(Relocation),
    Settled(KeyRange),
    LogDue,
    Inquiry(Box<dyn FnOnce(i64)>),
}

#[derive(Default)]
struct Cue {
    relocation: Option<Relocation>,
    keys: Option<KeyRange>,
    servers: BTreeSet<Id>,
}

struct Inlets {
    cleaning: Operation<()>,
    launch: Option<Operation<()>>,
    shifts: Shifts,
    log: Operation<()>,
    supply: Operation<()>,
    failure: Promised<()>,
}

pub struct Dispatcher<W: World> {
    queue: Rc<RelocationQueue<W>>,
    inlets: Inlets,
    cue: Cue,
}

impl<W: World> Dispatcher<W> {
    pub fn new(queue: Rc<RelocationQueue<W>>, supply: Operation<()>) -> Self {
        let world = &queue.world;
        let interval = world.tuning().logging_interval;
        let log = world.pause(interval, Priority::DEFAULT_DELAY);
        let cleaning = world.cleaning();
        let mut shifts = Shifts::default();
        (0..world.collections())
            .flat_map(|collection| {
                balanced_motives(world.tuning().read_sampling)
                    .iter()
                    .map(move |motive| (collection, *motive))
            })
            .for_each(|(collection, motive)| {
                let balancer = Balancer::new(queue.clone(), collection, motive);
                shifts.add(Job::start(balancer.balance()));
            });
        [Condition::Unhealthy, Condition::Wiggling]
            .into_iter()
            .for_each(|condition| {
                let relay = Relay {
                    queue: queue.clone(),
                    condition,
                };
                shifts.add(Job::start(relay.follow()));
            });
        shifts.add(Job::start(count_periodically(queue.clone())));
        Self {
            inlets: Inlets {
                cleaning,
                launch: None,
                shifts,
                log,
                supply,
                failure: queue.mailbox.failure.promised(),
            },
            cue: Cue::default(),
            queue,
        }
    }

    pub async fn run(mut self) -> Result<(), Fault> {
        let outcome = asserting(self.dispatch_forever()).await;
        outcome.map(|never| match never {}).inspect_err(|fault| {
            if gravity(*fault) == Gravity::Grave {
                self.queue
                    .world
                    .report(Event::error(c"DataDistributionQueueError").because(*fault));
            }
        })
    }

    async fn dispatch_forever(&mut self) -> Result<Infallible, Fault> {
        loop {
            self.queue.validate();
            self.launch_cued();
            let turn = poll_fn(|context| self.poll_turn(context)).await?;
            self.take(turn);
        }
    }

    fn launch_cued(&mut self) {
        let cued = match (self.cue.relocation.take(), &self.cue.keys) {
            (Some(relocation), _) => Some(Agenda::from_iter([relocation])),
            (None, Some(keys)) => Some(self.queue.backlog.borrow().waiting_within(keys)),
            (None, None) => None,
        };
        cued.into_iter()
            .for_each(|agenda| self.queue.launch(agenda));
        self.cue.keys = None;
    }

    fn poll_turn(&mut self, context: &mut Context<'_>) -> Poll<Result<Turn, Fault>> {
        let mailbox = &self.queue.mailbox;
        let Inlets {
            cleaning,
            launch,
            shifts,
            log,
            supply,
            failure,
        } = &mut self.inlets;
        type Poller<'a> = &'a mut dyn FnMut(&mut Context<'_>) -> Poll<Result<Turn, Fault>>;
        let pollers: [Poller; 12] = [
            &mut |context| {
                mailbox
                    .orders
                    .poll_next(context)
                    .map(|order| Ok(Turn::Order(order)))
            },
            &mut |context| failed(supply.poll_unpin(context)),
            &mut |context| match launch {
                Some(launch) => launch.poll_unpin(context).map_ok(|()| Turn::LaunchDue),
                None => Poll::Pending,
            },
            &mut |context| {
                mailbox
                    .located
                    .poll_next(context)
                    .map(|located| Ok(Turn::Located(located)))
            },
            &mut |context| {
                mailbox
                    .transferred
                    .poll_next(context)
                    .map(|done| Ok(Turn::Transferred(done)))
            },
            &mut |context| {
                mailbox
                    .landed
                    .poll_next(context)
                    .map(|done| Ok(Turn::Landed(done)))
            },
            &mut |context| {
                mailbox
                    .settled
                    .poll_next(context)
                    .map(|keys| Ok(Turn::Settled(keys)))
            },
            &mut |context| log.poll_unpin(context).map_ok(|()| Turn::LogDue),
            &mut |context| failed(failure.poll_unpin(context)),
            &mut |context| {
                shifts
                    .iter()
                    .map(|shift| failed(shift.outcome().poll_unpin(context)))
                    .find(Poll::is_ready)
                    .unwrap_or(Poll::Pending)
            },
            &mut |context| {
                mailbox
                    .inquiries
                    .poll_next(context)
                    .map(|inquiry| Ok(Turn::Inquiry(inquiry)))
            },
            &mut |context| failed(cleaning.poll_unpin(context)),
        ];
        pollers
            .into_iter()
            .map(|poller| poller(context))
            .find(Poll::is_ready)
            .unwrap_or(Poll::Pending)
    }

    fn take(&mut self, turn: Turn) {
        match turn {
            Turn::Order(order) => self.obey(order),
            Turn::LaunchDue => {
                self.inlets.launch = None;
                let servers = std::mem::take(&mut self.cue.servers);
                let each = self.queue.world.tuning().team_size as usize;
                let agenda = self.queue.backlog.borrow().waiting_for(&servers, each);
                self.queue.launch(agenda);
            }
            Turn::Located(relocation) => {
                self.queue.accept(&relocation);
                self.cue.relocation = Some(relocation);
            }
            Turn::Transferred(done) => {
                self.queue
                    .labour
                    .borrow_mut()
                    .finish(&done, &self.queue.effort);
                self.free(&done.sources);
            }
            Turn::Landed(done) => self.retire(done),
            Turn::Settled(keys) => self.cue.keys = Some(keys),
            Turn::LogDue => self.log(),
            Turn::Inquiry(answer) => answer(self.queue.tally.unhealthy()),
        }
    }

    fn obey(&mut self, order: Order) {
        match &order.task {
            Task::Resume(_) => {
                let relocation = self.queue.relocation(&order);
                self.queue.launch(Agenda::from_iter([relocation]));
            }
            Task::Abandon => self.queue.moves.abandon(order.mover, &order.keys),
            Task::Relocate => {
                let relocation = self.queue.relocation(&order);
                let freed = self.queue.request(relocation);
                self.free(&freed);
            }
        }
    }

    fn free(&mut self, servers: &[Id]) {
        if self.cue.servers.is_empty() && !servers.is_empty() {
            let world = &self.queue.world;
            self.inlets.launch = Some(world.pause(0.0, Priority::DATA_DISTRIBUTION_LAUNCH));
        }
        self.cue.servers.extend(servers);
    }

    fn retire(&mut self, done: Relocation) {
        let queue = &self.queue;
        let active = {
            let mut flights = queue.flights.borrow_mut();
            flights.active -= 1;
            flights.copied.remove(&done.rank());
            flights.active
        };
        let kind = c"InFlightRelocationChange";
        queue
            .world
            .mention(Event::new(Severity::Verbose, kind), |event| {
                event
                    .unnamed()
                    .detail(c"Complete", done.mover)
                    .detail(c"IsRestore", i64::from(done.restored.is_some()))
                    .detail(c"Total", active)
            });
        queue.tally.finish(&done);
        let rest = queue.world.pause(0.0, Priority::DATA_DISTRIBUTION_LAUNCH);
        let settling = queue.clone();
        queue.crew.start(async move {
            rest.await?;
            settling.mailbox.settled.send(done.keys);
            Ok(())
        });
        queue.world.watch_duration(queue.world.now() - done.start.0);
    }

    fn log(&mut self) {
        let queue = &self.queue;
        let world = &queue.world;
        let average = world
            .average_shard_bytes()
            .now_or_never()
            .and_then(Result::ok)
            .unwrap_or(-1);
        self.inlets.log = world.pause(world.tuning().logging_interval, Priority::FLUSH_TRACE);
        let (total, rate) = {
            let mut rate = queue.rate.borrow_mut();
            (rate.total(), rate.average(world.now()))
        };
        let event = Event::info(c"MovingData")
            .detail(c"InFlight", queue.flights.borrow().active)
            .detail(c"InQueue", queue.backlog.borrow().len())
            .detail(c"AverageShardSize", average)
            .detail(c"UnhealthyRelocations", queue.tally.unhealthy())
            .detail(c"HighestPriority", i64::from(queue.tally.highest()))
            .detail(c"BytesWritten", total)
            .detail(c"BytesWrittenAverageRate", rate);
        world.report(
            LOGGED_MOTIVES
                .into_iter()
                .fold(event, |event, (name, motive)| {
                    event.detail(name, queue.tally.with_motive(motive))
                })
                .tracked("MovingData".to_owned()),
        );
        if world.tuning().physical_shards.is_on() {
            let event = Event::info(c"PhysicalShardMoveStats")
                .unnamed()
                .detail(c"MoveCreateNewPhysicalShard", queue.created_shards.take())
                .detail(c"MoveReusePhysicalShard", queue.reused_shards.take());
            world.report(
                LOGGED_SETBACKS
                    .into_iter()
                    .fold(event, |event, (name, setback)| {
                        event.detail(name, queue.setbacks.take(setback))
                    }),
            );
        }
    }
}

const LOGGED_MOTIVES: [(&std::ffi::CStr, Motive); 16] = [
    (c"PriorityRecoverMove", Motive::RecoverMove),
    (
        c"PriorityRebalanceUnderutilizedTeam",
        Motive::RebalanceUnderutilizedTeam,
    ),
    (
        c"PriorityRebalanceOverutilizedTeam",
        Motive::RebalanceOverutilizedTeam,
    ),
    (
        c"PriorityRebalanceReadUnderutilTeam",
        Motive::RebalanceReadUnderutilizedTeam,
    ),
    (
        c"PriorityRebalanceReadOverutilTeam",
        Motive::RebalanceReadOverutilizedTeam,
    ),
    (c"PriorityStorageWiggle", Motive::PerpetualWiggle),
    (c"PriorityTeamHealthy", Motive::TeamHealthy),
    (
        c"PriorityTeamContainsUndesiredServer",
        Motive::TeamContainsUndesiredServer,
    ),
    (c"PriorityTeamRedundant", Motive::TeamRedundant),
    (c"PriorityMergeShard", Motive::MergeShard),
    (c"PriorityPopulateRegion", Motive::PopulateRegion),
    (c"PriorityTeamUnhealthy", Motive::TeamUnhealthy),
    (c"PriorityTeam2Left", Motive::TeamTwoLeft),
    (c"PriorityTeam1Left", Motive::TeamOneLeft),
    (c"PriorityTeam0Left", Motive::TeamNoneLeft),
    (c"PrioritySplitShard", Motive::SplitShard),
];

const LOGGED_SETBACKS: [(&std::ffi::CStr, Setback); 9] = [
    (c"RemoteBestTeamNotReady", Setback::RemoteTeamNotReady),
    (c"PrimaryNoHealthyTeam", Setback::NoHealthyPrimaryTeam),
    (c"RemoteNoHealthyTeam", Setback::NoHealthyRemoteTeam),
    (c"RemoteTeamIsFull", Setback::RemoteTeamFull),
    (c"RemoteTeamIsNotHealthy", Setback::RemoteTeamUnhealthy),
    (c"NoAnyHealthy", Setback::NothingHealthy),
    (c"DstOverloaded", Setback::Overloaded),
    (c"NoAvailablePhysicalShard", Setback::NoPhysicalShard),
    (c"RetryLimitReached", Setback::TooManyAttempts),
];

fn balanced_motives(read_sampling: Switch) -> &'static [Motive] {
    const DISK: &[Motive] = &[
        Motive::RebalanceOverutilizedTeam,
        Motive::RebalanceUnderutilizedTeam,
    ];
    const DISK_AND_READS: &[Motive] = &[
        Motive::RebalanceOverutilizedTeam,
        Motive::RebalanceUnderutilizedTeam,
        Motive::RebalanceReadOverutilizedTeam,
        Motive::RebalanceReadUnderutilizedTeam,
    ];
    match read_sampling {
        Switch::On => DISK_AND_READS,
        Switch::Off => DISK,
    }
}

fn failed(polled: Poll<Result<(), Fault>>) -> Poll<Result<Turn, Fault>> {
    match polled {
        Poll::Ready(Err(fault)) => Poll::Ready(Err(fault)),
        Poll::Ready(Ok(())) | Poll::Pending => Poll::Pending,
    }
}

async fn count_periodically<W: World>(queue: Rc<RelocationQueue<W>>) -> Result<(), Fault> {
    let world = &queue.world;
    let tuning = world.tuning();
    let overflow = match tuning.counters_summarized {
        Switch::On => Overflow::Summarized,
        Switch::Off => Overflow::Counted,
    };
    loop {
        world
            .pause(tuning.counting_interval, Priority::DEFAULT_DELAY)
            .await?;
        let counted = tuning.counted_servers.ceil() as usize;
        let events = queue.census.borrow().report(counted, overflow);
        events.into_iter().for_each(|event| world.report(event));
        queue.census.borrow_mut().clear();
    }
}

struct Relay<W: World> {
    queue: Rc<RelocationQueue<W>>,
    condition: Condition,
}

impl<W: World> Relay<W> {
    async fn follow(self) -> Result<(), Fault> {
        loop {
            self.queue.world.pause(0.0, Priority::DEFAULT_DELAY).await?;
            self.publish();
            self.watched().next_change().await?;
        }
    }

    fn watched(&self) -> &Watched<Switch> {
        match self.condition {
            Condition::Wiggling => &self.queue.tally.wiggling,
            Condition::Unhealthy | Condition::Steady => &self.queue.tally.healing,
        }
    }

    fn publish(&self) {
        self.queue
            .world
            .publish(self.condition, self.watched().get());
    }
}

impl<W: World> Drop for Relay<W> {
    fn drop(&mut self) {
        self.publish();
    }
}
