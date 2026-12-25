use std::{cell::RefCell, rc::Rc};

use crustacean_core::{
    conflict::{Claims, ConflictHistory, Verdict, Window},
    key::KeyRange,
    version::Version,
};
use crustacean_runtime::{
    call::{Answer, Arrival},
    crew::Crew,
    fault::Fault,
    host::{Host, Operation},
    notified::Notified,
    priority::Priority,
    trigger::{Trigger, Watched},
};
use futures::{
    FutureExt, Stream, StreamExt,
    future::{Either, Fuse, select},
    select_biased,
};

use crate::{
    batch::{Batch, Draft, Drafted, Order, Reply, Reporting, Ruling, Stage},
    history::{Activity, StateHistory},
    logs::LogChain,
    sample::{LoadSample, Sampling},
    senders::{Sender, Senders},
    split::{Split, SplitRequest},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Metric {
    BatchArrived,
    BatchStarted,
    Transactions,
    Bytes,
    Reads,
    Writes,
    Accepted,
    TooOld,
    Conflicted,
    StateTransactions,
    StateMutations,
    StateBytes,
    BatchAnswered,
    LoadRequests,
    SplitRequests,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Timing {
    Queue,
    Computation,
    Total,
}

pub trait Meter: 'static {
    fn count(&self, metric: Metric, amount: i64);
    fn time(&self, timing: Timing, seconds: f64);
    fn depth(&self, waiters: usize);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sabotage {
    AcceptTooOld,
    IgnoreReads,
    IgnoreWrites,
}

pub trait Saboteur: 'static {
    fn is_active(&self) -> bool;
    fn strikes(&self, sabotage: Sabotage) -> bool;
}

#[derive(Clone, Copy, Debug)]
pub struct Balancing {
    pub cost_per_key: i64,
    pub memory: f64,
    pub interval: f64,
}

#[derive(Clone, Debug)]
pub struct Settings {
    pub proxies: usize,
    pub window: i64,
    pub state_limit: i64,
    pub rest: f64,
    pub keys: KeyRange,
    pub sampling: Sampling,
    pub balancing: Option<Balancing>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Progress {
    pub version: Version,
    pub needed: Version,
    pub state_bytes: i64,
}

pub struct Resolver<H, M, S, B: Batch> {
    host: H,
    meter: M,
    saboteur: S,
    settings: Settings,
    version: Notified<Version>,
    needed: Watched<Version>,
    state_bytes: Watched<i64>,
    recheck: Trigger,
    senders: Senders<Reply<B>>,
    history: RefCell<StateHistory<B::State>>,
    conflicts: RefCell<ConflictHistory>,
    load: RefCell<LoadSample>,
    logs: RefCell<Option<LogChain>>,
}

enum Turn {
    Pending,
    Reached,
}

struct Pressure {
    freed: i64,
    added: i64,
}

impl<H: Host, M: Meter, S: Saboteur, B: Batch> Resolver<H, M, S, B> {
    pub fn new(host: H, meter: M, saboteur: S, settings: Settings) -> Rc<Self> {
        Rc::new(Self {
            host,
            meter,
            saboteur,
            version: Notified::new(Version(-1)),
            needed: Watched::default(),
            state_bytes: Watched::default(),
            recheck: Trigger::default(),
            senders: Senders::default(),
            history: RefCell::default(),
            conflicts: RefCell::new(ConflictHistory::starting_at(Version(i64::MIN))),
            load: RefCell::new(LoadSample::new(settings.sampling)),
            logs: RefCell::default(),
            settings,
        })
    }

    pub fn chain_logs(&self, count: usize) {
        self.logs.replace(Some(LogChain::over(count)));
    }

    pub fn progress(&self) -> Progress {
        Progress {
            version: self.version.get(),
            needed: self.needed.get(),
            state_bytes: self.state_bytes.get(),
        }
    }

    pub async fn serve<L: Answer<i64>, P: Answer<Split>>(
        self: Rc<Self>,
        batches: impl Stream<Item = Result<B, Fault>> + Unpin,
        loads: impl Stream<Item = Arrival<(), L>> + Unpin,
        splits: impl Stream<Item = Arrival<SplitRequest, P>> + Unpin,
    ) -> Result<(), Fault> {
        let crew = Crew::default();
        let (mut batches, mut loads, mut splits) = (batches.fuse(), loads.fuse(), splits.fuse());
        let mut failure = crew.failure().fuse();
        let mut cleaning = self.first_cleaning();
        loop {
            select_biased! {
                batch = batches.select_next_some() => {
                    let batch = batch?;
                    crew.add(self.clone().resolve(batch));
                }
                call = loads.select_next_some() => {
                    let call = call?;
                    self.meter.count(Metric::LoadRequests, 1);
                    let load = self.load.borrow().total(&self.settings.keys);
                    call.answer.send(load);
                }
                call = splits.select_next_some() => {
                    let call = call?;
                    self.meter.count(Metric::SplitRequests, 1);
                    let split = self.load.borrow().split(&self.host, &call.question);
                    call.answer.send(split);
                }
                failed = failure => failed?,
                cleaned = cleaning => {
                    cleaned?;
                    self.load.borrow_mut().expire(self.host.now());
                    cleaning = self.next_cleaning();
                }
            }
        }
    }

    fn first_cleaning(&self) -> Fuse<Operation<()>> {
        match self.settings.balancing {
            Some(_) => std::future::ready(Ok(())).boxed_local().fuse(),
            None => Fuse::terminated(),
        }
    }

    fn next_cleaning(&self) -> Fuse<Operation<()>> {
        self.settings
            .balancing
            .map_or_else(Fuse::terminated, |balancing| {
                self.host
                    .pause(balancing.interval, Priority::DEFAULT_DELAY)
                    .fuse()
            })
    }

    async fn resolve(self: Rc<Self>, batch: B) -> Result<(), Fault> {
        let order = batch.order();
        let sender = self.senders.known(order.sender);
        if let Some(unlocked) = batch.unlock() {
            unlocked.await?;
        }
        self.meter.count(Metric::BatchArrived, 1);
        batch.mark(Stage::Arrived);
        while self.is_overloaded(&sender, order.version) {
            let (bytes, needed) = (self.state_bytes.next_change(), self.needed.next_change());
            select(bytes, needed).await.factor_first().0?;
        }
        batch.mark(Stage::Admitted);
        self.await_turn(&sender, order.previous).await?;
        self.rest().await?;
        let started = self.host.timer();
        self.meter.time(Timing::Queue, started - batch.asked_at());
        if self.version.get() == order.previous {
            self.compute(&sender, &batch, order);
        }
        let asked_at = batch.asked_at();
        match sender.reply(order.version) {
            Some(reply) => batch.send(reply),
            None => batch.withhold(),
        }
        self.meter.time(Timing::Total, self.host.timer() - asked_at);
        self.meter.count(Metric::BatchAnswered, 1);
        Ok(())
    }

    fn is_overloaded(&self, sender: &Sender<Reply<B>>, version: Version) -> bool {
        let first_heavy = self.history.borrow().first_heavy();
        self.state_bytes.get() > self.settings.state_limit
            && first_heavy.is_some_and(|first| sender.last() > first)
            && version > self.needed.get()
    }

    async fn await_turn(&self, sender: &Sender<Reply<B>>, previous: Version) -> Result<(), Fault> {
        while let Turn::Pending = self.next_turn(sender, previous).await? {}
        Ok(())
    }

    async fn next_turn(&self, sender: &Sender<Reply<B>>, previous: Version) -> Result<Turn, Fault> {
        let first_heavy = self.history.borrow().first_heavy();
        if first_heavy.is_some_and(|first| sender.last() <= first) {
            self.needed.set(self.needed.get().max(previous));
        }
        let blocked = usize::from(self.version.get() < previous);
        self.meter.depth(self.version.waiting() + blocked);
        match select(self.version.at_least(previous), self.recheck.next()).await {
            Either::Left((reached, _)) => {
                reached?;
                self.meter.depth(self.version.waiting());
                Ok(Turn::Reached)
            }
            Either::Right((rechecked, _)) => rechecked.map(|()| Turn::Pending),
        }
    }

    async fn rest(&self) -> Result<(), Fault> {
        if self.host.is_pressed(Priority::DEFAULT_ENDPOINT) {
            let idle = self.host.pause(0.0, Priority::LOW);
            let limit = self.host.pause(self.settings.rest, Priority::DEFAULT_DELAY);
            select(idle, limit).await.factor_first().0?;
            self.host.set_priority(Priority::DEFAULT_ENDPOINT);
        }
        Ok(())
    }

    fn compute(&self, sender: &Sender<Reply<B>>, batch: &B, order: Order) {
        let started = self.host.timer();
        let size = batch.size();
        self.meter.count(Metric::BatchStarted, 1);
        self.meter
            .count(Metric::Transactions, size.transactions as i64);
        self.meter.count(Metric::Bytes, size.bytes);
        sender.acknowledge(order.received);
        let first_unseen = sender.advance(order.version);
        batch.mark(Stage::Ordered);

        let rulings = self.judge(batch, order.version, size.transactions);
        let Drafted {
            record,
            mutations,
            mut draft,
        } = batch.draft(&rulings);
        self.meter
            .count(Metric::StateTransactions, record.transactions as i64);
        self.meter.count(Metric::StateMutations, mutations);
        self.meter.count(Metric::StateBytes, record.bytes);
        assert!(
            order.previous >= Version(0) || record.transactions == 0,
            "a recovery has no state transactions"
        );
        assert!(
            order.version >= first_unseen,
            "versions from one sender increase"
        );

        let added = record.bytes;
        let activity = self
            .include_unseen(&mut draft, first_unseen, order.version)
            .max(record.activity());
        self.history.borrow_mut().record(order.version, record);
        let freed = self.forget_seen(first_unseen, order.version);
        self.link_logs(&mut draft, activity, order);
        sender.remember(order.version, draft.finish());

        self.version.set(order.version);
        self.settle(Pressure { freed, added });
        self.meter
            .time(Timing::Computation, self.host.timer() - started);
        batch.mark(Stage::Resolved);
    }

    fn judge(&self, batch: &B, version: Version, count: usize) -> Vec<Ruling> {
        let window = Window {
            horizon: Version(version.0 - self.settings.window),
            version,
        };
        let expiry = self.host.now()
            + self
                .settings
                .balancing
                .map_or(0.0, |balancing| balancing.memory);
        let sabotaged = self.saboteur.is_active();
        let mut reporting = Vec::with_capacity(count);
        let claims: Vec<Claims> = (0..count)
            .map(|index| {
                let transaction = batch.transaction(index);
                let (reads, writes) = (
                    transaction.claims.reads.clone(),
                    transaction.claims.writes.clone(),
                );
                let claims = match sabotaged {
                    true => self.sabotage(transaction.claims, window.horizon),
                    false => transaction.claims,
                };
                reporting.push(
                    match claims.read_version < window.horizon || claims.reads.is_empty() {
                        true => Reporting::Silent,
                        false => transaction.reporting,
                    },
                );
                self.meter.count(Metric::Reads, reads.len() as i64);
                self.meter.count(Metric::Writes, writes.len() as i64);
                if let Some(balancing) = self.settings.balancing {
                    let mut load = self.load.borrow_mut();
                    writes.iter().chain(&reads).for_each(|touched| {
                        let cost = balancing.cost_per_key + touched.begin().len() as i64;
                        load.add(&self.host, touched.begin(), cost, expiry);
                    });
                }
                claims
            })
            .collect();
        let verdicts = self.conflicts.borrow_mut().resolve(window, &claims);
        self.tally(&verdicts);
        verdicts
            .into_iter()
            .zip(reporting)
            .map(|(verdict, reporting)| Ruling { verdict, reporting })
            .collect()
    }

    fn sabotage<'a>(&self, claims: Claims<'a>, horizon: Version) -> Claims<'a> {
        let is_too_old = claims.read_version < horizon && !claims.reads.is_empty();
        let accepted = is_too_old && self.saboteur.strikes(Sabotage::AcceptTooOld);
        let read_version = match accepted {
            true => horizon,
            false => claims.read_version,
        };
        match is_too_old && !accepted {
            true => claims,
            false => {
                let reads = match self.saboteur.strikes(Sabotage::IgnoreReads) {
                    true => Vec::new(),
                    false => claims.reads,
                };
                let writes = match self.saboteur.strikes(Sabotage::IgnoreWrites) {
                    true => Vec::new(),
                    false => claims.writes,
                };
                Claims {
                    read_version,
                    reads,
                    writes,
                }
            }
        }
    }

    fn tally(&self, verdicts: &[Verdict]) {
        let accepted = count_of(verdicts, |verdict| *verdict == Verdict::Commit);
        let too_old = count_of(verdicts, |verdict| *verdict == Verdict::TooOld);
        self.meter.count(Metric::Accepted, accepted);
        self.meter.count(Metric::TooOld, too_old);
        self.meter.count(
            Metric::Conflicted,
            verdicts.len() as i64 - accepted - too_old,
        );
    }

    fn include_unseen(&self, draft: &mut B::Draft, from: Version, until: Version) -> Activity {
        let history = self.history.borrow();
        assert!(
            from >= history.oldest(),
            "unseen state transactions are retained"
        );
        history
            .within(from..until)
            .fold(Activity::Quiet, |activity, record| {
                draft.include(record);
                activity.max(record.activity())
            })
    }

    fn forget_seen(&self, first_unseen: Version, version: Version) -> i64 {
        let expected = self.settings.proxies + 1;
        let known = self.senders.count();
        assert!(known <= expected, "only current proxies send batches");
        let mut history = self.history.borrow_mut();
        assert!(
            history.oldest() == Version(0)
                || self
                    .senders
                    .recovery()
                    .is_none_or(|recovery| history.oldest() > recovery.last()),
            "the recovery never holds state transactions back"
        );
        let oldest = self
            .senders
            .oldest_of_proxies()
            .map_or(version, |oldest| oldest.min(version));
        match first_unseen <= oldest && known == expected {
            true => history.forget_through(oldest),
            false => 0,
        }
    }

    fn link_logs(&self, draft: &mut B::Draft, activity: Activity, order: Order) {
        if let Some(chain) = self.logs.borrow_mut().as_mut() {
            let logs = match activity {
                Activity::Eventful => chain.all(),
                Activity::Quiet => draft.logs(),
            };
            chain
                .extend(&logs, order.previous, order.version)
                .into_iter()
                .for_each(|link| draft.link(link));
        }
    }

    fn settle(&self, pressure: Pressure) {
        let before = self.state_bytes.get();
        let after = before + pressure.added - pressure.freed;
        let breached = before <= self.settings.state_limit && after > self.settings.state_limit;
        self.state_bytes.renew(after);
        if pressure.freed > 0 || breached {
            self.recheck.fire();
        }
    }
}

fn count_of(verdicts: &[Verdict], chosen: impl Fn(&Verdict) -> bool) -> i64 {
    verdicts.iter().filter(|verdict| chosen(verdict)).count() as i64
}
