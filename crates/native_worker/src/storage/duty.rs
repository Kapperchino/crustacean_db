use std::{
    cell::{Cell, RefCell},
    convert::Infallible,
    rc::Rc,
};

use crustacean_backup::database::{Database, Dialect, Privilege, Transaction};
use crustacean_core::{error::ErrorCode, tag::Locality, version::Version};
use crustacean_log_system::{peek::FormerTag, pops::Goal};
use crustacean_native_database::transaction::NativeTransaction;
use crustacean_native_network::service::{Asked, Caller};
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    last_first::gathered,
    priority::Priority,
    promise::Promised,
};
use crustacean_storage_server::{
    core::{
        Audit, Core, CostReport, Event as Occurrence, Lag, LagTuning, Logs, Pacer, Pull, Recovery,
        Reporter, ShardQuestion, check_lag,
    },
    durability::make_durable,
    estate::Tenancy,
    intake::take_update,
    metrics_desk::serve_metrics,
    shard_inquiry::{ShardInquiry, Standing, inquire},
    tag_pops::{Reach, Tenure},
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::Void,
        database_info::RecoveryState,
        storage_state::{
            GetShardStateReply, GetShardStateRequest, ShardWait, StorageQueuingMetricsReply,
        },
    },
    uid::Uid,
};
use futures::{FutureExt, future::pending};

use crate::{
    employment::await_failure,
    log::{
        keeper::Rails,
        realm::{Realm, Scope},
    },
    voice::Voice,
};

use super::{
    intake::Batch,
    ledger::Count,
    life::Home,
    metering::Meterman,
    rounds::{LogEnd, Rounds},
    server::{Pace, Server, Traffic},
    state::Arrival,
    watching::Hall,
};

const QUIET_PERIOD: f64 = 20.0;
const ASSIGNMENT_DELAY: f64 = 0.25;
const LAG: LagTuning = LagTuning {
    interval: 2.0,
    versions: 5_000_000,
    checks: 2,
};

#[derive(Default)]
pub struct Rack(RefCell<Option<Rc<Realm>>>);

impl Rack {
    fn get(&self) -> Option<Rc<Realm>> {
        self.0.borrow().clone()
    }
}

struct Drain {
    home: Rc<Home>,
    rack: Rc<Rack>,
}

impl Drain {
    fn pop_to(&self, before: Version, reach: Reach) {
        if let Some(realm) = self.rack.get() {
            let tags = self.home.server.reading.popped(before, reach);
            let goal = Goal {
                up_to: before,
                known_committed: Version(0),
            };
            tags.into_iter()
                .for_each(|tag| realm.pop(tag, goal, Locality::SPECIAL));
        }
    }
}

impl LogEnd for Drain {
    fn pop(&self, before: Version) {
        self.pop_to(before, Reach::HeldTags);
    }
}

#[derive(Default)]
struct Reported {
    reporter: Cell<Uid>,
    latest: Cell<f64>,
}

pub struct Duty {
    home: Rc<Home>,
    rack: Rc<Rack>,
    received: Rc<Cell<Pull>>,
    updated: RefCell<Eventual<()>>,
    changed: RefCell<Promised<()>>,
    traffic: RefCell<Eventual<()>>,
    costs: Reported,
}

impl Duty {
    pub fn new(home: &Rc<Home>) -> Self {
        let now = || RefCell::new(Eventual::ready(()));
        Self {
            home: home.clone(),
            rack: Rc::default(),
            received: Rc::new(Cell::new(Pull::Waiting)),
            updated: now(),
            changed: RefCell::new(Promised::settled(Ok(()))),
            traffic: now(),
            costs: Reported::default(),
        }
    }

    fn drain(&self) -> Drain {
        Drain {
            home: self.home.clone(),
            rack: self.rack.clone(),
        }
    }

    fn rails(&self) -> Rails {
        Rails {
            voice: self.host().clone(),
            network: self.home.household.network.clone(),
        }
    }
}

impl Core for Duty {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.home.server.state.host
    }

    fn open(&self) {
        let home = &self.home;
        let (server, desks) = (&home.server, &home.desks);
        let crew = &server.state.crew;
        let rounds = Rounds::new(server.state.clone(), Rc::new(self.drain()));
        crew.rely_on(async { make_durable(rounds).await.map(|never| match never {}) });
        let failures = desks.failures.take();
        failures
            .into_iter()
            .for_each(|failures| crew.rely_on(await_failure(failures)));
        crew.rely_on(server.state.trouble.promised());
        let meterman = Meterman::new(server, desks);
        crew.rely_on(async { serve_metrics(meterman).await.map(|never| match never {}) });
        let pacer = Lookout::new(home);
        crew.rely_on(async { check_lag(pacer).await.map(|never| match never {}) });
        let hall = Hall::open(server);
        home.report_metrics(&hall);
        home.serve_reads(&hall);
        desks.refuse(&server.state);
        server.state.started.settle(Ok(()));
    }

    fn count_loop(&self) {
        self.home.server.state.vault.ledger.count(Count::Loops);
    }

    fn report_slow_loop(&self, elapsed: f64) {
        let slow = Event::new(Severity::Warning, c"SlowSSLoopx100");
        self.host().report(slow.detail(c"Elapsed", elapsed));
    }

    fn occurred(&self, event: Occurrence) -> Operation<()> {
        let desks = &self.home.desks;
        match event {
            Occurrence::TrafficDue => anew(&self.traffic),
            Occurrence::ServersChanged => self.changed.borrow().clone().boxed_local(),
            Occurrence::Updated => anew(&self.updated),
            Occurrence::ShardStateAsked => desks.shard_states.listen(),
            Occurrence::QueueAsked => desks.queues.listen(),
            Occurrence::EngineAsked => desks.engines.listen(),
            Occurrence::CostReported => desks.costs.listen(),
            Occurrence::MemberFinished => self.home.server.state.crew.failure().boxed_local(),
            Occurrence::CheckpointAsked
            | Occurrence::CheckpointFetched
            | Occurrence::CheckpointRowsFetched
            | Occurrence::AuditAsked
            | Occurrence::StatisticsDue
            | Occurrence::HotShardsAsked
            | Occurrence::CheckSumAsked => pending().boxed_local(),
        }
    }

    fn quiet_period(&self) -> f64 {
        QUIET_PERIOD
    }

    fn last_update(&self) -> f64 {
        self.home.server.reading.last_update.get()
    }

    fn become_quiet(&self) {
        self.home.server.reading.traffic.set(Traffic::Quiet);
    }

    fn check_traffic_after(&self, seconds: f64) {
        let due = self.host().pause(seconds, Priority::DEFAULT_DELAY);
        self.traffic.replace(Eventual::launch(due));
    }

    fn follow_servers(&self) {
        self.changed.replace(self.home.household.news.next_change());
    }

    fn recovery(&self) -> Recovery {
        let news = self.home.household.news.get();
        let state = news.map(|news| news.0.recovery_state);
        match state.is_some_and(|state| state as i32 >= RecoveryState::AcceptingCommits as i32) {
            true => Recovery::AcceptingCommits,
            false => Recovery::Underway,
        }
    }

    fn connect_logs(&self) -> Result<Logs, Fault> {
        let news = self.home.household.news.get();
        let realm = news
            .map(|news| Realm::current(self.rails(), &news.0.log_system, Scope::Current))
            .transpose()?;
        self.rack.0.replace(realm.map(Rc::new));
        Ok(self.logs())
    }

    fn read_logs(&self) -> Result<(), Fault> {
        let news = self.home.household.news.get();
        let recovered = news.and_then(|news| news.0.log_system.recovered_at);
        let server = &self.home.server;
        let reading = &server.reading;
        recovered
            .into_iter()
            .for_each(|version| reading.every_tag_after.set(version));
        let versions = &server.state.versions;
        let begin = versions.current.get().next();
        let cursor = match (self.rack.get(), reading.tag.get()) {
            (Some(realm), Some(tag)) => {
                let held = reading.held.borrow();
                let former = held.iter().map(|Tenure { until, tag }| FormerTag {
                    until: *until,
                    tag: *tag,
                });
                let former: Vec<_> = former.collect();
                realm.peek_retagged(tag, begin, &former).map(Some)
            }
            _ => Ok(None),
        }?;
        reading.cursor.replace(cursor);
        let popped = versions.recoverable.get().next();
        self.drain().pop_to(popped, Reach::EveryTag);
        Ok(())
    }

    fn pull(&self) -> Pull {
        self.received.get()
    }

    fn restart_updates(&self) {
        self.updated.replace(Eventual::ready(()));
    }

    fn follow_latency_bands(&self) {}

    fn shard_question(&self) -> ShardQuestion {
        match self
            .home
            .desks
            .shard_states
            .look(|request| request.wait == ShardWait::NoWait)
        {
            true => ShardQuestion::Now,
            false => ShardQuestion::WhenReady,
        }
    }

    fn answer_shard_state(&self) {
        let asked = self.home.desks.shard_states.take();
        let state = &self.home.server.state;
        asked
            .caller
            .answer(match state.ground.is_readable(&asked.request.range) {
                true => Ok(GetShardStateReply {
                    first: state.versions.current.get(),
                    second: state.versions.durable.get(),
                    shards: Vec::new(),
                }),
                false => Err(ErrorCode::WRONG_SHARD_SERVER),
            });
    }

    fn await_shard(&self) {
        let asked = self.home.desks.shard_states.take();
        let server = &self.home.server;
        server
            .state
            .crew
            .rely_on(inquire(Inquirer::new(server, asked)));
    }

    fn answer_queue(&self) -> Result<(), Fault> {
        let home = &self.home;
        let state = &home.server.state;
        let (ledger, versions) = (&state.vault.ledger, &state.versions);
        let asked = home.desks.queues.take();
        asked.caller.answer(Ok(StorageQueuingMetricsReply {
            local_time: state.host.now(),
            instance: home.instance,
            bytes_durable: ledger.total(Count::BytesDurable),
            bytes_input: ledger.total(Count::BytesInput),
            version: versions.current.get(),
            storage: home.desks.space(),
            durable_version: versions.durable.get(),
            cpu_usage: 0.0,
            disk_usage: 0.0,
            local_rate_limit: home.server.rate(),
            busiest_tags: home.server.tagging.busiest(),
        }));
        Ok(())
    }

    fn answer_engine(&self) {
        let asked = self.home.desks.engines.take();
        asked.caller.answer(Ok(self.home.store_type.clone()));
    }

    fn finish_pull(&self) {
        self.received.set(Pull::Waiting);
    }

    fn logs(&self) -> Logs {
        match self.rack.get() {
            Some(_) => Logs::Known,
            None => Logs::Missing,
        }
    }

    fn update(&self) {
        let server = self.home.server.clone();
        let batch = Batch::new(server, self.home.limits(), self.received.clone());
        self.updated.replace(Eventual::launch(take_update(batch)));
    }

    fn stop_updates(&self) {
        self.updated.replace(Eventual::launch(pending()));
    }

    fn make_checkpoint(&self) {}

    fn send_checkpoint(&self) {}

    fn cost_report(&self) -> CostReport {
        let (reporter, posted) = self
            .home
            .desks
            .costs
            .look(|request| (request.ratekeeper, request.post_time));
        CostReport {
            reporter: match reporter == self.costs.reporter.get() {
                true => Reporter::Known,
                false => Reporter::New,
            },
            posted,
            latest: self.costs.latest.get(),
        }
    }

    fn follow_reporter(&self) {
        let reporter = self.home.desks.costs.look(|request| request.ratekeeper);
        let former = self.costs.reporter.replace(reporter);
        self.costs.latest.set(-1.0);
        self.host().report(
            Event::info(c"RatekeeperIDChange")
                .unnamed()
                .detail(c"OldID", former.to_string())
                .detail(c"NewID", reporter.to_string()),
        );
    }

    fn accept_costs(&self) {
        let Asked { request, caller } = self.home.desks.costs.take();
        self.costs.latest.set(request.post_time);
        self.host().report(
            Event::info(c"BusiestWriteTag")
                .detail(c"Elapsed", request.elapsed)
                .detail(c"Tag", &request.busiest_tag)
                .detail(c"TagOps", i64::from(request.operations))
                .detail(c"TagCost", request.cost as i64)
                .detail(c"TotalCost", request.total_write_costs as i64)
                .detail(c"Reported", i64::from(request.reported == Flag::On))
                .tracked(format!("{}/BusiestWriteTag", self.home.server.id)),
        );
        caller.answer(Ok(Void {}));
    }

    fn send_checkpoint_rows(&self) {}

    fn audit(&self) -> Audit {
        Audit::Unknown
    }

    fn refuse_audit(&self) {}

    fn audit_replicas(&self) {}

    fn audit_shard(&self) {}

    fn refuse_unknown_audit(&self) {}

    fn publish_statistics(&self) {}

    fn refuse_hot_shards(&self) {}

    fn refuse_check_sum(&self) {}

    fn forget(&self, _: Occurrence) {}
}

fn anew(kept: &RefCell<Eventual<()>>) -> Operation<()> {
    let kept = kept.borrow().clone();
    async move { kept.await }.boxed_local()
}

struct Lookout {
    home: Rc<Home>,
    transaction: RefCell<Option<NativeTransaction>>,
}

impl Lookout {
    fn new(home: &Rc<Home>) -> Self {
        Self {
            home: home.clone(),
            transaction: RefCell::default(),
        }
    }

    fn transaction(&self) -> Result<NativeTransaction, Fault> {
        let transaction = self.transaction.borrow().clone();
        transaction.ok_or_else(|| Fault::violated("a version is read in a transaction"))
    }
}

impl Pacer for Lookout {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.home.server.state.host
    }

    fn tuning(&self) -> LagTuning {
        LAG
    }

    fn open_read(&self) {
        let transaction = self.home.database.begin(Dialect::Native);
        self.transaction.replace(Some(transaction));
    }

    fn newest_committed(&self) -> Operation<Version> {
        let transaction = self.transaction();
        async move {
            let transaction = transaction?;
            transaction.claim(Privilege::FirstInLine)?;
            transaction.claim(Privilege::LockAware)?;
            transaction.read_version().await
        }
        .boxed_local()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        let transaction = self.transaction();
        async move { transaction?.recover(fault).await }.boxed_local()
    }

    fn version(&self) -> Version {
        self.home.server.state.versions.current.get()
    }

    fn set_lag(&self, lag: Lag) {
        self.home.server.serving.version_pace.set(match lag {
            Lag::Large => Pace::Behind,
            Lag::Small => Pace::Following,
        });
    }
}

struct Inquirer {
    server: Rc<Server<Voice>>,
    request: GetShardStateRequest,
    caller: RefCell<Option<Caller<GetShardStateReply>>>,
    changes: RefCell<Vec<Operation<()>>>,
}

impl Inquirer {
    fn new(server: &Rc<Server<Voice>>, asked: Asked<GetShardStateRequest>) -> Self {
        Self {
            server: server.clone(),
            request: asked.request,
            caller: RefCell::new(Some(asked.caller)),
            changes: RefCell::default(),
        }
    }

    fn send(&self, outcome: Result<GetShardStateReply, ErrorCode>) {
        if let Some(caller) = self.caller.take() {
            caller.answer(outcome);
        }
    }
}

impl ShardInquiry for Inquirer {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.server.state.host
    }

    fn standings(&self) -> Vec<Standing> {
        let is_for_reading = self.request.wait == ShardWait::Readable;
        let lots = self.server.state.ground.within(&self.request.range);
        let standing = |tenancy: &Tenancy<Arrival, Infallible>| match tenancy {
            Tenancy::Unassigned => Standing::Unassigned,
            Tenancy::Readable => Standing::Satisfied,
            Tenancy::Arriving(arriving) if !is_for_reading && arriving.is_copied() => {
                Standing::Satisfied
            }
            Tenancy::Arriving(_) => Standing::Pending,
            Tenancy::MovingIn(never) => match *never {},
        };
        lots.iter()
            .map(|lot| standing(&lot.shard.tenancy))
            .collect()
    }

    fn await_shard(&self, index: usize) {
        let lots = self.server.state.ground.within(&self.request.range);
        let arriving = lots.get(index).map(|lot| &lot.shard.tenancy);
        if let Some(Tenancy::Arriving(arriving)) = arriving {
            let change = match self.request.wait {
                ShardWait::Readable => arriving.opened(),
                ShardWait::NoWait | ShardWait::Fetching => arriving.copied(),
            };
            self.changes.borrow_mut().push(change.boxed_local());
        }
    }

    fn await_assignment(&self) {
        let pause = self.host().pause(ASSIGNMENT_DELAY, Priority::DEFAULT_DELAY);
        self.changes.borrow_mut().push(pause);
    }

    fn settled(&self) -> Operation<()> {
        let changes = self.changes.take();
        async move { gathered(changes).await.map(drop) }.boxed_local()
    }

    fn answer(&self) {
        let versions = &self.server.state.versions;
        self.send(Ok(GetShardStateReply {
            first: versions.current.get(),
            second: versions.durable.get(),
            shards: Vec::new(),
        }));
    }

    fn expire(&self) {
        self.send(Err(ErrorCode::TIMED_OUT));
    }
}
