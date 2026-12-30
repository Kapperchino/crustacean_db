use std::{
    cell::{Ref, RefCell, RefMut},
    collections::BTreeMap,
    convert::Infallible,
    rc::Rc,
};

use crustacean_runtime::{
    assertion::asserting,
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Operation, Setting},
    last_first::gathered,
    priority::Priority,
    promise::{Promise, Promised},
};
use futures::{
    FutureExt, TryFutureExt,
    future::{LocalBoxFuture, select_all, try_join},
};

use crate::{
    backlog::Buffer,
    blob::{BlobKnobs, BlobThrottling, Patience},
    channel::Channel,
    cluster::Transaction,
    configuration::{BlobGranules, CONFIGURATION, CONFIGURATION_SIGNALS, Configuration},
    keeper::{Circumstances, Keeper, Proxy},
    nursery::{Nursery, Worker},
    proxies::{ProxyKnobs, proxy_events},
    rate::{Explanations, Journal, RateKnobs, Step, Supply},
    table::Table,
    throttler::{StorageLoad, Throttler},
    tracker::{Standing, StorageTracker},
    uid::Uid,
    witness::{attempted, witnessed},
    world::{
        Access, BlobRanges, BlobWorker, CostReport, Detail, Fleet, HaltRequest, LogServer,
        RateGrant, RateRequest, Role, StorageServer, Survey, Throttling, View, World,
    },
};

const UPDATE_ODDS: f64 = 0.1;
const TOLERATED_EXCESSES: u32 = 5;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Enforcement {
    Clients,
    Proxies,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Publication {
    Enforced,
    ReportOnly,
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct RatekeeperKnobs {
    pub rate: RateKnobs,
    pub blob: BlobKnobs,
    pub throttling: Buffer,
    pub metric_interval: f64,
    pub jitter_offset: f64,
    pub list_interval: f64,
    pub census_interval: f64,
    pub measurement_interval: f64,
    pub push_interval: f64,
    pub limited_ratio: f64,
    pub least_write_rate: i64,
    pub hard_storage_limit: i64,
    pub most_excess: i32,
    pub proxies: ProxyKnobs,
    pub enforcement: Enforcement,
    pub publication: Publication,
}

enum Change<S> {
    Joined(S),
    Left(Uid),
}

enum Occasion {
    Tick,
    Rate(RateRequest),
    Halt(HaltRequest),
    Costs(CostReport),
    Turn,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Duty {
    Active,
    Relieved,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Vitality {
    Sound,
    Failing,
}

struct BlobWatch<W> {
    workers: Vec<W>,
    round: i64,
    vitality: Vitality,
    last_report: f64,
}

impl<W> Default for BlobWatch<W> {
    fn default() -> Self {
        Self {
            workers: Vec::new(),
            round: 0,
            vitality: Vitality::Sound,
            last_report: 0.0,
        }
    }
}

enum Subject {
    Storage(Uid),
    Log(Uid),
}

struct Tracked<'a> {
    keeper: &'a RefCell<Keeper>,
    subject: Subject,
}

impl Drop for Tracked<'_> {
    fn drop(&mut self) {
        let mut keeper = self.keeper.borrow_mut();
        match self.subject {
            Subject::Storage(id) => keeper.forget_storage(id),
            Subject::Log(id) => keeper.forget_log(id),
        }
    }
}

struct LogWatch<L> {
    logs: Vec<L>,
    workers: Vec<Worker>,
    failure: Promise<()>,
}

pub struct Ratekeeper<H, W: World> {
    id: Uid,
    host: H,
    world: W,
    knobs: RatekeeperKnobs,
    throttler: Throttler<H, W>,
    keeper: RefCell<Keeper>,
    servers: RefCell<BTreeMap<Uid, W::Storage>>,
    changes: Channel<Change<W::Storage>>,
}

impl<H: Host, W: World> Ratekeeper<H, W> {
    pub fn new(
        id: Uid,
        host: H,
        world: W,
        knobs: RatekeeperKnobs,
        throttler: Throttler<H, W>,
    ) -> Rc<Self> {
        let keeper = Keeper::new(knobs.rate, knobs.blob, host.now());
        Rc::new(Self {
            id,
            host,
            world,
            knobs,
            throttler,
            keeper: RefCell::new(keeper),
            servers: RefCell::default(),
            changes: Channel::default(),
        })
    }

    pub async fn run(self: Rc<Self>) -> Result<(), Fault> {
        let expiring = self.clone();
        let _expiry = Worker::start(async move { expiring.throttler.expire().await }, drop);
        let mut logs = LogWatch {
            logs: Vec::new(),
            workers: Vec::new(),
            failure: Promise::default(),
        };
        let nursery = Nursery::default();
        let died = |fault| Event::info(c"RatekeeperDied").because(fault);
        witnessed(&self.host, died, self.serve(&nursery, &mut logs))
            .await
            .or(Ok(()))
    }

    async fn serve(
        self: &Rc<Self>,
        nursery: &Nursery,
        logs: &mut LogWatch<W::Log>,
    ) -> Result<(), Fault> {
        self.host.report(Event::info(c"RatekeeperStarting"));
        self.start_monitors(nursery);
        self.describe_targets();
        let view = self.world.view();
        self.keeper_mut()
            .blob
            .start_in(view.service, self.host.now());
        self.adopt(view, logs);
        let mut tick = Promised::settled(Ok(())).boxed_local();
        let mut duty = Duty::Active;
        while duty == Duty::Active {
            let occasion = self
                .next_occasion(&mut tick, &logs.failure, nursery)
                .await?;
            duty = match occasion {
                Occasion::Tick => {
                    self.refresh(nursery)?;
                    tick = self
                        .host
                        .pause_about(self.knobs.metric_interval, Priority::DEFAULT_DELAY);
                    Duty::Active
                }
                Occasion::Rate(request) => {
                    self.grant(request)?;
                    Duty::Active
                }
                Occasion::Halt(HaltRequest { requester, reply }) => {
                    reply(());
                    self.host.report(
                        Event::info(c"RatekeeperHalted").detail(c"ReqID", requester.brief()),
                    );
                    Duty::Relieved
                }
                Occasion::Costs(report) => {
                    self.keeper_mut().add_costs(&report);
                    (report.reply)(());
                    Duty::Active
                }
                Occasion::Turn => {
                    let view = self.world.view();
                    self.keeper_mut()
                        .blob
                        .turn_to(view.service, self.host.now());
                    self.adopt(view, logs);
                    Duty::Active
                }
            };
        }
        Ok(())
    }

    async fn next_occasion(
        &self,
        tick: &mut Operation<()>,
        log_failure: &Promise<()>,
        nursery: &Nursery,
    ) -> Result<Occasion, Fault> {
        let occasions: [LocalBoxFuture<'_, Result<Occasion, Fault>>; 7] = [
            tick.map_ok(|()| Occasion::Tick).boxed_local(),
            self.world
                .rate_request()
                .map_ok(Occasion::Rate)
                .boxed_local(),
            self.world
                .halt_request()
                .map_ok(Occasion::Halt)
                .boxed_local(),
            self.world
                .cost_report()
                .map_ok(Occasion::Costs)
                .boxed_local(),
            log_failure
                .promised()
                .map_ok(|()| Occasion::Turn)
                .boxed_local(),
            self.world
                .change()
                .map_ok(|()| Occasion::Turn)
                .boxed_local(),
            nursery.failure().map_ok(|()| Occasion::Turn).boxed_local(),
        ];
        let (occasion, _, _) = select_all(occasions).await;
        occasion
    }

    fn start_monitors(self: &Rc<Self>, nursery: &Nursery) {
        nursery.add(self.world.answer_health_checks());
        let keeper = self.clone();
        nursery.add(async move { keeper.watch_configuration().await });
        let keeper = self.clone();
        nursery.add(async move { keeper.watch_servers().await });
        let (keeper, failure) = (self.clone(), Promise::default());
        nursery.add(failure.promised());
        nursery.add(async move { keeper.supervise_servers(failure).await });
        let keeper = self.clone();
        nursery.add(async move { keeper.audit_servers().await });
        nursery.add(self.world.announce_role());
        let keeper = self.clone();
        nursery.add(async move { keeper.throttler.monitor().await });
        match self.knobs.blob.throttling {
            BlobThrottling::Disabled => {}
            BlobThrottling::Enabled => {
                let keeper = self.clone();
                nursery.add(async move { keeper.watch_blob_workers().await });
            }
        }
        let keeper = self.clone();
        nursery.add(async move { keeper.bill_writes().await });
    }

    fn describe_targets(&self) {
        let RateKnobs { normal, .. } = self.knobs.rate;
        let window = self.knobs.rate.window();
        let described = |kind, buffer: Buffer| {
            Event::info(kind)
                .detail(c"Target", buffer.target)
                .detail(c"Spring", buffer.spring)
        };
        self.host.report(
            described(c"RkTLogQueueSizeParameters", normal.log)
                .detail(c"Rate", normal.log.write_rate(window)),
        );
        self.host.report(
            described(c"RkStorageServerQueueSizeParameters", normal.storage)
                .detail(c"EBrake", self.knobs.hard_storage_limit)
                .detail(c"Rate", normal.storage.write_rate(window)),
        );
    }

    fn adopt(self: &Rc<Self>, view: View<W::Log>, watch: &mut LogWatch<W::Log>) {
        let ids = |logs: &[W::Log]| logs.iter().map(W::Log::id).collect::<Vec<Uid>>();
        if ids(&view.logs) != ids(&watch.logs) {
            watch.workers.drain(..).rev().for_each(drop);
            watch.logs = view.logs;
            watch.workers.extend(watch.logs.iter().map(|log| {
                let (keeper, log, failure) = (self.clone(), log.clone(), watch.failure.clone());
                Worker::start(async move { keeper.follow_log(log).await }, move |ending| {
                    failure.settle(ending)
                })
            }));
        }
        self.keeper_mut().remote = view.remote;
    }

    fn refresh(&self, nursery: &Nursery) -> Result<(), Fault> {
        self.keeper_mut().sample(self.host.now());
        self.update_rate(Supply::Normal, nursery)?;
        self.update_rate(Supply::Batch, nursery)?;
        let now = self.host.now();
        let mut keeper = self.keeper_mut();
        keeper.review_batch_supply(self.knobs.limited_ratio, now);
        keeper.forget_silent_proxies(now);
        Ok(())
    }

    fn update_rate(&self, supply: Supply, nursery: &Nursery) -> Result<(), Fault> {
        let RateKnobs {
            explanations,
            explanation_odds,
            ..
        } = self.knobs.rate;
        let journal = Journal::new(match explanations {
            Explanations::Sampled if self.host.uniform() < explanation_odds => {
                Explanations::Sampled
            }
            _ => Explanations::Omitted,
        });
        let now = self.host.now();
        match supply {
            Supply::Normal => self.world.publish_throughput(self.keeper().throughput(now)),
            Supply::Batch => {}
        }
        let updated = self.keeper_mut().update(
            Circumstances {
                supply,
                pace: self.world.pace(),
                patience: match self.host.setting() {
                    Setting::Simulated => Patience::Limited,
                    Setting::Real => Patience::Endless,
                },
                now,
            },
            &journal,
        );
        journal.into_steps().into_iter().try_for_each(|step| {
            match (step, supply) {
                (Step::Event(event), _) => self.host.report(event),
                (Step::Observation(id), Supply::Normal) => {
                    nursery.add(self.observe(id, &self.keeper().storage[&id], now)?);
                }
                (Step::Observation(_), Supply::Batch) => {}
            }
            Ok(())
        })?;
        let update = updated
            .map_err(|_| Fault::violated("blob workers do not stay behind in a simulation"))?;
        self.world.publish_limit(&update.figures, update.unbounded);
        if self.host.uniform() < UPDATE_ODDS {
            self.world.publish_figures(
                &update.figures,
                &self.throttler.census(),
                self.keeper().batch_throughput(now),
            );
        }
        Ok(())
    }

    fn observe(&self, id: Uid, storage: &StorageTracker, now: f64) -> Result<Operation<()>, Fault> {
        let queue = storage.backlog.queue(now);
        let strain = self.knobs.throttling.strain(queue);
        self.throttler.observe(&StorageLoad {
            id,
            zone: storage.locality.zone.as_ref(),
            queue,
            lag: storage.durability_lag(now),
            sustainable: (strain > 0.0).then(|| 1.0 / strain),
            reads: &storage.busy_reads,
            writes: &storage.busy_writes,
        })
    }

    fn grant(&self, request: RateRequest) -> Result<(), Fault> {
        let now = self.host.now();
        let RateRequest {
            requester,
            released,
            version,
            tags,
            detail,
            reply,
        } = request;
        let previous = self
            .keeper_mut()
            .count_released(requester, released, version, now);
        tags.iter()
            .filter(|_| previous.released.total > 0)
            .for_each(|requests| self.throttler.add_requests(&requests.tag, requests.count));
        let throttling = self.throttling_for(requester, previous, now)?;
        let grant = {
            let keeper = self.keeper();
            let proxies = keeper.proxy_count() as f64;
            RateGrant {
                rate: keeper.tps(Supply::Normal) / proxies,
                batch_rate: keeper.tps(Supply::Batch) / proxies,
                lease: self.knobs.metric_interval,
                limit: keeper.tps(Supply::Normal),
                batch_supply: keeper.batch_supply,
                health: match detail {
                    Detail::Summary => keeper.health.summary(),
                    Detail::Complete => keeper.health.clone(),
                },
                throttling,
            }
        };
        reply(grant);
        Ok(())
    }

    fn throttling_for(
        &self,
        requester: Uid,
        previous: Proxy,
        now: f64,
    ) -> Result<Throttling, Fault> {
        let revision = self.throttler.revision();
        let is_due = previous.throttling_revision != revision
            || now > previous.throttling_time + self.knobs.push_interval;
        let throttling = is_due
            .then(|| {
                let proxies = {
                    let mut keeper = self.keeper_mut();
                    *keeper.proxy_mut(requester) = Proxy {
                        throttling_revision: revision,
                        throttling_time: now,
                        ..*keeper.proxy_mut(requester)
                    };
                    keeper.proxy_count() as i32
                };
                match self.knobs.enforcement {
                    Enforcement::Clients => Ok(Throttling::Clients(self.throttler.client_limits())),
                    Enforcement::Proxies => {
                        self.throttler.proxy_rates(proxies).map(Throttling::Proxies)
                    }
                }
            })
            .transpose()?;
        Ok(match self.knobs.publication {
            Publication::Enforced => throttling.unwrap_or(Throttling::Unchanged),
            Publication::ReportOnly => Throttling::Unchanged,
        })
    }

    async fn watch_configuration(&self) -> Result<(), Fault> {
        let transaction = self.world.transaction();
        loop {
            transaction.restart();
            while let Err(fault) = attempted(
                |fault| transaction.recover(fault),
                self.follow_configuration(&transaction),
            )
            .await
            {
                transaction.recover(fault).await?;
            }
        }
    }

    async fn follow_configuration(&self, transaction: &W::Transaction) -> Result<(), Fault> {
        transaction.prepare();
        let rows = transaction.scan(CONFIGURATION).await?;
        proxy_events(&rows, self.knobs.proxies)
            .into_iter()
            .for_each(|event| self.host.report(event));
        self.keeper_mut().configuration = Configuration::from_iter(&rows);
        let signals = CONFIGURATION_SIGNALS.map(|key| transaction.watch(key));
        transaction.commit().await?;
        let (signal, _, _) = select_all(signals).await;
        signal
    }

    async fn watch_servers(&self) -> Result<(), Fault> {
        let survey = self.world.survey();
        let mut known = BTreeMap::new();
        loop {
            if let Err(fault) = attempted(
                |fault| survey.recover(fault),
                self.list_servers(&survey, &mut known),
            )
            .await
            {
                self.host.report(
                    Event::info(c"RatekeeperGetSSListError")
                        .because(fault)
                        .once_per_second(),
                );
                survey.recover(fault).await?;
            }
        }
    }

    async fn list_servers(
        &self,
        survey: &W::Survey,
        known: &mut BTreeMap<Uid, W::Storage>,
    ) -> Result<(), Fault> {
        let latency = self.host.now() - self.keeper().last_listing;
        if latency > 2.0 * self.knobs.list_interval {
            self.host.report(
                Event::new(Severity::Alarm, c"RatekeeperGetSSListLongLatency")
                    .detail(c"Latency", latency),
            );
        }
        survey.prepare(Access::Urgent);
        let servers = survey.servers().await?;
        self.keeper_mut().last_listing = self.host.now();
        let mut previous = std::mem::take(known);
        servers.into_iter().for_each(|server| {
            let id = server.id();
            let is_unchanged = previous.remove(&id).is_some_and(|previous| {
                server.is_reached_like(&previous) && server.admission() == previous.admission()
            });
            self.remember(known, server.clone());
            if !is_unchanged {
                self.changes.send(Change::Joined(server));
            }
        });
        previous
            .into_keys()
            .for_each(|id| self.changes.send(Change::Left(id)));
        survey.restart();
        self.host
            .pause(self.knobs.list_interval, Priority::DEFAULT_DELAY)
            .await
    }

    fn remember(&self, servers: &mut BTreeMap<Uid, W::Storage>, server: W::Storage) {
        if servers.insert(server.id(), server).is_none() {
            self.world.discard_id();
        }
    }

    async fn supervise_servers(self: &Rc<Self>, failure: Promise<()>) -> Result<(), Fault> {
        let mut followers = Table::<Uid, Option<Worker>>::default();
        let mut latest = None;
        loop {
            let change = latest.insert(self.changes.receive().await);
            self.host.pause(0.0, Priority::DEFAULT_DELAY).await?;
            match change {
                Change::Joined(server) => match server.role() {
                    Role::Primary => {
                        let id = server.id();
                        let follower = followers.get_or_insert_with(&id, || None);
                        *follower = None;
                        let (keeper, followed) = (self.clone(), server.clone());
                        let failure = failure.clone();
                        *follower = Some(Worker::start(
                            async move { keeper.follow_server(followed).await },
                            move |ending| failure.settle(ending),
                        ));
                        self.remember(&mut self.servers.borrow_mut(), server.clone());
                    }
                    Role::Testing => {}
                },
                Change::Left(id) => {
                    followers.remove(id);
                    self.servers.borrow_mut().remove(id);
                }
            }
        }
    }

    async fn follow_server(&self, server: W::Storage) -> Result<(), Fault> {
        let id = server.id();
        self.keeper_mut().track_storage(id, server.locality());
        let _tracked = Tracked {
            keeper: &self.keeper,
            subject: Subject::Storage(id),
        };
        let described = |kind| {
            Event::info(kind)
                .detail(c"StorageServer", id.brief())
                .detail(c"Locality", server.locality_text())
        };
        self.host.report(described(c"RkTrackStorageStart"));
        loop {
            if let Err(fault) = asserting(self.hear_server(&server)).await {
                self.keeper_mut().miss_storage(id);
                self.host
                    .report(described(c"RkTrackStorageError").because(fault));
            }
        }
    }

    async fn hear_server(&self, server: &W::Storage) -> Result<(), Fault> {
        let id = server.id();
        match server.report().await? {
            Some(report) => {
                let now = self.host.now();
                self.keeper_mut()
                    .hear_storage(id, report, server.admission(), now);
            }
            None => {
                let standing = self.keeper_mut().miss_storage(id);
                self.report_silence(
                    standing,
                    Event::info(c"RkStorageServerDidNotRespond")
                        .detail(c"StorageServer", id.brief()),
                );
            }
        }
        self.rest_until(server.recovery()).await
    }

    async fn follow_log(&self, log: W::Log) -> Result<(), Fault> {
        let id = log.id();
        self.keeper_mut().track_log(id);
        let _tracked = Tracked {
            keeper: &self.keeper,
            subject: Subject::Log(id),
        };
        self.host
            .report(Event::info(c"RkTrackTlog").detail(c"TransactionLog", id.brief()));
        let Err(fault) = asserting(self.converse(&log)).await;
        self.host.report(
            Event::info(c"RkTrackTlogError")
                .detail(c"TransactionLog", id.brief())
                .because(fault),
        );
        Err(fault)
    }

    async fn converse(&self, log: &W::Log) -> Result<Infallible, Fault> {
        loop {
            self.hear_log(log).await?;
        }
    }

    async fn hear_log(&self, log: &W::Log) -> Result<(), Fault> {
        let id = log.id();
        match log.report().await? {
            Some(report) => self.keeper_mut().hear_log(id, report, self.host.now()),
            None => {
                let standing = self.keeper_mut().miss_log(id);
                self.report_silence(
                    standing,
                    Event::info(c"RkTLogDidNotRespond").detail(c"TransactionLog", id.brief()),
                );
            }
        }
        self.rest_until(log.recovery()).await
    }

    async fn rest_until(&self, recovery: Operation<()>) -> Result<(), Fault> {
        let pause = self
            .host
            .pause_about(self.knobs.metric_interval, Priority::DEFAULT_DELAY);
        try_join(pause, recovery).await.map(drop)
    }

    fn report_silence(&self, previous: Standing, event: Event) {
        match previous {
            Standing::Silent => {}
            Standing::Responding => self.host.report(event),
        }
    }

    async fn audit_servers(&self) -> Result<(), Fault> {
        match self.host.setting() {
            Setting::Real => Ok(()),
            Setting::Simulated => {
                let survey = self.world.blank_survey();
                survey.restart();
                let mut excesses = 0;
                let unread = |_| Event::info(c"RateKeeperFailedToReadSSList").by(Reporter::Nobody);
                loop {
                    let audit = self.audit(&survey, &mut excesses);
                    if let Err(fault) = attempted(
                        |fault| survey.recover(fault),
                        witnessed(&self.host, unread, audit),
                    )
                    .await
                    {
                        survey.recover(fault).await?;
                    }
                }
            }
        }
    }

    async fn audit(&self, survey: &W::Survey, excesses: &mut u32) -> Result<(), Fault> {
        survey.prepare(Access::Privileged);
        let listed = survey.servers().await?.len() as i64;
        let known = self.servers.borrow().len() as i64;
        let measured = self.keeper().health.storage.len() as i64;
        let is_excessive = known.max(measured) - listed > i64::from(self.knobs.most_excess);
        *excesses = match is_excessive {
            true => *excesses + 1,
            false => 0,
        };
        if *excesses > TOLERATED_EXCESSES {
            self.host.report(
                Event::error(c"TooManySSInRK")
                    .by(Reporter::Nobody)
                    .detail(c"Threshold", i64::from(self.knobs.most_excess))
                    .detail(c"ServerListSize", listed)
                    .detail(c"InterfaceSize", known)
                    .detail(c"MetricSize", measured),
            );
        }
        let is_consistent = {
            let keeper = self.keeper();
            self.servers
                .borrow()
                .keys()
                .all(|id| keeper.storage.contains_key(id) && keeper.health.storage.contains_key(id))
        };
        assert!(is_consistent, "every known server is measured");
        self.host
            .pause(self.knobs.census_interval, Priority::DEFAULT_DELAY)
            .await?;
        survey.restart();
        Ok(())
    }

    async fn bill_writes(&self) -> Result<(), Fault> {
        let mut receipts: Vec<Operation<()>> = Vec::new();
        loop {
            let start = self.host.now();
            self.host
                .pause(self.knobs.measurement_interval, Priority::DEFAULT_DELAY)
                .await?;
            receipts.clear();
            let elapsed = self.host.now() - start;
            let bills: Vec<_> = self
                .keeper_mut()
                .storage
                .iter_mut()
                .map(|(id, storage)| (*id, storage.bill(elapsed, self.knobs.least_write_rate)))
                .collect();
            let servers = self.servers.borrow();
            receipts.extend(bills.iter().filter_map(|(id, bill)| {
                servers.get(id).map(|server| server.charge(self.id, bill))
            }));
        }
    }

    async fn watch_blob_workers(&self) -> Result<(), Fault> {
        let interval = self.knobs.metric_interval * self.knobs.jitter_offset;
        let rounds = (self.knobs.blob.fetch_interval / interval) as i64;
        let mut watch = BlobWatch::default();
        loop {
            while self.keeper().configuration.blob_granules == BlobGranules::Disabled {
                self.host
                    .pause(self.knobs.list_interval, Priority::DEFAULT_DELAY)
                    .await?;
            }
            let pause = self.host.pause(interval, Priority::DEFAULT_DELAY);
            let version = self.find_blob_workers(&mut watch, rounds).await?;
            if !watch.workers.is_empty() {
                self.measure_blob_workers(&mut watch, version).await?;
            }
            pause.await?;
        }
    }

    async fn find_blob_workers(
        &self,
        watch: &mut BlobWatch<W::Blob>,
        rounds: i64,
    ) -> Result<i64, Fault> {
        watch.round += 1;
        match watch.round == rounds || watch.vitality == Vitality::Failing {
            true => {
                watch.round = 0;
                let (ranges, Fleet { workers, version }) =
                    try_join(self.find_blob_ranges(), async {
                        self.world.blob_fleet().await
                    })
                    .await?;
                watch.workers = workers;
                self.keeper_mut().blob.learn_ranges(ranges);
                Ok(version)
            }
            false => Ok(self.keeper().blob.latest_version()),
        }
    }

    async fn find_blob_ranges(&self) -> Result<BlobRanges, Fault> {
        let survey = self.world.survey();
        let read = || {
            attempted(
                |fault| survey.recover(fault),
                self.read_blob_ranges(&survey),
            )
        };
        let mut found = read().await;
        while let Err(fault) = found {
            survey.recover(fault).await?;
            found = read().await;
        }
        found
    }

    async fn read_blob_ranges(&self, survey: &W::Survey) -> Result<BlobRanges, Fault> {
        survey.prepare(Access::Privileged);
        survey.blob_ranges().await
    }

    async fn measure_blob_workers(
        &self,
        watch: &mut BlobWatch<W::Blob>,
        latest: i64,
    ) -> Result<(), Fault> {
        let blocked = self.world.blocked_assignments();
        let answers: Vec<Operation<Option<i64>>> = watch
            .workers
            .iter()
            .map(|worker| worker.oldest_version(latest))
            .collect();
        if let Some(blocked) = blocked
            && blocked.await? == Some(0)
        {
            self.keeper_mut().blob.unblock(self.host.now());
        }
        let versions = gathered(answers).await?;
        let silent = versions.iter().position(Option::is_none);
        watch.vitality = match silent {
            Some(_) => Vitality::Failing,
            None => Vitality::Sound,
        };
        let (version, place) = silent.map_or_else(
            || {
                versions.iter().flatten().enumerate().fold(
                    (latest, 0),
                    |(least, slowest), (place, version)| match *version < least {
                        true => (*version, place),
                        false => (least, slowest),
                    },
                )
            },
            |silent| (0, silent),
        );
        let now = self.host.now();
        self.keeper_mut().blob.advance(version, now);
        if now - watch.last_report > self.knobs.blob.log_interval {
            watch.last_report = now;
            let slowest = watch.workers[place].id();
            self.host
                .report(self.keeper().blob.progress_event(version, slowest, now));
        }
        Ok(())
    }

    fn keeper(&self) -> Ref<'_, Keeper> {
        self.keeper.borrow()
    }

    fn keeper_mut(&self) -> RefMut<'_, Keeper> {
        self.keeper.borrow_mut()
    }
}
