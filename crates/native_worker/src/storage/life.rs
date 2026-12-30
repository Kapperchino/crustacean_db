use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction};
use crustacean_core::{error::ErrorCode, tag::Tag};
use crustacean_native_database::{database::NativeDatabase, transaction::NativeTransaction};
use crustacean_native_network::service::{Asked, Caller, Inbox, Outflow};
use crustacean_runtime::{
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::{Promise, Promised},
};
use crustacean_shard_movement::membership::Enrolled;
use crustacean_storage::ring::Disposal;
use crustacean_storage_server::{
    core::run_core,
    estate::{Deed, Layout, Tenancy},
    intake::Limits,
    oversight::report_fetches,
    recollection::{Recollection, recollect},
    registration::{Membership, Outcast, Transactor, await_removal, load_tenants, register},
    startup::{KnownServer, NewServer, Origin, Server as Startable, Step},
    tag_pops::Tenure,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::Rows,
        log::StorageBytes,
        recruitment::InitializeStorageReply,
        settings::StoreType,
        storage::{KeyValuesStreamReply, StorageServerInterface},
    },
    reply::Request,
    uid::Uid,
};
use crustacean_worker::engine::Engine as Kind;
use futures::{
    FutureExt,
    future::{pending, ready},
};

use crate::{counters::Ledger as Metrics, employment::Post, household::Household, voice::Voice};

use super::{
    archive::{Facts, Shelves},
    census::Census,
    desks::Desks,
    duty::Duty,
    feeds,
    joining::joined,
    ledger::Count,
    mapped::{Entrance, Sources},
    moving::Records,
    reads::{Outlet, Page, Question, Reply},
    registering::Registering,
    server::Server,
    state::every_key,
    tagging::MEASURED_EVERY,
    watching::{Call, Hall},
};

pub struct Home {
    pub household: Rc<Household>,
    pub server: Rc<Server<Voice>>,
    pub interface: RefCell<StorageServerInterface>,
    pub desks: Rc<Desks>,
    pub database: NativeDatabase,
    pub kind: Kind,
    pub store_type: StoreType,
    pub instance: i64,
}

impl Home {
    fn voice(&self) -> &Voice {
        &self.server.state.host
    }

    fn registering(&self, admission: Option<Promised<()>>) -> Registering {
        Registering::new(
            &self.server,
            &self.household,
            &self.interface.borrow(),
            admission,
            &self.database,
        )
    }

    fn register(&self) {
        let reading = &self.server.reading;
        let registering = self.registering(Some(reading.accepting.promised()));
        let registered = reading.registered.clone();
        self.server.state.crew.add(async move {
            registered.settle(register(registering).await);
            Ok(())
        });
    }

    fn open(&self) -> Operation<()> {
        self.server.state.vault.engine().opened()
    }

    fn commit(&self) -> Operation<()> {
        self.server.state.vault.engine().commit()
    }

    fn close(&self, disposal: Disposal) {
        let closed = self.server.state.vault.engine().close(disposal);
        let host = self.voice().clone();
        self.voice().spawn(
            async move {
                closed.await.unwrap_or_else(|fault| {
                    host.report(Event::error(c"StorageCloseFailed").because(fault));
                });
            }
            .boxed_local(),
        );
    }

    fn serve(self: &Rc<Self>) -> Operation<()> {
        let duty = Duty::new(self);
        async move { run_core(duty).await.map(|never| match never {}) }.boxed_local()
    }

    fn give_up_shards(&self) {
        let ground = &self.server.state.ground;
        let nobody = Tenancy::Unassigned;
        ground
            .place(Layout::Logical, every_key(), nobody, Deed::default())
            .unwrap_or_default();
    }
}

pub struct Newcomer {
    pub home: Rc<Home>,
    pub seed: Tag,
    pub recruiter: RefCell<Option<Caller<InitializeStorageReply>>>,
    pub membership: Rc<Cell<Option<Enrolled>>>,
}

pub struct Returner {
    pub home: Rc<Home>,
    pub recovered: Promise<()>,
    pub facts: Rc<RefCell<Facts>>,
    pub announced: RefCell<Eventual<()>>,
    pub outcast: Option<NativeTransaction>,
}

macro_rules! startable {
    ($life:ty, $abandon:expr) => {
        impl Startable for $life {
            type Host = Voice;

            fn host(&self) -> &Voice {
                self.home.voice()
            }

            fn open_storage(&self) -> Operation<()> {
                self.home.open()
            }

            fn commit_storage(&self) -> Operation<()> {
                self.home.commit()
            }

            fn count_commit(&self) {
                self.home.server.state.vault.ledger.count(Count::KvCommits);
            }

            fn learn_encryption(&self) -> Operation<()> {
                ready(Ok(())).boxed_local()
            }

            fn register(&self) {
                self.home.register();
            }

            fn serve(&self) -> Operation<()> {
                self.home.serve()
            }

            fn abandon(&self) {
                $abandon(self);
            }

            fn shut_down(&self) {
                self.home.give_up_shards();
            }

            fn dispose_storage(&self, fault: &Fault) {
                let removed = Event::info(c"KVSRemoved").detail(c"Reason", fault.code.name());
                self.host().report(removed);
                self.home.close(Disposal::Delete);
            }

            fn close_storage(&self) {
                self.home.close(Disposal::Keep);
            }

            fn report_end(&self, fault: &Fault) {
                let ended = Event::info(c"StorageServerTerminated");
                self.host().report(ended.because(*fault));
            }

            fn stop_serving(&self) {
                self.home.server.state.crew.dismiss();
            }

            fn release_requests(&self) {}
        }
    };
}

startable!(Newcomer, |newcomer: &Newcomer| {
    let recruiter = newcomer.recruiter.take();
    recruiter
        .into_iter()
        .for_each(|recruiter| recruiter.answer(Err(ErrorCode::RECRUITMENT_FAILED)));
});

startable!(Returner, |returner: &Returner| returner
    .recovered
    .settle(Ok(())));

impl NewServer for Newcomer {
    fn report(&self, step: Step) {
        let step = match step {
            Step::StorageOpened => "5.StorageInited",
            Step::StorageCommitted => "6.StorageCommitted",
            Step::EncryptionKnown => "7.EncryptionMode",
            Step::ServerAdded => "8.StorageServerAdded",
            Step::TenantsKnown => "9.TenantMapInited",
            Step::ServerDurable => "10.NewStorageServerDurable",
            Step::Recruited => "11.RecruitReplied",
        };
        self.host().report(
            Event::info(c"StorageServerInitProgress")
                .detail(c"EngineType", self.home.kind.name())
                .detail(c"Step", step),
        );
    }

    fn create_folders(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn origin(&self) -> Origin {
        match self.seed {
            Tag::INVALID => Origin::Recruit,
            _ => Origin::Seed,
        }
    }

    fn accept_requests(&self) {
        self.home.interface.borrow_mut().accepting_requests = Flag::On;
        self.home.server.reading.accepting.settle(Ok(()));
    }

    fn join(&self) -> Operation<()> {
        let home = &self.home;
        let joined = joined(self.host(), &home.database, &home.interface.borrow());
        let membership = self.membership.clone();
        async move {
            membership.set(Some(joined.await?));
            Ok(())
        }
        .boxed_local()
    }

    fn adopt_membership(&self) {
        let server = &self.home.server;
        self.membership.get().into_iter().for_each(|enrolled| {
            server.reading.adopt_tag(enrolled.tag, Vec::new());
            server.state.begin_at(enrolled.version.previous());
        });
    }

    fn load_tenants(&self) -> Operation<()> {
        let loader = Census::new(&self.home);
        load_tenants(loader).boxed_local()
    }

    fn adopt_seed(&self) {
        self.home
            .server
            .reading
            .adopt_tag(self.seed, Vec::<Tenure>::new());
    }

    fn make_durable(&self) {
        let server = &self.home.server;
        server.state.found_store(server.id);
    }

    fn answer_recruiter(&self) {
        let server = &self.home.server;
        let version = server.state.versions.current.get();
        self.host().report(
            Event::info(c"StorageServerInit")
                .detail(c"EngineType", self.home.kind.name())
                .detail(c"Version", version.0)
                .detail(c"SeedTag", self.seed.to_string())
                .detail(c"TssPair", ""),
        );
        if let Some(recruiter) = self.recruiter.take() {
            recruiter.answer(Ok(InitializeStorageReply {
                interface: self.home.interface.borrow().clone(),
                added_version: version,
            }));
        }
        server.state.vault.gauges.finish_restoration();
    }
}

impl KnownServer for Returner {
    fn report_restart(&self) {
        self.host().report(Event::info(c"StorageServerRebootStart"));
    }

    fn never_belonged(&self) -> Operation<()> {
        let id = self.home.server.id;
        let voice = self.host().clone();
        match &self.outcast {
            None => pending().boxed_local(),
            Some(transaction) => await_removal(Banished {
                voice,
                id,
                transaction: transaction.clone(),
            })
            .boxed_local(),
        }
    }

    fn report_disposal(&self) {
        self.host().report(Event::info(c"DisposeStorageServer"));
    }

    fn recollect(&self) -> Operation<Recollection> {
        let reeve = self.home.server.reeve.clone();
        recollect(Shelves::new(reeve, self.facts.clone())).boxed_local()
    }

    fn announce_recovery(&self) {
        self.recovered.settle(Ok(()));
    }

    fn adopt_identity(&self, elapsed: f64) -> Result<(), Fault> {
        let facts = self.facts.borrow();
        let server = &self.home.server;
        self.host()
            .report(Event::info(c"SSTimeRestoreDurableState").detail(c"TimeTaken", elapsed));
        server.reading.recollect(&facts);
        match facts.id == server.id {
            true => {
                self.host().report(
                    Event::info(c"StorageServerReboot").detail(c"Version", facts.version.0),
                );
                Ok(())
            }
            false => Err(Fault::violated("a store belongs to its server")),
        }
    }

    fn announce(&self) {
        let registering = self.home.registering(None);
        self.announced
            .replace(Eventual::launch(register(registering)));
    }

    fn announced(&self) -> Operation<()> {
        let announced = self.announced.borrow().clone();
        async move { announced.await }.boxed_local()
    }

    fn report_serving(&self, elapsed: f64) {
        self.host()
            .report(Event::info(c"StorageServerStartingCore").detail(c"TimeTaken", elapsed));
    }
}

struct Banished {
    voice: Voice,
    id: Uid,
    transaction: NativeTransaction,
}

impl Transactor for Banished {
    fn recover(&self, fault: Fault) -> Operation<()> {
        self.transaction.recover(fault)
    }
}

impl Outcast for Banished {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn membership(&self) -> Operation<Membership> {
        let (transaction, id) = (self.transaction.clone(), self.id);
        async move {
            transaction.claim(Privilege::FirstInLine)?;
            transaction.claim(Privilege::SystemKeys)?;
            is_banished(&transaction, id).await
        }
        .boxed_local()
    }

    fn retry_delay(&self) -> f64 {
        REMOVAL_RETRY
    }

    fn retry(&self, attempt: i32) {
        self.transaction.reset().unwrap_or_default();
        self.voice.report(
            Event::info(c"RemoveStorageServerRetrying")
                .detail(c"Count", i64::from(attempt))
                .detail(c"CanRemove", 0_i64),
        );
    }

    fn report_failure(&self, fault: &Fault) {
        let retrying = Event::info(c"RemoveStorageServerRetrying");
        self.voice.report(retrying.because(*fault));
    }
}

const TENANTS_REQUIRED: u32 = 2;
const REMOVAL_RETRY: f64 = 1.0;

async fn is_banished(transaction: &NativeTransaction, id: Uid) -> Result<Membership, Fault> {
    let prefix = Bytes::from(super::keeper::shards_of(id));
    let whole = every_key().prefixed(&prefix);
    let first = transaction.get(&prefix).await?;
    let boundaries = transaction.scan(&whole, 2).await?.every();
    let is_assigned = first.is_some_and(|value| super::keeper::assigns(&value));
    Ok(match boundaries.len() <= 1 && !is_assigned {
        true => Membership::Gone,
        false => Membership::Possible,
    })
}

const STREAM_LIMIT: i64 = 2_000_000;

struct Outbound(Rc<Outflow<KeyValuesStreamReply>>);

impl Outlet for Outbound {
    fn ready(&self) -> Operation<()> {
        let outflow = self.0.clone();
        async move { outflow.ready().await }.boxed_local()
    }

    fn send(&self, page: Page) -> Result<(), Fault> {
        self.0.send(|consignment| KeyValuesStreamReply {
            acknowledge: consignment.acknowledge,
            sequence: consignment.sequence,
            rows: Rows(page.rows),
            version: page.version,
            more: page.more,
            cached: Flag::Off,
        })
    }

    fn end(&self, code: ErrorCode) {
        self.0.end(code);
    }
}

impl Home {
    pub fn show(&self, post: &Post) {
        let interface = self.interface.borrow();
        let shown = [
            ("recruited.getValue", interface.get_value.clone()),
            ("recruited.getKey", interface.get_key()),
            ("recruited.getKeyValues", interface.get_key_values()),
            (
                "recruited.getMappedKeyValues",
                interface.get_mapped_key_values(),
            ),
            ("recruited.getShardState", interface.get_shard_state()),
            ("recruited.waitMetrics", interface.wait_metrics()),
            ("recruited.splitMetrics", interface.split_metrics()),
            (
                "recruited.getReadHotRanges",
                interface.get_read_hot_ranges(),
            ),
            (
                "recruited.getRangeSplitPoints",
                interface.get_range_split_points(),
            ),
            (
                "recruited.getStorageMetrics",
                interface.get_storage_metrics(),
            ),
            ("recruited.waitFailure", interface.wait_failure()),
            (
                "recruited.getQueuingMetrics",
                interface.get_queuing_metrics(),
            ),
            ("recruited.getKeyValueStoreType", interface.get_store_type()),
            ("recruited.watchValue", interface.watch_value()),
            (
                "recruited.getKeyValuesStream",
                interface.get_key_values_stream(),
            ),
            ("recruited.changeFeedStream", interface.change_feed_stream()),
            ("recruited.changeFeedPop", interface.change_feed_pop()),
            (
                "recruited.changeFeedVersionUpdate",
                interface.change_feed_version_update(),
            ),
        ];
        let host = self.household.host();
        shown
            .iter()
            .for_each(|(name, stream)| post.show(host, name, stream));
    }

    pub fn limits(&self) -> Limits {
        self.household.tuning.storage_brake
    }

    pub fn serve_reads(&self, hall: &Rc<Hall<Voice>>) {
        self.attend(
            |desks| &desks.values,
            |server, request, reply| {
                server.read_value(Question { request, reply });
            },
        );
        self.attend(
            |desks| &desks.keys,
            |server, request, reply| {
                server.read_key(Question { request, reply });
            },
        );
        self.attend(
            |desks| &desks.ranges,
            |server, request, reply| {
                server.read_range(Question { request, reply });
            },
        );
        let (database, household) = (self.database.clone(), self.household.clone());
        self.attend(
            |desks| &desks.mapped,
            move |server, request, reply| {
                let news = household.news.get();
                let mode = news.map(|news| news.0.client.tenant_mode.mode);
                let sources = Sources {
                    database: database.clone(),
                    entrance: match mode {
                        Some(TENANTS_REQUIRED) => Entrance::TenantsOnly,
                        _ => Entrance::Everyone,
                    },
                };
                server.read_mapped(Question { request, reply }, sources);
            },
        );
        let (desks, server) = (self.desks.clone(), self.server.clone());
        self.server.state.crew.rely_on(async move {
            loop {
                let Asked { request, caller } = desks.streams.next().await?;
                let outflow = Outflow::open(caller, STREAM_LIMIT);
                outflow.into_iter().for_each(|outflow| {
                    let outlet = Rc::new(Outbound(Rc::new(outflow)));
                    server.read_stream(request.clone(), outlet);
                });
            }
        });
        feeds::serve(&self.server, &self.desks);
        let server = self.server.clone();
        self.server.state.crew.rely_on(async move {
            loop {
                server.tagging.measure();
                let pause = server
                    .state
                    .host
                    .pause(MEASURED_EVERY, Priority::DEFAULT_DELAY);
                pause.await?;
            }
        });
        let voice = self.server.state.host.clone();
        let following = self.server.banding.clone();
        let household = self.household.clone();
        self.server
            .state
            .crew
            .rely_on(following.follow(household, voice));
        let records = Records(self.server.state.clone());
        self.server.state.crew.rely_on(async move {
            let Err(fault) = report_fetches(records).await;
            Err(fault)
        });
        let (desks, hall) = (self.desks.clone(), hall.clone());
        self.server.state.crew.rely_on(async move {
            loop {
                let Asked { request, caller } = desks.watches.next().await?;
                hall.ask(Call {
                    request,
                    reply: Box::new(move |outcome| caller.answer(outcome)),
                });
            }
        });
    }

    fn attend<Q: Request + 'static>(
        &self,
        inbox: impl Fn(&Desks) -> &Inbox<Q> + 'static,
        answer: impl Fn(&Rc<Server<Voice>>, Q, Reply<Q>) + 'static,
    ) {
        let (desks, server) = (self.desks.clone(), self.server.clone());
        self.server.state.crew.rely_on(async move {
            loop {
                let Asked { request, caller } = inbox(&desks).next().await?;
                let reply = Box::new(move |reply| caller.answer(Ok(reply)));
                answer(&server, request, reply);
            }
        });
    }

    pub fn report_metrics(&self, hall: &Rc<Hall<Voice>>) {
        let ledger = Metrics {
            kind: c"StorageMetrics",
            topic: format!("{}/StorageMetrics", self.server.id).into(),
            id: self.server.id,
        };
        let (server, desks, hall) = (self.server.clone(), self.desks.clone(), hall.clone());
        let engine = self.kind.name();
        let further = move |event| described(event, &server, &desks.space(), &hall, engine);
        let counters = self.server.state.vault.ledger.counters().clone();
        let logging = counters.log(self.voice().clone(), ledger, further);
        self.server.state.crew.rely_on(logging);
    }
}

fn described(
    event: Event,
    server: &Server<Voice>,
    space: &StorageBytes,
    hall: &Hall<Voice>,
    engine: &'static str,
) -> Event {
    let (state, reading) = (&server.state, &server.reading);
    let (versions, turnstile) = (&state.versions, &server.serving.turnstile);
    let meters = state.vault.gauges.meters();
    let stored = meters.bytes.estimate(b"", b"\xff\xff");
    let tag = reading.tag.get().map(|tag| tag.to_string());
    let nothing = [
        c"ServeFetchCheckpointActive",
        c"ServeFetchCheckpointWaiting",
        c"ServeValidateStorageActive",
        c"ServeValidateStorageWaiting",
    ];
    let event = event
        .detail(c"LastTLogVersion", versions.logged.get().0)
        .detail(c"Version", versions.current.get().0)
        .detail(c"StorageVersion", versions.oldest.get().0)
        .detail(c"DurableVersion", versions.durable.get().0)
        .detail(c"DesiredOldestVersion", versions.desired.get().0)
        .detail(c"VersionLag", reading.lag.get())
        .detail(c"LocalRate", (server.rate() * 100.0) as i64)
        .detail(c"QueryQueueMax", server.serving.most_queued.take())
        .detail(c"BytesStored", stored)
        .detail(c"ActiveWatches", hall.watches())
        .detail(c"WatchBytes", hall.bytes())
        .detail(c"FetchKeysFetchActive", state.fetches.active())
        .detail(c"FetchKeysWaiting", state.fetches.waiting() as i64)
        .detail(
            c"FetchKeysChangeFeedFetchActive",
            state.feed_fetches.active(),
        )
        .detail(
            c"FetchKeysFullFetchWaiting",
            state.feed_fetches.waiting() as i64,
        )
        .detail(c"ActiveChangeFeeds", state.feeds.count() as i64)
        .detail(c"ActiveChangeFeedQueries", state.audiences.streams() as i64)
        .detail(c"ChangeFeedMemoryBytes", state.feeds.kept_bytes());
    nothing
        .into_iter()
        .fold(event, |event, name| event.detail(name, 0_i64))
        .detail(c"StorageEngine", engine)
        .detail(c"Tag", tag.unwrap_or_default())
        .detail(c"ReadsTotalActive", turnstile.inside())
        .detail(c"ReadsTotalWaiting", turnstile.waiting())
        .detail(c"KvstoreBytesUsed", space.used)
        .detail(c"KvstoreBytesFree", space.free)
        .detail(c"KvstoreBytesAvailable", space.available)
        .detail(c"KvstoreBytesTotal", space.total)
        .detail(c"KvstoreBytesTemp", 0_i64)
}
