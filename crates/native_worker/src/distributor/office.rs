use std::{cell::RefCell, net::IpAddr, rc::Rc};

use crustacean_backup::database::{Privilege, Transaction, transact};
use crustacean_core::{address::Ip, error::ErrorCode, key::KeyRange};
use crustacean_management::exclusion::Exclusion;
use crustacean_native_database::database::NativeDatabase;
use crustacean_native_network::service::{Asked, Inbox};
use crustacean_runtime::{
    crew::Crew,
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Host as _, Operation},
    priority::Priority,
};
use crustacean_shard_movement::{
    distributor::reign::reign,
    office::{
        Call, DistributorOffice, EXPECTED_ENDS, ExclusionDesk, Extent, MetricsDesk, Progress,
        Safety, answer_metrics, check_exclusion, hold_office,
    },
    surveys::ShardSummary,
};
use crustacean_shard_teams::{builder::Side, roster::ServerId, upkeep::Upkeep};
use crustacean_wire::{
    address::Host,
    domain::Flag,
    interface::{
        audit::TriggerAuditRequest,
        common::Void,
        distributor::{
            DataDistributorInterface, DistributorExclusionSafetyReply,
            DistributorExclusionSafetyRequest, DistributorMetricsReply, DistributorMetricsRequest,
            DistributorSnapshotRequest, DistributorSplitRangeRequest, HaltDataDistributorRequest,
            StorageWigglerStateReply, StorageWigglerStateRequest, TenantsOverQuotaReply,
            TenantsOverQuotaRequest, WigglerState,
        },
        proxy::ShardMetrics,
        recruitment::InitializeDataDistributorRequest,
    },
    reply::{ReplyPromise, Request},
    uid::Uid,
};
use crustacean_worker::role::Role;
use futures::{
    FutureExt,
    future::{Either, select},
};

use super::{
    auditing::handle,
    mover::Depot,
    realm::NativeRealm,
    resident::server_id,
    settings::Settings,
    snapshots::{NativeStudio, Snapshots, take},
    store::Store,
};
use crate::{
    doors::Doors,
    employment::{Post, await_failure, refresh},
    household::Household,
    voice::Voice,
};

const SERVERS: &[u8] = b"\xff/serverList/";
const MOST_SERVERS: usize = 1_000_000;
const RETRY: f64 = 0.1;

struct Slot<Q: Request> {
    inbox: Rc<Inbox<Q>>,
    held: Rc<RefCell<Option<Asked<Q>>>>,
}

impl<Q: Request + 'static> Slot<Q> {
    fn open(doors: &Doors) -> Self {
        let inbox = Inbox::open(&doors.0.network, Priority::DATA_DISTRIBUTION);
        Self {
            inbox: Rc::new(inbox),
            held: Rc::default(),
        }
    }

    fn listen(&self) -> Operation<()> {
        let (inbox, held) = (self.inbox.clone(), self.held.clone());
        async move {
            let asked = inbox.next().await?;
            held.replace(Some(asked));
            Ok(())
        }
        .boxed_local()
    }

    fn take(&self) -> Result<Asked<Q>, Fault> {
        let held = self.held.take();
        held.ok_or_else(|| Fault::violated("a call has arrived before it is answered"))
    }
}

struct Desks {
    failure: RefCell<Option<Inbox<ReplyPromise<Void>>>>,
    halt: Slot<HaltDataDistributorRequest>,
    metrics: Slot<DistributorMetricsRequest>,
    snapshot: Slot<DistributorSnapshotRequest>,
    exclusion: Slot<DistributorExclusionSafetyRequest>,
    wiggler: Slot<StorageWigglerStateRequest>,
    audit: Slot<TriggerAuditRequest>,
    tenants: Slot<TenantsOverQuotaRequest>,
    _splits: Slot<DistributorSplitRangeRequest>,
}

struct Bureau {
    voice: Voice,
    database: NativeDatabase,
    realm: NativeRealm,
    snapshots: Snapshots,
    desks: Desks,
    crew: Rc<Crew>,
    distribution: RefCell<Option<Eventual<()>>>,
}

impl Drop for Bureau {
    fn drop(&mut self) {
        self.distribution.take();
        self.crew.dismiss();
        self.realm.audits().dismiss();
        self.snapshots.clone().close();
        self.database.close();
    }
}

impl DistributorOffice for Bureau {
    fn open(&self) -> Result<(), Fault> {
        self.voice.report(Event::info(c"DataDistributorRunning"));
        let failure = self.desks.failure.take().ok_or(Fault::INTERNAL)?;
        self.crew.add(await_failure(failure));
        let host = self.voice.host.clone();
        let refreshes = refresh(host, Role::DataDistributor, self.voice.id);
        self.crew.add(refreshes);
        let (voice, reigning) = (self.voice.clone(), reign(self.realm.clone()));
        let distribution = Eventual::launch(async move {
            reigning.await.inspect_err(|fault| {
                if !EXPECTED_ENDS.contains(&fault.code) {
                    voice.report(Event::error(c"DataDistribution").because(*fault));
                }
            })
        });
        self.distribution.replace(Some(distribution));
        Ok(())
    }

    fn listen(&self, call: Call) -> Operation<()> {
        let desks = &self.desks;
        match call {
            Call::Failure => {
                let distribution = self.distribution.borrow().clone();
                let failure = self.crew.failure();
                async move {
                    let distribution = distribution.ok_or(Fault::INTERNAL)?.into_future();
                    match select(distribution, failure).await {
                        Either::Left((ended, _)) | Either::Right((ended, _)) => ended,
                    }
                }
                .boxed_local()
            }
            Call::Halt => desks.halt.listen(),
            Call::Metrics => desks.metrics.listen(),
            Call::Snapshot => desks.snapshot.listen(),
            Call::Exclusion => desks.exclusion.listen(),
            Call::WigglerState => desks.wiggler.listen(),
            Call::Audit => desks.audit.listen(),
            Call::TenantsOverQuota => desks.tenants.listen(),
        }
    }

    fn halt(&self) {
        let halted = self.desks.halt.take().ok();
        halted.into_iter().for_each(|Asked { request, caller }| {
            caller.answer(Ok(Void {}));
            let halted = Event::info(c"DataDistributorHalted");
            let requester = request.requester.abbreviated();
            self.voice.report(halted.detail(c"ReqID", requester));
        });
    }

    fn answer(&self, call: Call) -> Result<(), Fault> {
        match call {
            Call::Failure | Call::Halt => {}
            Call::Metrics => self.crew.add(answer_metrics(Scale::new(
                self.voice.clone(),
                self.realm.clone(),
                self.desks.metrics.take()?,
            ))),
            Call::Exclusion => self.crew.add(check_exclusion(Weighing::new(
                self.realm.clone(),
                self.voice.clone(),
                self.database.clone(),
                self.desks.exclusion.take()?,
            ))),
            Call::WigglerState => {
                let caller = self.desks.wiggler.take()?.caller;
                caller.answer(Ok(StorageWigglerStateReply {
                    primary: self.wiggler_state(Side::Primary),
                    remote: self.wiggler_state(Side::Remote),
                }));
            }
            Call::TenantsOverQuota => {
                let caller = self.desks.tenants.take()?.caller;
                let tenants = self.realm.tenancy().over_quota();
                caller.answer(Ok(TenantsOverQuotaReply { tenants }));
            }
            Call::Snapshot => {
                let asked = self.desks.snapshot.take()?;
                self.crew.add(take(&self.snapshots, asked));
            }
            Call::Audit => {
                let asked = self.desks.audit.take()?;
                self.crew.add(handle(self.realm.audits(), asked));
            }
        }
        Ok(())
    }

    fn report_death(&self, fault: &Fault) {
        self.voice
            .report(Event::info(c"DataDistributorDied").because(*fault));
    }

    fn report_error(&self, fault: &Fault) {
        self.voice
            .report(Event::info(c"DataDistributorError").because(*fault));
    }
}

impl Bureau {
    fn wiggler_state(&self, side: Side) -> WigglerState {
        let collection = self.realm.collection(side);
        collection.map_or(WigglerState::Invalid, |collection| {
            collection.line.state.get()
        })
    }
}

struct Scale {
    voice: Voice,
    realm: NativeRealm,
    asked: RefCell<Option<Asked<DistributorMetricsRequest>>>,
    found: Rc<RefCell<Vec<ShardSummary>>>,
}

impl Scale {
    fn new(voice: Voice, realm: NativeRealm, asked: Asked<DistributorMetricsRequest>) -> Self {
        Self {
            voice,
            realm,
            asked: RefCell::new(Some(asked)),
            found: Rc::default(),
        }
    }

    fn reply(&self, reply: Result<DistributorMetricsReply, ErrorCode>) {
        let asked = self.asked.take();
        asked
            .into_iter()
            .for_each(|asked| asked.caller.answer(reply.clone()));
    }
}

impl MetricsDesk for Scale {
    fn ask(&self) -> Operation<()> {
        let (voice, realm, found) = (self.voice.clone(), self.realm.clone(), self.found.clone());
        let asked = self.asked.borrow();
        let wanted = asked
            .as_ref()
            .map(|asked| (asked.request.range.clone(), asked.request.limit));
        async move {
            let (range, limit) = wanted.ok_or(Fault::INTERNAL)?;
            let mut observatory = realm.observatory();
            while observatory.is_none() {
                voice.pause(RETRY, Priority::DATA_DISTRIBUTION).await?;
                observatory = realm.observatory();
            }
            let observatory = observatory.ok_or(Fault::INTERNAL)?;
            let listed = observatory.list(range, limit.max(1) as usize).await?;
            found.replace(listed);
            Ok(())
        }
        .boxed_local()
    }

    fn extent(&self) -> Extent {
        let asked = self.asked.borrow();
        let middle = asked.as_ref().map(|asked| asked.request.only_middle);
        match middle {
            Some(Flag::On) => Extent::MiddleOnly,
            Some(Flag::Off) | None => Extent::Everything,
        }
    }

    fn sizes(&self) -> Vec<i64> {
        let found = self.found.borrow();
        found.iter().map(|shard| shard.metrics.bytes).collect()
    }

    fn answer(&self) {
        let found = self.found.take().into_iter();
        let shards = found.map(|shard| ShardMetrics {
            bytes: shard.metrics.bytes,
            begin: shard.keys.begin().clone(),
            bytes_per_ksecond: shard.metrics.bytes_written,
        });
        self.reply(Ok(DistributorMetricsReply {
            shards: shards.collect(),
            middle_shard_size: None,
        }));
    }

    fn answer_middle(&self, size: i64) {
        self.reply(Ok(DistributorMetricsReply {
            shards: Vec::new(),
            middle_shard_size: Some(size),
        }));
    }

    fn refuse(&self, fault: &Fault) {
        self.reply(Err(fault.code));
    }
}

fn machine(Host { ip }: &Host) -> Ip {
    match ip {
        IpAddr::V4(address) => Ip::Four(address.to_bits()),
        IpAddr::V6(address) => Ip::Six(address.octets()),
    }
}

struct Weighing {
    realm: NativeRealm,
    voice: Voice,
    database: NativeDatabase,
    asked: RefCell<Option<Asked<DistributorExclusionSafetyRequest>>>,
    servers: Rc<RefCell<Vec<Store>>>,
}

impl Weighing {
    fn new(
        realm: NativeRealm,
        voice: Voice,
        database: NativeDatabase,
        asked: Asked<DistributorExclusionSafetyRequest>,
    ) -> Self {
        Self {
            realm,
            voice,
            database,
            asked: RefCell::new(Some(asked)),
            servers: Rc::default(),
        }
    }

    fn excluded(&self) -> Vec<ServerId> {
        let asked = self.asked.borrow();
        let exclusions = asked.iter().flat_map(|asked| &asked.request.exclusions);
        let exclusions: Vec<Exclusion> = exclusions
            .map(|exclusion| Exclusion {
                ip: machine(&exclusion.ip),
                port: exclusion.port as u16,
            })
            .collect();
        let servers = self.servers.borrow();
        let excluded = servers.iter().filter(|store| {
            let contact = store.place(&store.interface.get_value).contact;
            let addresses = [Some(contact.primary), contact.secondary];
            let mut addresses = addresses.iter().flatten();
            addresses.any(|address| exclusions.iter().any(|one| one.excludes(address)))
        });
        excluded
            .map(|store| server_id(store.interface.id))
            .collect()
    }
}

impl ExclusionDesk for Weighing {
    fn report(&self, progress: Progress) {
        self.voice.report(Event::info(match progress {
            Progress::Begun => c"DDExclusionSafetyCheckBegin",
            Progress::WithoutTeams => c"DDExclusionSafetyCheckTeamCollectionInvalid",
            Progress::TooFewTeams => c"DDExclusionSafetyCheckNotEnoughTeams",
            Progress::Finished => c"DDExclusionSafetyCheckFinish",
        }));
    }

    fn find_servers(&self) -> Operation<()> {
        let (database, servers) = (self.database.clone(), self.servers.clone());
        async move {
            let listed = KeyRange::starting_with(SERVERS.into());
            let rows = transact(&database, async |transaction| {
                transaction.claim(Privilege::ReadSystemKeys)?;
                transaction.claim(Privilege::ReadLockAware)?;
                transaction.claim(Privilege::FirstInLine)?;
                transaction.scan(&listed, MOST_SERVERS).await?.complete()
            });
            let rows = rows.await?.into_iter();
            let stores = rows.map(|row| Store::listed(database.network(), &row.value));
            servers.replace(stores.collect::<Result<_, _>>()?);
            Ok(())
        }
        .boxed_local()
    }

    fn teams(&self) -> Option<usize> {
        let primary = self.realm.collection(Side::Primary)?;
        let teams = primary.squads.borrow().len();
        Some(teams)
    }

    fn weigh(&self) -> Result<Safety, Fault> {
        let primary = self.realm.collection(Side::Primary);
        let primary = primary.ok_or_else(|| Fault::violated("there are teams to weigh"))?;
        let mut excluded = self.excluded();
        excluded.sort();
        let roster = primary.roster.borrow();
        let least_replicas = primary.settings.goals.least_replicas;
        let exposed = Upkeep(&roster).first_exposed(&excluded, least_replicas);
        Ok(match exposed {
            None => Safety::Safe,
            Some(_) => Safety::Unsafe,
        })
    }

    fn answer(&self, safety: Safety) {
        let asked = self.asked.take();
        let safe = Flag::from(safety == Safety::Safe);
        asked.into_iter().for_each(|asked| {
            asked
                .caller
                .answer(Ok(DistributorExclusionSafetyReply { safe }));
        });
    }
}

struct Seat(Rc<Household>);

impl Drop for Seat {
    fn drop(&mut self) {
        self.0.distributor.set(None);
    }
}

fn open(doors: &Doors, id: Uid) -> (DataDistributorInterface, Desks) {
    let failure = Inbox::open(&doors.0.network, Priority::DEFAULT_ENDPOINT);
    let desks = Desks {
        halt: Slot::open(doors),
        metrics: Slot::open(doors),
        snapshot: Slot::open(doors),
        exclusion: Slot::open(doors),
        wiggler: Slot::open(doors),
        audit: Slot::open(doors),
        tenants: Slot::open(doors),
        _splits: Slot::open(doors),
        failure: RefCell::default(),
    };
    let interface = DataDistributorInterface {
        wait_failure: doors.at(failure.token()),
        halt: doors.at(desks.halt.inbox.token()),
        locality: doors.0.locality.clone(),
        id,
        snapshot: doors.at(desks.snapshot.inbox.token()),
        check_exclusion_safety: doors.at(desks.exclusion.inbox.token()),
        get_metrics: doors.at(desks.metrics.inbox.token()),
        split_range: doors.at(desks._splits.inbox.token()),
        get_wiggler_state: doors.at(desks.wiggler.inbox.token()),
        trigger_audit: doors.at(desks.audit.inbox.token()),
        get_tenants_over_quota: doors.at(desks.tenants.inbox.token()),
    };
    desks.failure.replace(Some(failure));
    (interface, desks)
}

async fn distribute(household: Rc<Household>, id: Uid, desks: Desks) -> Result<(), Fault> {
    let _seat = Seat(household.clone());
    let database =
        NativeDatabase::open_for_server(&household.network, household.cluster_file.clone())?;
    let voice = Voice {
        host: household.host().clone(),
        id,
    };
    let settings = Settings::try_from(&*household.knobs)?;
    let depot = Depot::new(voice.clone(), &household.network, &database, settings);
    let crew: Rc<Crew> = Rc::default();
    let bureau = Bureau {
        realm: NativeRealm::new(&household, &depot, &crew),
        snapshots: Snapshots::new(NativeStudio::new(&household, &depot)),
        voice,
        database,
        desks,
        crew,
        distribution: RefCell::default(),
    };
    hold_office(bureau).await
}

pub fn recruit(doors: &Doors, asked: Asked<InitializeDataDistributorRequest>) {
    let Asked { request, caller } = asked;
    let household = doors.0.clone();
    let seated = household.distributor.get();
    let interface = seated.unwrap_or_else(|| {
        let (interface, desks) = open(doors, request.id);
        let post = Post {
            role: Role::DataDistributor,
            id: request.id,
        };
        post.begin(&household);
        post.show(
            household.host(),
            "recruited.waitFailure",
            &interface.wait_failure,
        );
        household.distributor.set(Some(interface.clone()));
        let work = distribute(household.clone(), request.id, desks);
        post.employ(&household, work.boxed_local());
        interface
    });
    household.host().report(
        Event::info(c"DataDistributorReceived")
            .about([request.id.first, request.id.second])
            .detail(c"DataDistributorId", interface.id.abbreviated()),
    );
    caller.answer(Ok(interface));
}
