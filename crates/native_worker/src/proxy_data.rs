use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet, HashMap},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_commit_proxy::{
    batching::Lever,
    books::Books,
    catalog::Catalog,
    dispatch::{Resolvers, SystemKeys},
    expiry::Tidings,
    metadata::{Application, Attendant, Occasion, Outcome, Viewer},
    outbox::Outbox,
    pipeline::{Pace, PaceLimits, Pipeline, Smoothing},
    pricing::{ClearCharges, ClearCost, WritePrice},
    restoration::{DatabaseLock, Restored},
    tenants::TenantIds,
    uid::Uid as Id,
    whitelist::Whitelist,
    world::Restores,
};
use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_native_database::database::NativeDatabase;
use crustacean_native_network::{
    service::{Asked, Place},
    station::NativeNetwork,
};
use crustacean_runtime::{
    crew::Crew, fault::Fault, host::Host, notified::Notified, promise::Promise, trigger::Watched,
};
use crustacean_transport::station::Station;
use crustacean_wire::{
    domain::Flag,
    interface::{
        blob_worker::BlobWorkerInterface,
        proxy::{CommitCostEstimate, ExclusionSafetyRequest, MutationRecord, SnapshotRequest},
        ratekeeper::{CommitCost, ServerCommitCosts, TagCommitCost},
        recruitment::InitializeCommitProxyRequest,
        resolver::TransactionStateRequest,
    },
    uid::Uid,
};

use crate::{
    commit_call::{CommitCall, change_of, text_bytes},
    envoy::Envoy,
    histograms::Histogram,
    household::{Household, News},
    log_adapter::StateLog,
    log_sets::LogSystem,
    proxy_inboxes::Inboxes,
    proxy_stats::ProxyStats,
    restorations::{Restorations, Workshop},
    state_world::{StateWorld, open_store, wire_id},
    tray::Tray,
    voice::Voice,
};

const BUCKETS: usize = 20_000;
const PACE: PaceLimits = PaceLimits {
    longest_delay: 2.0,
    longest_operation: 0.1,
    growth: 0.01,
};
pub const SMOOTHING: Smoothing = Smoothing {
    shortest: 0.001,
    longest: 0.020,
    latency_fraction: 0.1,
    weight: 0.1,
};
const PAGE: u64 = 4_096;
const WRITES_PER_READ: u64 = 4;
const SAMPLE_COST: f64 = 100.0;
const CLEAR: u8 = 1;

pub struct Dispatched {
    pub calls: Vec<CommitCall>,
    pub bytes: i64,
}

pub struct Judge {
    pub place: Place,
    pub answers: Rc<Histogram>,
}

#[derive(Default)]
pub struct Arrivals {
    pub batch: RefCell<Option<Dispatched>>,
    pub snapshot: RefCell<Option<Asked<SnapshotRequest>>>,
    pub exclusion: RefCell<Option<Asked<ExclusionSafetyRequest>>>,
    pub state: RefCell<Option<Asked<TransactionStateRequest>>>,
}

#[derive(Default)]
struct Bill(BTreeMap<Uid, BTreeMap<Bytes, CommitCost>>);

impl Bill {
    fn charge(&mut self, server: Uid, tags: &[Bytes], cost: u64) {
        let known = self.0.entry(server).or_default();
        tags.iter().for_each(|tag| {
            let sum = known.entry(tag.clone()).or_insert(CommitCost {
                operations: 0,
                cost: 0,
            });
            sum.operations += 1;
            sum.cost += cost;
        });
    }

    fn told(self) -> Vec<ServerCommitCosts> {
        let servers = self.0.into_iter();
        servers
            .map(|(server, tags)| ServerCommitCosts {
                server,
                tags: tags
                    .into_iter()
                    .map(|(tag, cost)| TagCommitCost { tag, cost })
                    .collect(),
            })
            .collect()
    }
}

fn write_cost(bytes: usize) -> f64 {
    let pages = (bytes as u64).saturating_sub(1) / PAGE + 1;
    (WRITES_PER_READ * PAGE * pages) as f64
}

pub fn unpacked(tags: &Bytes) -> Vec<Bytes> {
    let mut rest = tags.clone();
    std::iter::from_fn(|| {
        let length = usize::from(*rest.first()?);
        let end = (1 + length).min(rest.len());
        let tag = rest.split_to(end);
        Some(tag.slice(1..))
    })
    .collect()
}

pub struct ProxyData {
    pub household: Rc<Household>,
    pub voice: Voice,
    pub terms: InitializeCommitProxyRequest,
    pub inboxes: Inboxes,
    pub crew: Crew,
    pub news: Rc<Watched<Option<News>>>,
    pub arrivals: Arrivals,
    pub stats: Rc<ProxyStats>,
    pub resolvers: Vec<Judge>,
    pub reigns: RefCell<Resolvers>,
    pub logs: RefCell<Rc<LogSystem>>,
    pub state_log: Rc<StateLog>,
    pub world: StateWorld,
    pub catalog: RefCell<Catalog<StateWorld>>,
    pub books: Books,
    pub pipeline: RefCell<Pipeline>,
    pub pace: RefCell<Pace>,
    pub versions_released: Notified<i64>,
    pub logs_released: Notified<i64>,
    pub batches_started: Cell<i64>,
    pub request_number: Cell<u64>,
    pub processed_request: Cell<u64>,
    pub least_known_committed: Cell<Version>,
    pub restored: Promise<()>,
    pub standing: RefCell<Restored>,
    pub interval: Cell<f64>,
    pub lever: Watched<Lever>,
    pub batches: Tray<Dispatched>,
    pub expected: Tray<Tidings>,
    pub idempotency_clears: RefCell<Vec<MutationRecord>>,
    pub reset_master_at: Cell<f64>,
    pub reset_resolvers_at: Cell<f64>,
    pub coalesced_at: Cell<f64>,
    pub database: NativeDatabase,
    pub blob_workers: RefCell<HashMap<Id, BlobWorkerInterface>>,
    bill: RefCell<Bill>,
    popped: RefCell<BTreeMap<Tag, Version>>,
    tenants: Rc<RefCell<BTreeSet<i64>>>,
    restorations: Restorations,
}

pub struct Room {
    pub household: Rc<Household>,
    pub voice: Voice,
    pub terms: InitializeCommitProxyRequest,
    pub inboxes: Inboxes,
    pub stats: Rc<ProxyStats>,
    pub news: Rc<Watched<Option<News>>>,
}

impl ProxyData {
    pub fn open(room: Room) -> Result<Rc<Self>, Fault> {
        let Room {
            household,
            voice,
            terms,
            inboxes,
            stats,
            news: watched,
        } = room;
        let news = watched.get();
        let news = news.ok_or_else(|| Fault::violated("a proxy opens after its news"))?;
        let resolvers = news.0.resolvers.iter();
        let resolvers: Vec<Judge> = resolvers
            .map(|resolver| {
                let operation = format!("ToResolver_{}", resolver.id);
                Judge {
                    place: household.network.station().place(&resolver.resolve),
                    answers: household.histograms.times("CommitProxy", &operation),
                }
            })
            .collect();
        let assigned = Some(resolvers.len())
            .filter(|count| *count > 0)
            .ok_or_else(|| Fault::violated("a proxy has resolvers"))?;
        let logs = LogSystem::open(
            &voice,
            &household.network,
            &household.histograms,
            &news.0.log_system,
        )?;
        let state_log = Rc::new(StateLog::default());
        let world = StateWorld::new(open_store(&voice, &state_log), voice.clone());
        let now = voice.now();
        let database = NativeDatabase::open(&household.network, household.cluster_file.clone())?;
        let tenants: Rc<RefCell<BTreeSet<i64>>> = Rc::default();
        let workshop = Workshop {
            voice: voice.clone(),
            network: household.network.clone(),
            own: Place {
                contact: household.host().contact(),
                token: voice.id,
            },
            database: database.clone(),
            stats: stats.clone(),
            world: world.clone(),
            tenants: tenants.clone(),
        };
        Ok(Rc::new(Self {
            reigns: RefCell::new(Resolvers::new(assigned, SystemKeys::Assigned)),
            resolvers,
            logs: RefCell::new(Rc::new(logs)),
            state_log,
            catalog: RefCell::new(Catalog::new(world.clone())),
            world,
            books: Books::new(Whitelist::read(&voice, household.programs.as_bytes())),
            pipeline: RefCell::new(Pipeline::new(
                household.tuning.longest_version_step,
                stats.committed.get(),
            )),
            pace: RefCell::new(Pace::new(PACE, BUCKETS)),
            versions_released: Notified::new(0),
            logs_released: Notified::new(0),
            batches_started: Cell::new(0),
            request_number: Cell::new(1),
            processed_request: Cell::new(0),
            least_known_committed: Cell::new(Version(0)),
            restored: Promise::default(),
            standing: RefCell::new(Restored {
                lock: DatabaseLock::Open,
                metadata_version: None,
            }),
            interval: Cell::new(SMOOTHING.shortest),
            lever: Watched::new(Lever::Resting),
            batches: Tray::default(),
            expected: Tray::default(),
            idempotency_clears: RefCell::default(),
            reset_master_at: Cell::new(now),
            reset_resolvers_at: Cell::new(now),
            coalesced_at: Cell::new(0.0),
            database,
            restorations: Restorations::within(workshop),
            blob_workers: RefCell::default(),
            bill: RefCell::default(),
            popped: RefCell::default(),
            tenants,
            crew: Crew::default(),
            news: watched,
            arrivals: Arrivals::default(),
            stats,
            household,
            voice,
            terms,
            inboxes,
        }))
    }

    pub fn network(&self) -> &NativeNetwork {
        &self.household.network
    }

    pub fn log_system(&self) -> Rc<LogSystem> {
        self.logs.borrow().clone()
    }

    pub fn adopt_log_system(&self, news: &News) -> Result<(), Fault> {
        let logs = LogSystem::open(
            &self.voice,
            self.network(),
            &self.household.histograms,
            &news.0.log_system,
        )?;
        self.popped
            .borrow()
            .iter()
            .for_each(|(tag, version)| logs.pop(*tag, *version, Locality::INVALID));
        logs.pop_state(self.books.pops.borrow().last(), Locality::REMOTE_LOG);
        self.logs.replace(Rc::new(logs));
        Ok(())
    }

    pub fn apply(
        &self,
        mutations: &[MutationRecord],
        occasion: Occasion,
        version: Version,
        envoy: Option<&mut Envoy>,
    ) -> Result<Outcome, Fault> {
        let world = self.world.applying(mutations.to_vec());
        let mut catalog = self.catalog.borrow_mut();
        let viewer = Viewer::Proxy {
            catalog: &mut catalog,
            attendant: self,
            version,
        };
        let outbox = envoy.map(|envoy| envoy as &mut dyn Outbox);
        Application::new(&world, occasion, viewer, outbox)
            .apply(mutations.iter().map(change_of))
            .map_err(Fault::genuine)
    }

    pub fn charge(
        &self,
        mutation: &MutationRecord,
        position: usize,
        tags: &[Bytes],
        estimate: &mut CommitCostEstimate,
    ) {
        let catalog = self.catalog.borrow();
        let sources = || catalog.sources(change_of(mutation));
        let charges = match mutation.kind {
            CLEAR => {
                let costs = estimate.clear_costs.iter().map(|clear| ClearCost {
                    mutation: clear.index,
                    cost: clear.cost,
                });
                let costs: Vec<ClearCost> = costs.collect();
                let clear = ClearCharges::new(position as i32, &costs, &sources());
                estimate.clear_costs.drain(..clear.used);
                clear.charges
            }
            _ => {
                let price = WritePrice {
                    transaction: estimate.write_costs as f64,
                    write: write_cost(text_bytes(mutation)),
                    sample: SAMPLE_COST,
                };
                let is_sampled = self.voice.uniform() < price.odds();
                let teams = is_sampled.then(sources).unwrap_or_default();
                let charges = teams.iter().flat_map(|team| price.charges(team));
                charges.collect()
            }
        };
        let mut bill = self.bill.borrow_mut();
        charges
            .into_iter()
            .for_each(|charge| bill.charge(wire_id(charge.server), tags, charge.cost));
    }

    pub fn take_bill(&self) -> Vec<ServerCommitCosts> {
        self.bill.take().told()
    }

    pub fn is_first(&self) -> bool {
        self.terms.first_proxy == Flag::On
    }

    pub fn advance_committed(&self, version: Version, standing: Restored) {
        if version > self.stats.committed.get() {
            self.standing.replace(standing);
            self.pipeline.borrow_mut().observe_commit(version);
            self.stats.committed.set(version);
        }
    }

    pub fn master(&self) -> Place {
        let door = self.terms.master.get_commit_version();
        self.network().station().place(&door)
    }
}

impl Drop for ProxyData {
    fn drop(&mut self) {
        self.database.close();
    }
}

impl Attendant for ProxyData {
    fn retire(&self, tag: Tag, version: Version) {
        self.log_system().pop(tag, version, Locality::INVALID);
        self.popped.borrow_mut().insert(tag, version);
    }

    fn tenant_added(&self, id: i64, _name: &[u8]) {
        let mut tenants = self.tenants.borrow_mut();
        tenants.insert(id);
        self.stats.tenants.set(tenants.len());
    }

    fn tenants_removed(&self, TenantIds { first, end }: TenantIds) {
        let mut tenants = self.tenants.borrow_mut();
        tenants.retain(|id| {
            let is_reached = first.is_some_and(|first| *id >= first);
            let is_passed = end.is_some_and(|end| *id >= end);
            !is_reached || is_passed
        });
        self.stats.tenants.set(tenants.len());
    }

    fn restores(&self) -> Option<&dyn Restores> {
        let restorations = self.is_first().then_some(&self.restorations);
        restorations.map(|restorations| restorations as &dyn Restores)
    }
}
