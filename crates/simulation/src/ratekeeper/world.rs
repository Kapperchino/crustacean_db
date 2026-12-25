use std::{ffi::c_void, rc::Rc};

use bytes::Bytes;
use crustacean_ratekeeper::{
    backlog::QueueReport,
    blob::Released,
    cluster::{Cluster, Imposition},
    counter::BusyTag,
    gate::Quota,
    health::{StorageHealth, WorstHealth},
    limit::{ClientLimits, TagLimit},
    rate::Figures,
    tag::Tag,
    throttler::Census,
    uid::Uid,
    world::{
        Access, Admission, BatchSupply, BlobRanges, BlobWorker, CostReport, Detail, Fleet,
        HaltRequest, Locality, LogReport, LogServer, Pace, RateGrant, RateRequest, Role,
        ServerCost, Service, Significance, StorageReport, StorageServer, Survey, TagRequests,
        Throttling, View, World, WriteBill, WriteCost,
    },
};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use super::{
    cluster::{FlowCluster, FlowTransaction, RawDatabase},
    owned::Owned,
    tag::{RawBusyTag, RawTag},
};
use crate::{
    flow::{Outcome, RawOperation, finished, started},
    memory::Items,
};

const ABSENT: i64 = i64::MIN;

macro_rules! opaque {
    ($($name:ident),*) => {
        $(
            #[repr(C)]
            pub struct $name {
                opaque: [u8; 0],
            }
        )*
    };
}

opaque!(
    RawWorld,
    RawSurvey,
    RawStorage,
    RawLog,
    RawBlobWorker,
    RawRateRequest,
    RawHaltRequest,
    RawCostReport
);

#[repr(C)]
struct Visitor<T> {
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, T),
}

impl<T> Visitor<T> {
    fn collecting(items: &mut Vec<T>) -> Self {
        Self {
            context: (&raw mut *items).cast(),
            visit: collect::<T>,
        }
    }
}

extern "C-unwind" fn collect<T>(items: *mut c_void, item: T) {
    unsafe { &mut *items.cast::<Vec<T>>() }.push(item);
}

#[repr(C)]
struct RawProfile {
    id: Uid,
    zone: Items<u8>,
    datacenter: Items<u8>,
    has_zone: i32,
    has_datacenter: i32,
    is_testing: i32,
    is_open: i32,
}

#[repr(C)]
struct RawStorageReport {
    queue: QueueReport,
    version: i64,
    durable_version: i64,
    processor_usage: f64,
    disk_usage: f64,
}

#[repr(C)]
struct RawBill {
    ratekeeper: Uid,
    elapsed: f64,
    tag: Items<u8>,
    cost: WriteCost,
    total_cost: u64,
    is_major: i32,
}

#[repr(C)]
struct RawTagRequests {
    tag: RawTag,
    count: i32,
}

#[repr(C)]
struct RawRateDemand {
    requester: Uid,
    released: Released,
    version: i64,
    is_detailed: i32,
}

#[repr(C)]
struct RawServerCost {
    server: Uid,
    tag: RawTag,
    cost: WriteCost,
}

#[repr(C)]
struct RawStorageHealth {
    id: Uid,
    health: StorageHealth,
}

#[repr(C)]
struct RawLogQueue {
    id: Uid,
    queue: i64,
}

#[repr(C)]
struct RawClientLimit {
    tag: RawTag,
    urgency: i32,
    limit: TagLimit,
}

#[repr(C)]
struct RawQuota {
    tag: RawTag,
    rate: f64,
}

#[repr(C)]
struct RawGrant {
    rate: f64,
    batch_rate: f64,
    lease: f64,
    limit: f64,
    worst: WorstHealth,
    storage: Items<RawStorageHealth>,
    log_queues: Items<RawLogQueue>,
    client_limits: Items<RawClientLimit>,
    quotas: Items<RawQuota>,
    is_batch_limited: i32,
    throttling: i32,
}

#[repr(C)]
struct RawView {
    remote: Items<u8>,
    has_remote: i32,
    is_recovering: i32,
}

unsafe extern "C-unwind" {
    fn crustacean_rate_world_drop(world: *mut RawWorld);
    fn crustacean_rate_world_view(world: *mut RawWorld, logs: Visitor<*mut RawLog>) -> RawView;
    fn crustacean_rate_world_change(world: *mut RawWorld) -> *mut RawOperation;
    fn crustacean_rate_world_rate_request(world: *mut RawWorld) -> *mut RawOperation;
    fn crustacean_rate_world_halt_request(world: *mut RawWorld) -> *mut RawOperation;
    fn crustacean_rate_world_cost_report(world: *mut RawWorld) -> *mut RawOperation;
    fn crustacean_rate_world_answer_health_checks(world: *mut RawWorld) -> *mut RawOperation;
    fn crustacean_rate_world_announce_role(world: *mut RawWorld) -> *mut RawOperation;
    fn crustacean_rate_world_blob_fleet(world: *mut RawWorld) -> *mut RawOperation;
    fn crustacean_rate_world_blocked_assignments(world: *mut RawWorld) -> *mut RawOperation;
    fn crustacean_rate_world_is_sped_up() -> i32;
    fn crustacean_rate_world_discard_id();
    fn crustacean_rate_world_publish_throughput(world: *mut RawWorld, transactions: f64);
    fn crustacean_rate_world_publish_limit(world: *mut RawWorld, figures: &Figures, unbounded: f64);
    fn crustacean_rate_world_publish_figures(
        world: *mut RawWorld,
        figures: &Figures,
        census: &Census,
        batch_throughput: f64,
    );

    fn crustacean_rate_survey_open(world: *mut RawWorld) -> *mut RawSurvey;
    fn crustacean_rate_survey_blank() -> *mut RawSurvey;
    fn crustacean_rate_survey_close(survey: *mut RawSurvey);
    fn crustacean_rate_survey_restart(survey: *mut RawSurvey, world: *mut RawWorld);
    fn crustacean_rate_survey_prepare(survey: *mut RawSurvey, is_privileged: i32);
    fn crustacean_rate_survey_servers(survey: *mut RawSurvey) -> *mut RawOperation;
    fn crustacean_rate_survey_blob_ranges(survey: *mut RawSurvey) -> *mut RawOperation;
    fn crustacean_rate_survey_recover(survey: *mut RawSurvey, fault: Outcome) -> *mut RawOperation;
    fn crustacean_rate_servers_take(servers: *mut c_void, visitor: Visitor<*mut RawStorage>);

    fn crustacean_rate_storage_drop(storage: *mut RawStorage);
    fn crustacean_rate_storage_profile(storage: *mut RawStorage) -> RawProfile;
    fn crustacean_rate_storage_locality(storage: *mut RawStorage, text: Visitor<Items<u8>>);
    fn crustacean_rate_storage_is_reached_like(
        first: *mut RawStorage,
        second: *mut RawStorage,
    ) -> i32;
    fn crustacean_rate_storage_report(storage: *mut RawStorage) -> *mut RawOperation;
    fn crustacean_rate_storage_report_take(
        report: *mut c_void,
        busiest: Visitor<RawBusyTag>,
    ) -> RawStorageReport;
    fn crustacean_rate_storage_recovery(storage: *mut RawStorage) -> *mut RawOperation;
    fn crustacean_rate_storage_charge(
        storage: *mut RawStorage,
        bill: &RawBill,
    ) -> *mut RawOperation;

    fn crustacean_rate_log_drop(log: *mut RawLog);
    fn crustacean_rate_log_id(log: *mut RawLog) -> Uid;
    fn crustacean_rate_log_report(log: *mut RawLog) -> *mut RawOperation;
    fn crustacean_rate_log_report_take(report: *mut c_void) -> LogReport;
    fn crustacean_rate_log_recovery(log: *mut RawLog) -> *mut RawOperation;

    fn crustacean_rate_fleet_take(fleet: *mut c_void, workers: Visitor<*mut RawBlobWorker>) -> i64;
    fn crustacean_rate_blob_worker_drop(worker: *mut RawBlobWorker);
    fn crustacean_rate_blob_worker_id(worker: *mut RawBlobWorker) -> Uid;
    fn crustacean_rate_blob_worker_oldest_version(
        worker: *mut RawBlobWorker,
        latest: i64,
    ) -> *mut RawOperation;

    fn crustacean_rate_request_drop(request: *mut RawRateRequest);
    fn crustacean_rate_request_read(
        request: *mut RawRateRequest,
        tags: Visitor<RawTagRequests>,
    ) -> RawRateDemand;
    fn crustacean_rate_request_answer(request: *mut RawRateRequest, grant: &RawGrant);
    fn crustacean_rate_halt_request_drop(request: *mut RawHaltRequest);
    fn crustacean_rate_halt_request_requester(request: *mut RawHaltRequest) -> Uid;
    fn crustacean_rate_halt_request_answer(request: *mut RawHaltRequest);
    fn crustacean_rate_cost_report_drop(report: *mut RawCostReport);
    fn crustacean_rate_cost_report_read(report: *mut RawCostReport, costs: Visitor<RawServerCost>);
    fn crustacean_rate_cost_report_answer(report: *mut RawCostReport);
}

extern "C-unwind" fn copy_text(copy: *mut c_void, text: Items<u8>) {
    unsafe { *copy.cast::<Bytes>() = text.to_bytes() };
}

fn present(is_present: i32, text: &Items<u8>) -> Option<Bytes> {
    (is_present != 0).then(|| unsafe { text.to_bytes() })
}

#[derive(Clone)]
pub struct FlowStorage(Rc<Owned<RawStorage>>);

impl FlowStorage {
    fn new(raw: *mut RawStorage) -> Self {
        Self(Rc::new(Owned::new(raw, crustacean_rate_storage_drop)))
    }

    fn profile(&self) -> RawProfile {
        unsafe { crustacean_rate_storage_profile(self.0.raw()) }
    }
}

impl StorageServer for FlowStorage {
    fn id(&self) -> Uid {
        self.profile().id
    }

    fn role(&self) -> Role {
        match self.profile().is_testing {
            0 => Role::Primary,
            _ => Role::Testing,
        }
    }

    fn admission(&self) -> Admission {
        match self.profile().is_open {
            0 => Admission::Closed,
            _ => Admission::Open,
        }
    }

    fn locality(&self) -> Locality {
        let profile = self.profile();
        Locality {
            zone: present(profile.has_zone, &profile.zone),
            datacenter: present(profile.has_datacenter, &profile.datacenter),
        }
    }

    fn locality_text(&self) -> Bytes {
        let mut text = Bytes::new();
        let visitor = Visitor {
            context: (&raw mut text).cast(),
            visit: copy_text,
        };
        unsafe { crustacean_rate_storage_locality(self.0.raw(), visitor) };
        text
    }

    fn is_reached_like(&self, other: &Self) -> bool {
        (unsafe { crustacean_rate_storage_is_reached_like(self.0.raw(), other.0.raw()) }) != 0
    }

    fn report(&self) -> Operation<Option<StorageReport>> {
        started(unsafe { crustacean_rate_storage_report(self.0.raw()) })
            .map_ok(|report| (report != 0).then(|| storage_report(report as *mut c_void)))
            .boxed_local()
    }

    fn recovery(&self) -> Operation<()> {
        finished(unsafe { crustacean_rate_storage_recovery(self.0.raw()) })
    }

    fn charge(&self, ratekeeper: Uid, bill: &WriteBill) -> Operation<()> {
        let raw = RawBill {
            ratekeeper,
            elapsed: bill.elapsed,
            tag: Items::from(
                bill.busiest
                    .as_ref()
                    .map_or(&[][..], |cost| cost.tag.as_bytes()),
            ),
            cost: bill
                .busiest
                .as_ref()
                .map_or(WriteCost::default(), |busiest| busiest.cost),
            total_cost: bill.total_cost,
            is_major: match bill.significance {
                Significance::Minor => 0,
                Significance::Major => 1,
            },
        };
        finished(unsafe { crustacean_rate_storage_charge(self.0.raw(), &raw) })
    }
}

fn storage_report(report: *mut c_void) -> StorageReport {
    let mut busiest: Vec<BusyTag> = Vec::new();
    let visitor = Visitor {
        context: (&raw mut busiest).cast(),
        visit: collect_busy_tag,
    };
    let raw = unsafe { crustacean_rate_storage_report_take(report, visitor) };
    StorageReport {
        queue: raw.queue,
        version: raw.version,
        durable_version: raw.durable_version,
        processor_usage: raw.processor_usage,
        disk_usage: raw.disk_usage,
        busiest,
    }
}

extern "C-unwind" fn collect_busy_tag(tags: *mut c_void, tag: RawBusyTag) {
    unsafe { &mut *tags.cast::<Vec<BusyTag>>() }.push(unsafe { tag.to_busy_tag() });
}

#[derive(Clone)]
pub struct FlowLog(Rc<Owned<RawLog>>);

impl LogServer for FlowLog {
    fn id(&self) -> Uid {
        unsafe { crustacean_rate_log_id(self.0.raw()) }
    }

    fn report(&self) -> Operation<Option<LogReport>> {
        started(unsafe { crustacean_rate_log_report(self.0.raw()) })
            .map_ok(|report| {
                (report != 0)
                    .then(|| unsafe { crustacean_rate_log_report_take(report as *mut c_void) })
            })
            .boxed_local()
    }

    fn recovery(&self) -> Operation<()> {
        finished(unsafe { crustacean_rate_log_recovery(self.0.raw()) })
    }
}

pub struct FlowBlobWorker(Owned<RawBlobWorker>);

impl BlobWorker for FlowBlobWorker {
    fn id(&self) -> Uid {
        unsafe { crustacean_rate_blob_worker_id(self.0.raw()) }
    }

    fn oldest_version(&self, latest: i64) -> Operation<Option<i64>> {
        perhaps(unsafe { crustacean_rate_blob_worker_oldest_version(self.0.raw(), latest) })
    }
}

fn perhaps(operation: *mut RawOperation) -> Operation<Option<i64>> {
    started(operation)
        .map_ok(|number| match number as i64 {
            ABSENT => None,
            number => Some(number),
        })
        .boxed_local()
}

pub struct FlowSurvey {
    survey: Owned<RawSurvey>,
    world: FlowWorld,
}

impl FlowSurvey {
    fn new(raw: *mut RawSurvey, world: &FlowWorld) -> Self {
        Self {
            survey: Owned::new(raw, crustacean_rate_survey_close),
            world: world.clone(),
        }
    }
}

impl Survey for FlowSurvey {
    type Server = FlowStorage;

    fn restart(&self) {
        unsafe { crustacean_rate_survey_restart(self.survey.raw(), self.world.raw()) };
    }

    fn prepare(&self, access: Access) {
        let is_privileged = match access {
            Access::Urgent => 0,
            Access::Privileged => 1,
        };
        unsafe { crustacean_rate_survey_prepare(self.survey.raw(), is_privileged) };
    }

    fn servers(&self) -> Operation<Vec<FlowStorage>> {
        started(unsafe { crustacean_rate_survey_servers(self.survey.raw()) })
            .map_ok(|servers| {
                let mut taken = Vec::new();
                let visitor = Visitor::collecting(&mut taken);
                unsafe { crustacean_rate_servers_take(servers as *mut c_void, visitor) };
                taken.into_iter().map(FlowStorage::new).collect()
            })
            .boxed_local()
    }

    fn blob_ranges(&self) -> Operation<BlobRanges> {
        started(unsafe { crustacean_rate_survey_blob_ranges(self.survey.raw()) })
            .map_ok(|ranges| match ranges {
                0 => BlobRanges::Absent,
                _ => BlobRanges::Present,
            })
            .boxed_local()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_rate_survey_recover(self.survey.raw(), Outcome::from(fault)) })
    }
}

#[derive(Clone)]
pub struct FlowWorld {
    world: Rc<Owned<RawWorld>>,
    cluster: FlowCluster,
}

impl FlowWorld {
    pub fn owning(world: *mut RawWorld, database: *mut RawDatabase) -> Self {
        Self {
            world: Rc::new(Owned::new(world, crustacean_rate_world_drop)),
            cluster: FlowCluster::owning(database),
        }
    }

    fn raw(&self) -> *mut RawWorld {
        self.world.raw()
    }
}

impl Cluster for FlowWorld {
    type Transaction = FlowTransaction;

    fn transaction(&self) -> FlowTransaction {
        self.cluster.transaction()
    }

    fn tag(&self, text: Bytes) -> Tag {
        self.cluster.tag(text)
    }

    fn impose(&self, imposition: Imposition<'_>) -> Result<Operation<()>, Fault> {
        self.cluster.impose(imposition)
    }

    fn expire_throttles(&self) {
        self.cluster.expire_throttles();
    }
}

impl World for FlowWorld {
    type Storage = FlowStorage;
    type Log = FlowLog;
    type Blob = FlowBlobWorker;
    type Survey = FlowSurvey;

    fn survey(&self) -> FlowSurvey {
        FlowSurvey::new(unsafe { crustacean_rate_survey_open(self.raw()) }, self)
    }

    fn blank_survey(&self) -> FlowSurvey {
        FlowSurvey::new(unsafe { crustacean_rate_survey_blank() }, self)
    }

    fn view(&self) -> View<FlowLog> {
        let mut logs = Vec::new();
        let visitor = Visitor::collecting(&mut logs);
        let view = unsafe { crustacean_rate_world_view(self.raw(), visitor) };
        View {
            logs: logs
                .into_iter()
                .map(|log| FlowLog(Rc::new(Owned::new(log, crustacean_rate_log_drop))))
                .collect(),
            remote: present(view.has_remote, &view.remote),
            service: match view.is_recovering {
                0 => Service::Accepting,
                _ => Service::Recovering,
            },
        }
    }

    fn change(&self) -> Operation<()> {
        finished(unsafe { crustacean_rate_world_change(self.raw()) })
    }

    fn rate_request(&self) -> Operation<RateRequest> {
        started(unsafe { crustacean_rate_world_rate_request(self.raw()) })
            .map_ok(|request| rate_request(request as *mut RawRateRequest))
            .boxed_local()
    }

    fn halt_request(&self) -> Operation<HaltRequest> {
        started(unsafe { crustacean_rate_world_halt_request(self.raw()) })
            .map_ok(|request| halt_request(request as *mut RawHaltRequest))
            .boxed_local()
    }

    fn cost_report(&self) -> Operation<CostReport> {
        started(unsafe { crustacean_rate_world_cost_report(self.raw()) })
            .map_ok(|report| cost_report(report as *mut RawCostReport))
            .boxed_local()
    }

    fn answer_health_checks(&self) -> Operation<()> {
        finished(unsafe { crustacean_rate_world_answer_health_checks(self.raw()) })
    }

    fn announce_role(&self) -> Operation<()> {
        finished(unsafe { crustacean_rate_world_announce_role(self.raw()) })
    }

    fn blob_fleet(&self) -> Operation<Fleet<FlowBlobWorker>> {
        started(unsafe { crustacean_rate_world_blob_fleet(self.raw()) })
            .map_ok(|fleet| {
                let mut workers = Vec::new();
                let visitor = Visitor::collecting(&mut workers);
                let version = unsafe { crustacean_rate_fleet_take(fleet as *mut c_void, visitor) };
                Fleet {
                    workers: workers
                        .into_iter()
                        .map(|worker| {
                            FlowBlobWorker(Owned::new(worker, crustacean_rate_blob_worker_drop))
                        })
                        .collect(),
                    version,
                }
            })
            .boxed_local()
    }

    fn blocked_assignments(&self) -> Option<Operation<Option<i64>>> {
        let operation = unsafe { crustacean_rate_world_blocked_assignments(self.raw()) };
        (!operation.is_null()).then(|| perhaps(operation))
    }

    fn pace(&self) -> Pace {
        match unsafe { crustacean_rate_world_is_sped_up() } {
            0 => Pace::Ordinary,
            _ => Pace::SpedUp,
        }
    }

    fn discard_id(&self) {
        unsafe { crustacean_rate_world_discard_id() };
    }

    fn publish_throughput(&self, transactions: f64) {
        unsafe { crustacean_rate_world_publish_throughput(self.raw(), transactions) };
    }

    fn publish_limit(&self, figures: &Figures, unbounded: f64) {
        unsafe { crustacean_rate_world_publish_limit(self.raw(), figures, unbounded) };
    }

    fn publish_figures(&self, figures: &Figures, census: &Census, batch_throughput: f64) {
        unsafe {
            crustacean_rate_world_publish_figures(self.raw(), figures, census, batch_throughput)
        };
    }
}

extern "C-unwind" fn collect_requests(tags: *mut c_void, requests: RawTagRequests) {
    unsafe { &mut *tags.cast::<Vec<TagRequests>>() }.push(TagRequests {
        tag: unsafe { requests.tag.name() }.to_tag(),
        count: requests.count,
    });
}

fn rate_request(raw: *mut RawRateRequest) -> RateRequest {
    let request = Owned::new(raw, crustacean_rate_request_drop);
    let mut tags: Vec<TagRequests> = Vec::new();
    let visitor = Visitor {
        context: (&raw mut tags).cast(),
        visit: collect_requests,
    };
    let demand = unsafe { crustacean_rate_request_read(request.raw(), visitor) };
    RateRequest {
        requester: demand.requester,
        released: demand.released,
        version: demand.version,
        tags,
        detail: match demand.is_detailed {
            0 => Detail::Summary,
            _ => Detail::Complete,
        },
        reply: Box::new(move |grant| answer(&request, &grant)),
    }
}

fn answer(request: &Owned<RawRateRequest>, grant: &RateGrant) {
    let storage: Vec<RawStorageHealth> = grant
        .health
        .storage
        .iter()
        .map(|(id, health)| RawStorageHealth {
            id: *id,
            health: *health,
        })
        .collect();
    let log_queues: Vec<RawLogQueue> = grant
        .health
        .log_queues
        .iter()
        .map(|(id, queue)| RawLogQueue {
            id: *id,
            queue: *queue,
        })
        .collect();
    let (throttling, client_limits, quotas) = match &grant.throttling {
        Throttling::Unchanged => (0, Vec::new(), Vec::new()),
        Throttling::Clients(limits) => (1, raw_client_limits(limits), Vec::new()),
        Throttling::Proxies(quotas) => (2, Vec::new(), raw_quotas(quotas)),
    };
    let raw = RawGrant {
        rate: grant.rate,
        batch_rate: grant.batch_rate,
        lease: grant.lease,
        limit: grant.limit,
        worst: grant.health.worst,
        storage: Items::from(storage.as_slice()),
        log_queues: Items::from(log_queues.as_slice()),
        client_limits: Items::from(client_limits.as_slice()),
        quotas: Items::from(quotas.as_slice()),
        is_batch_limited: match grant.batch_supply {
            BatchSupply::Ample => 0,
            BatchSupply::Limited => 1,
        },
        throttling,
    };
    unsafe { crustacean_rate_request_answer(request.raw(), &raw) };
}

fn raw_client_limits(limits: &[ClientLimits]) -> Vec<RawClientLimit> {
    limits
        .iter()
        .flat_map(|client| {
            client.limits.iter().map(|(urgency, limit)| RawClientLimit {
                tag: RawTag::from(&client.tag),
                urgency: *urgency as i32,
                limit: *limit,
            })
        })
        .collect()
}

fn raw_quotas(quotas: &[Quota]) -> Vec<RawQuota> {
    quotas
        .iter()
        .map(|quota| RawQuota {
            tag: RawTag::from(&quota.tag),
            rate: quota.rate,
        })
        .collect()
}

fn halt_request(raw: *mut RawHaltRequest) -> HaltRequest {
    let request = Owned::new(raw, crustacean_rate_halt_request_drop);
    HaltRequest {
        requester: unsafe { crustacean_rate_halt_request_requester(request.raw()) },
        reply: Box::new(move |()| unsafe { crustacean_rate_halt_request_answer(request.raw()) }),
    }
}

extern "C-unwind" fn collect_cost(costs: *mut c_void, cost: RawServerCost) {
    unsafe { &mut *costs.cast::<Vec<ServerCost>>() }.push(ServerCost {
        server: cost.server,
        tag: unsafe { cost.tag.name() }.to_tag(),
        cost: cost.cost,
    });
}

fn cost_report(raw: *mut RawCostReport) -> CostReport {
    let report = Owned::new(raw, crustacean_rate_cost_report_drop);
    let mut costs: Vec<ServerCost> = Vec::new();
    let visitor = Visitor {
        context: (&raw mut costs).cast(),
        visit: collect_cost,
    };
    unsafe { crustacean_rate_cost_report_read(report.raw(), visitor) };
    CostReport {
        costs,
        reply: Box::new(move |()| unsafe { crustacean_rate_cost_report_answer(report.raw()) }),
    }
}
