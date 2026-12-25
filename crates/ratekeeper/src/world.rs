use bytes::Bytes;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    backlog::QueueReport, blob::Released, cluster::Cluster, counter::BusyTag, gate::Quota,
    health::Health, limit::ClientLimits, rate::Figures, tag::Tag, throttler::Census, uid::Uid,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Locality {
    pub zone: Option<Bytes>,
    pub datacenter: Option<Bytes>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    Closed,
    Open,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Primary,
    Testing,
}

#[derive(Clone, Debug)]
pub struct StorageReport {
    pub queue: QueueReport,
    pub version: i64,
    pub durable_version: i64,
    pub processor_usage: f64,
    pub disk_usage: f64,
    pub busiest: Vec<BusyTag>,
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct LogReport {
    pub queue: QueueReport,
    pub version: i64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct WriteCost {
    pub operations: i32,
    pub cost: u64,
}

#[derive(Clone, Debug)]
pub struct TagCost {
    pub tag: Tag,
    pub cost: WriteCost,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Significance {
    Minor,
    Major,
}

#[derive(Clone, Debug)]
pub struct WriteBill {
    pub elapsed: f64,
    pub busiest: Option<TagCost>,
    pub significance: Significance,
    pub total_cost: u64,
}

pub trait StorageServer: Clone + 'static {
    fn id(&self) -> Uid;
    fn role(&self) -> Role;
    fn admission(&self) -> Admission;
    fn locality(&self) -> Locality;
    fn locality_text(&self) -> Bytes;
    fn is_reached_like(&self, other: &Self) -> bool;
    fn report(&self) -> Operation<Option<StorageReport>>;
    fn recovery(&self) -> Operation<()>;
    fn charge(&self, ratekeeper: Uid, bill: &WriteBill) -> Operation<()>;
}

pub trait LogServer: Clone + 'static {
    fn id(&self) -> Uid;
    fn report(&self) -> Operation<Option<LogReport>>;
    fn recovery(&self) -> Operation<()>;
}

pub trait BlobWorker: 'static {
    fn id(&self) -> Uid;
    fn oldest_version(&self, latest: i64) -> Operation<Option<i64>>;
}

pub struct Fleet<W> {
    pub workers: Vec<W>,
    pub version: i64,
}

#[derive(Clone, Copy, Debug)]
pub enum Access {
    Urgent,
    Privileged,
}

pub trait Survey {
    type Server;

    fn restart(&self);
    fn prepare(&self, access: Access);
    fn servers(&self) -> Operation<Vec<Self::Server>>;
    fn blob_ranges(&self) -> Operation<BlobRanges>;
    fn recover(&self, fault: Fault) -> Operation<()>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlobRanges {
    Absent,
    Present,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Service {
    Recovering,
    Accepting,
}

#[derive(Clone, Debug)]
pub struct View<L> {
    pub logs: Vec<L>,
    pub remote: Option<Bytes>,
    pub service: Service,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pace {
    Ordinary,
    SpedUp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Detail {
    Summary,
    Complete,
}

pub type Reply<T> = Box<dyn FnOnce(T)>;

pub struct TagRequests {
    pub tag: Tag,
    pub count: i32,
}

pub enum Throttling {
    Unchanged,
    Clients(Vec<ClientLimits>),
    Proxies(Vec<Quota>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchSupply {
    Ample,
    Limited,
}

pub struct RateGrant {
    pub rate: f64,
    pub batch_rate: f64,
    pub lease: f64,
    pub limit: f64,
    pub batch_supply: BatchSupply,
    pub health: Health,
    pub throttling: Throttling,
}

pub struct RateRequest {
    pub requester: Uid,
    pub released: Released,
    pub version: i64,
    pub tags: Vec<TagRequests>,
    pub detail: Detail,
    pub reply: Reply<RateGrant>,
}

pub struct HaltRequest {
    pub requester: Uid,
    pub reply: Reply<()>,
}

pub struct ServerCost {
    pub server: Uid,
    pub tag: Tag,
    pub cost: WriteCost,
}

pub struct CostReport {
    pub costs: Vec<ServerCost>,
    pub reply: Reply<()>,
}

pub trait World: Cluster + Clone {
    type Storage: StorageServer;
    type Log: LogServer;
    type Blob: BlobWorker;
    type Survey: Survey<Server = Self::Storage>;

    fn survey(&self) -> Self::Survey;
    fn blank_survey(&self) -> Self::Survey;
    fn view(&self) -> View<Self::Log>;
    fn change(&self) -> Operation<()>;
    fn rate_request(&self) -> Operation<RateRequest>;
    fn halt_request(&self) -> Operation<HaltRequest>;
    fn cost_report(&self) -> Operation<CostReport>;
    fn answer_health_checks(&self) -> Operation<()>;
    fn announce_role(&self) -> Operation<()>;
    fn blob_fleet(&self) -> Operation<Fleet<Self::Blob>>;
    fn blocked_assignments(&self) -> Option<Operation<Option<i64>>>;
    fn pace(&self) -> Pace;
    fn discard_id(&self);
    fn publish_throughput(&self, transactions: f64);
    fn publish_limit(&self, figures: &Figures, unbounded: f64);
    fn publish_figures(&self, figures: &Figures, census: &Census, batch_throughput: f64);
}
