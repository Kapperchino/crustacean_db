use std::fmt::{Display, Formatter, Result as Formatted};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, selector::KeySelector, version::Version};
use crustacean_runtime::{event::Value, fault::Fault, host::Operation, question::Question};

use crate::{
    measure::{Sample, SizeBounds, SplitRules},
    page::{Page, Row},
    record::ScanRecord,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ServerId(pub [u64; 2]);

impl Display for ServerId {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> Formatted {
        let Self([first, second]) = self;
        write!(formatter, "{first:016x}{second:016x}")
    }
}

impl From<ServerId> for Value {
    fn from(ServerId([first, _]): ServerId) -> Self {
        Self::from(format!("{first:016x}"))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Duty {
    Storing,
    Testing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Process {
    Running,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Standing {
    pub process: Process,
    pub data_center: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Contact {
    pub address: Bytes,
    pub token: ServerId,
}

pub trait Server: Clone + 'static {
    fn id(&self) -> ServerId;
    fn duty(&self) -> Duty;
    fn standing(&self) -> Standing;
    fn contact(&self) -> Contact;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum TwinMode {
    Disabled,
    Normal,
    Delayed,
    DroppingMutations,
}

#[derive(Clone, Debug)]
pub struct Holding<S> {
    pub range: KeyRange,
    pub servers: Vec<S>,
}

pub struct ProxyReply<S> {
    pub proxy: ServerId,
    pub holdings: Result<Vec<Holding<S>>, Fault>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageSize {
    pub rows: i32,
    pub bytes: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Query {
    pub begin: KeySelector,
    pub end: Bytes,
    pub size: PageSize,
    pub version: Version,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct Load {
    pub bytes: i64,
    pub bytes_written: i64,
    pub operations: i64,
    pub bytes_read: i64,
    pub reads: i64,
}

impl Load {
    pub const UNLIMITED: i64 = 1 << 60;
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Assignment {
    pub sources: Vec<ServerId>,
    pub destinations: Vec<ServerId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CustomRange {
    pub range: KeyRange,
    pub replicas: Option<i64>,
    pub summary: Bytes,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LargeTeamPolicy {
    Forbidden,
    UpTo(i64),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Limits {
    pub locations: PageSize,
    pub page: PageSize,
    pub split: SplitRules,
    pub split_write_rate: i64,
    pub large_teams: LargeTeamPolicy,
    pub usual_interval: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unused {
    Transaction,
    Query,
}

pub trait Retrying {
    fn recover(&self, fault: Fault) -> Operation<()>;
}

pub trait Transaction: Retrying {
    type Server: Server;

    fn read_version(&self) -> Operation<Version>;
    fn database_size(&self) -> Operation<i64>;
    fn assignment(&self, location: &Bytes) -> Operation<Assignment>;
    fn servers(&self, ids: &[ServerId]) -> Operation<Vec<Option<Self::Server>>>;
}

pub trait Journal: Retrying {
    fn begin(&self) -> Result<(), Fault>;
    fn read(&self) -> Operation<Option<ScanRecord>>;
    fn write(&self, record: &ScanRecord) -> Result<(), Fault>;
    fn watch(&self) -> Operation<()>;
    fn commit(&self) -> Operation<()>;
}

pub trait Directory {
    type Server: Server;
    type Proxies;

    fn proxies(&self) -> Operation<Self::Proxies>;
    fn holdings(
        &self,
        proxies: &Self::Proxies,
        range: &KeyRange,
        limit: i32,
    ) -> Operation<Vec<ProxyReply<Self::Server>>>;
    fn change(&self) -> Operation<()>;
}

pub trait Cluster: 'static {
    type Server: Server;
    type Transaction: Transaction<Server = Self::Server>;
    type Journal: Journal;
    type Directory: Directory<Server = Self::Server>;

    fn limits(&self) -> Limits;
    fn epoch_seconds(&self) -> f64;
    fn smoothed(&self, seconds: f64) -> f64;
    fn skip_draws_of(&self, unused: Unused);
    fn twin_mode(&self) -> TwinMode;
    fn transaction(&self) -> Self::Transaction;
    fn journal(&self) -> Self::Journal;
    fn directory(&self) -> Self::Directory;
    fn storage_servers(&self) -> Operation<usize>;
    fn custom_ranges(&self) -> Operation<Vec<CustomRange>>;
    fn twin_of(&self, id: ServerId) -> Option<Self::Server>;
    fn pages(&self, servers: &[Self::Server], query: &Query) -> Question<Vec<Result<Page, Fault>>>;
    fn loads(
        &self,
        servers: &[Self::Server],
        range: &KeyRange,
    ) -> Question<Vec<Result<Load, Fault>>>;
    fn split_points(&self, range: &KeyRange, limit: Load, estimated: Load) -> Operation<usize>;
    fn size_bounds(&self, range: &KeyRange, database_size: f64) -> SizeBounds;
    fn sample(&self, row: &Row) -> Sample;
    fn shuffled(&self, seed: i64, count: usize) -> Vec<usize>;
}
