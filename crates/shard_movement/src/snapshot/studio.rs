use bytes::Bytes;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};

use crate::{
    database::Database,
    identity::Id,
    snapshot::cast::{Address, Calling, Part},
    tuning::Switch,
};

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct SnapshotRules {
    pub longest: f64,
    pub remembered: f64,
    pub first_backoff: f64,
    pub retries: i64,
    pub storage_tolerance: i32,
    pub coordinator_tolerance: i32,
    pub everyone: Switch,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub id: Id,
    pub payload: Bytes,
}

#[derive(Clone, Debug)]
pub struct Staff<W> {
    pub worker: W,
    pub address: Address,
    pub other_address: Option<Address>,
    pub calling: Calling,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Depot {
    pub id: Id,
    pub address: Address,
    pub datacenter: Option<Bytes>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Pops {
    Held,
    Released,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Consent {
    Refused,
    Granted,
}

pub type DatabaseOf<S> = <S as Studio>::Database;
pub type TransactionOf<S> = <DatabaseOf<S> as Database>::Transaction;

pub trait Studio: Hosted {
    type Database: Database;
    type Worker: Clone + 'static;
    type Log: Clone + 'static;

    fn rules(&self) -> &SnapshotRules;
    fn switch_distribution(&self, wanted: Switch, snapshot: Id) -> Consent;
    fn recovery(&self) -> Operation<()>;
    fn open_database(&self) -> Self::Database;
    fn logs(&self) -> Vec<Self::Log>;
    fn log_address(&self, log: &Self::Log) -> Address;
    fn set_pops(&self, log: &Self::Log, wanted: Pops, snapshot: Id) -> Operation<()>;
    fn team_size(&self, transaction: &TransactionOf<Self>) -> Operation<i32>;
    fn depot(&self, listing: &Bytes) -> Result<Depot, Fault>;
    fn staff(&self) -> Operation<Vec<Staff<Self::Worker>>>;
    fn main_datacenter(&self) -> Option<Bytes>;
    fn coordinators(&self, connection: &Bytes) -> Operation<Vec<Address>>;
    fn capture(&self, worker: &Self::Worker, part: Part, snapshot: &Snapshot) -> Operation<()>;
}
