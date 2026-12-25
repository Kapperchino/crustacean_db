use std::ffi::CStr;

use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};

use crate::{
    database::Database,
    identity::Id,
    lease::Lease,
    scrub::record::{Engine, Kind, Record, Stretch},
    tuning::Switch,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct ScrubRules {
    pub tasks: i32,
    pub retries: i32,
    pub bytes_per_second: i32,
    pub verbose: Switch,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Role {
    Storage,
    Twin,
}

pub trait Examinee: Clone + 'static {
    fn id(&self) -> Id;
    fn role(&self) -> Role;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Exam {
    pub audit: Id,
    pub owner: Id,
    pub kind: Kind,
    pub keys: KeyRange,
    pub targets: Vec<Id>,
}

#[derive(Clone)]
pub struct Place<S> {
    pub keys: KeyRange,
    pub groups: Vec<Vec<S>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Coverage {
    Partial,
    Complete,
}

pub struct Review {
    pub released: Operation<()>,
    pub coverage: Operation<Coverage>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Extent {
    pub keys: KeyRange,
    pub version: Version,
    pub bytes: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Holding {
    pub server: Id,
    pub keys: Vec<KeyRange>,
}

#[derive(Clone, Debug)]
pub struct Census {
    pub extent: Extent,
    pub holdings: Vec<Holding>,
}

#[derive(Clone, Debug)]
pub struct Property {
    pub extent: Extent,
    pub holding: Holding,
}

pub type TransactionOf<O> = <<O as Office>::Database as Database>::Transaction;

pub trait Office: Hosted {
    type Database: Database;
    type Server: Examinee;

    fn id(&self) -> Id;
    fn lease(&self) -> Lease;
    fn rules(&self) -> &ScrubRules;
    fn database(&self) -> &Self::Database;

    fn resume(&self, lease: Lease) -> Operation<Vec<Record>>;
    fn begin(&self, record: &Record, lease: Lease) -> Operation<Id>;
    fn save(&self, record: &Record, lease: Lease, occasion: &'static CStr) -> Operation<()>;
    fn withdraw(&self, kind: Kind, id: Id) -> Operation<()>;
    fn prune(&self, kind: Kind, latest: Id);

    fn note(&self, record: &Record) -> Operation<()>;
    fn progress(&self, record: &Record, keys: &KeyRange) -> Operation<Vec<Stretch>>;
    fn progress_on(&self, server: Id, record: &Record, keys: &KeyRange) -> Operation<Vec<Stretch>>;
    fn coverage(&self, record: &Record, keys: &KeyRange) -> Operation<Coverage>;
    fn coverage_on(&self, server: Id, record: &Record, keys: &KeyRange) -> Review;

    fn servers(&self) -> Operation<Vec<Self::Server>>;
    fn places(&self, keys: &KeyRange) -> Operation<Vec<Place<Self::Server>>>;
    fn engine(&self, server: &Self::Server) -> Operation<Result<Engine, Fault>>;
    fn examine(&self, server: &Self::Server, exam: &Exam) -> Operation<()>;
    fn is_removed(&self, server: Id) -> Operation<bool>;

    fn key_servers(&self, transaction: &TransactionOf<Self>, keys: &KeyRange) -> Operation<Census>;
    fn server_keys(
        &self,
        transaction: &TransactionOf<Self>,
        server: Id,
        keys: &KeyRange,
    ) -> Operation<Property>;
}
