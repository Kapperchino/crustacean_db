use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_wire::greeting::ProtocolVersion;

use crate::{
    database::Database,
    identity::Id,
    lease::Lease,
    region_map::Portion,
    scrub::{
        archive::Archive,
        deeds::Deeds,
        record::{Engine, Kind},
    },
    tuning::Switch,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct ScrubRules {
    pub tasks: i32,
    pub retries: i32,
    pub bytes_per_second: i32,
    pub verbose: Switch,
    pub kept: i32,
    pub region_rows: i32,
    pub region_bytes: i32,
    pub release: u64,
}

impl ScrubRules {
    pub fn portion(&self) -> Portion {
        Portion {
            rows: self.region_rows,
            bytes: self.region_bytes,
        }
    }

    pub fn release(&self) -> ProtocolVersion {
        ProtocolVersion(self.release)
    }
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

    fn is_enabled(&self) -> bool;
    fn random_id(&self) -> Id;
    fn employ(&self, work: Operation<()>);

    fn servers(&self) -> Operation<Vec<Self::Server>>;
    fn places(&self, keys: &KeyRange) -> Operation<Vec<Place<Self::Server>>>;
    fn engine(&self, server: &Self::Server) -> Operation<Result<Engine, Fault>>;
    fn examine(&self, server: &Self::Server, exam: &Exam) -> Operation<()>;
}

pub fn archive<O: Office>(office: &O) -> Archive<'_, O, O::Database> {
    Archive {
        host: office,
        database: office.database(),
        portion: office.rules().portion(),
        release: office.rules().release(),
    }
}

pub fn deeds<'a, O: Office>(
    office: &'a O,
    transaction: &'a TransactionOf<O>,
) -> Deeds<'a, O, TransactionOf<O>> {
    Deeds {
        host: office,
        transaction,
        portion: office.rules().portion(),
    }
}
