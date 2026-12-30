use bytes::Bytes;
use crustacean_backup::{database::Database, uid::Uid};
use crustacean_blob::{container::Zstd, merging::Limits};
use crustacean_core::{address::Address, key::KeyRange, version::Version};
use crustacean_management::{exclusion::Exclusion, office::Office};
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    manifest,
    migrating::LogShelf,
    reading::Chunk,
    tenants::Directory,
    worker::world::{
        Answer, Assignment, Encryption, FlushRequest, Held, Load, Revocation, Status, Switch,
    },
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Counter {
    Splits,
    WriteHotSplits,
    Merges,
    GranulesChecked,
    RowsChecked,
    BytesChecked,
    Mismatches,
    CheckTimeouts,
    CheckErrors,
    Purges,
    FullyPurged,
    PartiallyPurged,
    FilesPurged,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Gauge {
    Workers,
    ActiveMerges,
    HardBoundaries,
    SoftBoundaries,
    Blocked,
    LastFlush,
    LastTruncation,
    ManifestSeqno,
    ManifestDumped,
    ManifestBytes,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Keeping {
    Kept,
    Disposed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limit {
    pub bytes: i64,
    pub written_per_ksec: i64,
}

pub trait Statuses: 'static {
    fn next(&self) -> Operation<Status>;
}

pub trait Peer: Clone + 'static {
    type Statuses: Statuses;

    fn id(&self) -> Uid;
    fn home(&self) -> Address;
    fn address(&self) -> Address;
    fn failure(&self) -> Operation<()>;
    fn assign(&self, assignment: &Assignment) -> Operation<()>;
    fn revoke(&self, revocation: &Revocation, keeping: Keeping) -> Operation<()>;
    fn halt(&self, epoch: i64, by: Uid) -> Operation<()>;
    fn follow(&self, epoch: i64) -> Self::Statuses;
    fn holdings(&self, epoch: i64) -> Operation<Option<Vec<Held>>>;
    fn flush(&self, request: &FlushRequest) -> Operation<()>;
}

#[derive(Clone, Debug, PartialEq)]
pub struct Residence {
    pub worker: Uid,
    pub locality: String,
    pub home: Address,
    pub address: Address,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Order {
    pub request: Uid,
    pub worker: Uid,
    pub encryption: Encryption,
}

pub trait Candidate: Clone + 'static {
    type Peer: Peer;

    fn residence(&self) -> Residence;
    fn employ(&self, order: Order) -> Operation<Self::Peer>;
}

pub trait Points: 'static {
    fn next(&self) -> Operation<Bytes>;
}

pub trait Archive: 'static {
    fn latest(&self) -> Operation<Option<Version>>;
    fn expire(&self, version: Version) -> Operation<()>;
}

pub enum Call<W: World> {
    Halt(Uid, W::Done),
    HaltGranules(Uid, W::Done),
    Exclude(Vec<Exclusion>, W::SafetyAnswer),
    CountBlocked(W::CountAnswer),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Safety {
    Safe,
    Unsafe,
}

pub type Work<W> = <<W as World>::Database as Database>::Transaction;

pub trait World: Directory + Zstd + LogShelf {
    type Office: Office<Transaction = Work<Self>>;
    type Database: Database;
    type Peer: Peer;
    type Candidate: Candidate<Peer = Self::Peer>;
    type Points: Points;
    type Chunk: Chunk;
    type Archive: Archive;
    type Done: Answer<()>;
    type SafetyAnswer: Answer<Safety>;
    type CountAnswer: Answer<i64>;

    fn id(&self) -> Uid;
    fn office(&self) -> &Self::Office;
    fn database(&self) -> &Self::Database;
    fn beneath(&self, transaction: &Work<Self>) -> Work<Self>;
    fn next_call(&self) -> Operation<Call<Self>>;
    fn close(&self);
    fn count(&self, counter: Counter, amount: i64);
    fn gauge(&self, gauge: Gauge, amount: i64);
    fn load(&self, range: &KeyRange) -> Operation<Load>;
    fn split_points(&self, range: &KeyRange, limit: Limit) -> Self::Points;
    fn verify(&self, range: &KeyRange) -> Operation<Option<Version>>;
    fn peer(&self, stored: &[u8]) -> Result<Self::Peer, Fault>;
    fn is_near(&self, peer: &Self::Peer) -> bool;
    fn known_peer(&self, worker: Uid) -> Option<Self::Peer>;
    fn remember_peer(&self, peer: &Self::Peer);
    fn excluded(&self) -> Vec<Exclusion>;
    fn exclusions_changed(&self) -> Operation<()>;
    fn open_recruitment(&self);
    fn recruiter_changed(&self) -> Operation<()>;
    fn recruit(&self, unwanted: &[Exclusion]) -> Operation<Self::Candidate>;
    fn forget_request(&self);
    fn encryption(&self) -> Operation<Encryption>;
    fn chunks(
        &self,
        transaction: &Work<Self>,
        range: &KeyRange,
        version: Version,
    ) -> Operation<Vec<Self::Chunk>>;
    fn bypass_cache(&self, transaction: &Work<Self>) -> Result<(), Fault>;
    fn start_check_limit(&self);
    fn allowance(&self, bytes: i64) -> Operation<()>;
    fn archive(&self, folder: &Bytes) -> Result<Self::Archive, Fault>;
    fn explain(&self, fault: Fault) -> String;
    fn elected_epoch(&self) -> Option<i64>;
    fn register(&self, cluster: Uid, epoch: i64) -> Option<Uid>;
    fn dumping(&self) -> Switch;
    fn is_hurried(&self) -> bool;
    fn restart_due(&self) -> bool;
    fn cancel_restart(&self);
}

#[derive(Clone)]
pub struct Knobs {
    pub snapshot_bytes: i64,
    pub written_per_ksec: i64,
    pub least_written_per_ksec: i64,
    pub truncated_elements: usize,
    pub splitting_truncated: Switch,
    pub split_fanout: usize,
    pub merging: Switch,
    pub merge_delay: f64,
    pub merge_checks: i64,
    pub merge_limits: Limits,
    pub range_log: Switch,
    pub life_versions: i64,
    pub many: usize,
    pub most_tenants: usize,
    pub disks: Switch,
    pub rejoin_seconds: f64,
    pub first_backoff: f64,
    pub longest_backoff: f64,
    pub backoff_growth: f64,
    pub listing_spacing: f64,
    pub debounce: f64,
    pub recruiting_delay: f64,
    pub spin_delay: f64,
    pub checking: Switch,
    pub check_timeout: f64,
    pub check_spacing: f64,
    pub dump_spacing: f64,
    pub log_retention: f64,
    pub location: Bytes,
    pub manifests: manifest::Knobs,
    pub logs: Bytes,
    pub system: Vec<KeyRange>,
}
