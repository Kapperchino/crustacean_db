use bytes::Bytes;
use crustacean_backup::{database::Database, uid::Uid};
use crustacean_blob::{
    amplification::Tuning,
    boundary::Mutation,
    container::{self, Filter, Zstd},
    evaluation::Stamp,
    lineage::GranuleId,
    updater::Cargo,
};
use crustacean_cipher::key::Details;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_encryption::key::DomainId;
use crustacean_management::office::Office;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    cipher::{CipherKey, CipherKeys},
    depot::Upload,
    records::{Sizing, StoredFile},
    rows::RowPage,
    tenants::Directory,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Counter {
    Puts,
    Gets,
    Deletes,
    DeltaFiles,
    SnapshotFiles,
    DeltaBytes,
    SnapshotBytes,
    CompactionBytes,
    AssignmentRequests,
    ReadRequests,
    SummaryReads,
    WrongShard,
    FeedBytes,
    FilesReturned,
    DeltaBytesReturned,
    CommitChecks,
    UpdateErrors,
    RequestTimeouts,
    ReadsWithBegin,
    ReadsCollapsed,
    FlushRequests,
    RawBytes,
    PackedBytes,
    FullRejections,
    ForcedFlushes,
    ReadDrivenCompactions,
    ParentFeedSnapshots,
    BlockingSnapshots,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Gauge {
    Ranges,
    BufferedBytes,
    ActiveReads,
    PendingSplitChecks,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Latency {
    SnapshotWrite,
    DeltaWrite,
    Resnapshot,
    Read,
    DeltaUpdate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Budget {
    InitialSnapshots,
    Resnapshots,
    DeltaWrites,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Load {
    pub bytes: i64,
    pub written_per_ksec: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Parentage {
    Parent,
    Own,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Course {
    pub granule: GranuleId,
    pub since: Version,
    pub until: Version,
    pub range: KeyRange,
    pub parentage: Parentage,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Summary {
    pub version: Version,
    pub cargo: Cargo,
    pub logical_bytes: usize,
}

pub trait Batch: Clone + 'static {
    fn summaries(&self) -> Vec<Summary>;
    fn mutations(&self, place: usize) -> Result<Vec<Mutation<'_>>, Fault>;
}

pub trait Feed: Clone + PartialEq + 'static {
    type Batch: Batch;

    fn follow(&self, course: &Course, prefix: Operation<Bytes>) -> Operation<()>;
    fn next(&self) -> Operation<Self::Batch>;
    fn version(&self) -> Version;
    fn popped(&self) -> Version;
    fn at_least(&self, version: Version) -> Operation<()>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Notice {
    Split(Pace),
    TooBig,
    Mergeable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pace {
    Usual,
    WriteHot,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Status {
    pub range: KeyRange,
    pub granule: GranuleId,
    pub notice: Notice,
    pub continued: Stamp,
    pub original: Stamp,
    pub since: Version,
    pub blocked: Version,
    pub proposed_split: Option<Bytes>,
}

pub trait Manager: Clone + PartialEq + 'static {
    fn ready(&self) -> Operation<()>;
    fn send(&self, status: &Status) -> Result<(), Fault>;
    fn refuse(&self, fault: Fault);
    fn limit(&self);
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pointer {
    pub file: StoredFile,
    pub keys: Option<CipherKeys>,
}

#[derive(Clone, Debug)]
pub struct Chunk<B> {
    pub range: KeyRange,
    pub prefix: Option<Bytes>,
    pub included: Version,
    pub snapshot_version: Version,
    pub snapshot: Option<Pointer>,
    pub deltas: Vec<Pointer>,
    pub recent: Vec<Buffered<B>>,
}

#[derive(Clone, Debug)]
pub struct Buffered<B> {
    pub batch: B,
    pub place: usize,
    pub version: Version,
    pub logical_bytes: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Detail {
    Files,
    Summary,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Beginning {
    Fixed,
    Collapsible,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ReadRequest {
    pub range: KeyRange,
    pub since: Version,
    pub until: Version,
    pub tenant: Option<i64>,
    pub beginning: Beginning,
    pub detail: Detail,
    pub asked: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Assigning {
    Normal,
    Continue,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Assignment {
    pub range: KeyRange,
    pub stamp: Stamp,
    pub assigning: Assigning,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Revocation {
    pub range: KeyRange,
    pub stamp: Stamp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum After {
    Nothing,
    Compaction,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlushRequest {
    pub epoch: i64,
    pub range: KeyRange,
    pub version: Version,
    pub after: After,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Held {
    pub range: KeyRange,
    pub stamp: Stamp,
}

pub trait Answer<T>: 'static {
    fn send(self, outcome: Result<T, Fault>);
}

pub enum Call<W: World> {
    Read(ReadRequest, W::ReadAnswer),
    Follow(i64, W::Manager),
    Assign(Assignment, W::Done),
    Revoke(Revocation, W::Done),
    List(i64, W::ListAnswer),
    Halt {
        epoch: i64,
        by: Uid,
        answer: W::Done,
    },
    MinimumVersion(Version, W::VersionAnswer),
    Flush(FlushRequest, W::Done),
}

pub type Recent<W> = Buffered<<<W as World>::Feed as Feed>::Batch>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Encryption {
    Disabled,
    ClusterAware,
    DomainAware,
}

pub type Work<W> = <<W as World>::Database as Database>::Transaction;

pub trait World: Directory + Zstd {
    type Office: Office;
    type Database: Database;
    type Cipher: container::Cipher;
    type Feed: Feed;
    type Manager: Manager;
    type Rows: RowStream;
    type Disk: Disk;
    type Done: Answer<()>;
    type ReadAnswer: Answer<Vec<Chunk<<Self::Feed as Feed>::Batch>>>;
    type ListAnswer: Answer<Vec<Held>>;
    type VersionAnswer: Answer<Version>;

    fn id(&self) -> Uid;
    fn office(&self) -> &Self::Office;
    fn database(&self) -> &Self::Database;
    fn beneath(&self, transaction: &Work<Self>) -> Work<Self>;
    fn next_granule_call(&self) -> Operation<Call<Self>>;
    fn next_upkeep_call(&self) -> Operation<Call<Self>>;
    fn answer_health_checks(&self) -> Operation<()>;
    fn count(&self, counter: Counter, amount: i64);
    fn shift(&self, gauge: Gauge, amount: i64);
    fn gauge(&self, gauge: Gauge) -> i64;
    fn measure(&self, latency: Latency, seconds: f64);
    fn take(&self, budget: Budget, amount: i64) -> Operation<()>;
    fn give_back(&self, budget: Budget, amount: i64);
    fn available(&self, budget: Budget) -> i64;
    fn resident_memory(&self) -> i64;
    fn note_memory(&self, estimated: i64);
    fn random_filter(&self) -> Filter;
    fn random_vector(&self) -> Bytes;
    fn latest_key(&self, domain: DomainId) -> Operation<CipherKey>;
    fn latest_header_key(&self) -> Operation<CipherKey>;
    fn known_key(&self, details: Details) -> Operation<CipherKey>;
    fn cipher(&self, keys: &CipherKeys) -> Self::Cipher;
    fn new_feed(&self) -> Self::Feed;
    fn pop_feed(&self, granule: GranuleId, version: Version) -> Operation<()>;
    fn load(&self, range: &KeyRange) -> Operation<Load>;
    fn new_rows(&self) -> Self::Rows;
    fn stream(
        &self,
        transaction: &Work<Self>,
        range: &KeyRange,
        rows: &Self::Rows,
    ) -> Operation<()>;
    fn minimum_version(&self, latest: Version, desired: Version) -> Version;
    fn no_manager(&self) -> Self::Manager;
    fn is_hurried(&self) -> bool;
    fn restart_due(&self) -> bool;
    fn cancel_restart(&self);
    fn registration(&self) -> Bytes;
    fn affinity(&self, previous: Uid) -> Bytes;
    fn encryption(&self) -> Operation<Encryption>;
    fn disk(&self) -> Option<Self::Disk>;
    fn announce(&self, outcome: Result<(), Fault>);
    fn is_announced(&self) -> bool;
}

pub trait Disk: Clone + 'static {
    fn open(&self) -> Operation<()>;
    fn remember(&self, worker: Uid);
    fn commit(&self) -> Operation<()>;
    fn recall(&self) -> Operation<Option<Uid>>;
    fn serve_client(&self);
    fn close(&self, fate: DiskFate);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiskFate {
    Kept,
    Discarded,
}

pub trait RowStream: Clone + 'static {
    fn next(&self) -> Operation<RowPage>;
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Knobs {
    pub tuning: Tuning,
    pub delta_file_bytes: i64,
    pub delta_chunk_bytes: usize,
    pub snapshot_file_bytes: i64,
    pub snapshot_chunk_bytes: usize,
    pub filter: Option<Filter>,
    pub upload: Upload,
    pub sizing: Sizing,
    pub early_stop: EarlyStop,
    pub resnapshot_budget: i64,
    pub delta_budget: i64,
    pub hot_versions: i64,
    pub merging: Switch,
    pub merge_delay: f64,
    pub merge_threshold: f64,
    pub least_shard_writes: i64,
    pub spin_delay: f64,
    pub split_fanout: usize,
    pub life_versions: i64,
    pub flush_cleanup_delay: f64,
    pub read_driven: Switch,
    pub read_factor: i64,
    pub read_driven_parallelism: usize,
    pub grv_spacing: i64,
    pub grv_history: usize,
    pub grv_idle: f64,
    pub grv_batching: f64,
    pub request_timeout: f64,
    pub feed_lag: f64,
    pub rejecting: Switch,
    pub full_memory: i64,
    pub restore_page: i32,
    pub disks: Switch,
    pub most_tenants: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Switch {
    Off,
    On,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EarlyStop {
    Forbidden,
    Allowed,
}
