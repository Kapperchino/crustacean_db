use std::fmt::{self, Display, Formatter};

use bytes::Bytes;
use crustacean_backup::{
    database::{Rows, Transaction},
    uid::Uid,
};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_management::{
    idempotency::{Estimating, Notary},
    mode::Clerk,
    ranges::Planner,
    replication::Surveyor,
};
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    commands::{
        blobs::{Deed, Force},
        feeds::Change,
        metaclusters::{self, Restoration},
        tenancy::{Access, Listing, Room, Settings, Subject},
    },
    switches::Chosen,
    text::printable_range,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Place {
    Cluster,
    Configuration,
    Tenant,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Presence {
    Known,
    Missing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Versions {
    Matching,
    Mixed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Done,
    Failed,
    Misused,
    Leave,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Examination {
    Skipped,
    Thorough,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reboot {
    pub examination: Examination,
    pub seconds: i32,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Sampling {
    pub rate: f64,
    pub size: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scan {
    pub enabled: bool,
    pub restart: bool,
    pub ceiling: i64,
    pub interval: i64,
}

impl Display for Scan {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "consistency_scan_enabled = {}, restart =  {}, max_rate = {}, target_interval = {}",
            i32::from(self.enabled),
            i32::from(self.restart),
            self.ceiling,
            self.interval
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Measure {
    Bytes,
    ReadBytes,
    ReadOperations,
}

#[derive(Clone, Debug, PartialEq)]
pub struct HotRange {
    pub begin: Bytes,
    pub end: Bytes,
    pub bytes: i64,
    pub read_bytes: f64,
    pub read_operations: f64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Store {
    pub listing: Bytes,
    pub address: String,
    pub locality: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Shard {
    pub range: KeyRange,
    pub stores: Vec<Store>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum AuditKind {
    Regions = 1,
    Replicas,
    Locations,
    Servers,
}

impl TryFrom<i32> for AuditKind {
    type Error = Fault;

    fn try_from(number: i32) -> Result<Self, Fault> {
        [
            Self::Regions,
            Self::Replicas,
            Self::Locations,
            Self::Servers,
        ]
        .into_iter()
        .find(|kind| *kind as i32 == number)
        .ok_or_else(|| Fault::violated("a stored audit has a known kind"))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AuditPhase(pub i32);

impl AuditPhase {
    pub const UNEXAMINED: Self = Self(0);
    pub const RUNNING: Self = Self(1);
    pub const COMPLETE: Self = Self(2);
    pub const ERROR: Self = Self(3);
    pub const FAILED: Self = Self(4);
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuditOrder {
    Start(AuditKind, KeyRange, i32),
    Cancel(AuditKind, Uid),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuditRecord {
    pub id: Uid,
    pub range: KeyRange,
    pub kind: AuditKind,
    pub phase: AuditPhase,
    pub mistake: String,
}

impl Display for AuditRecord {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "AuditStorageState: [ID]: {}, [Range]: {}, [Type]: {}, [Phase]: {}",
            self.id,
            printable_range(&self.range),
            self.kind as i32,
            self.phase.0
        )?;
        match self.mistake.is_empty() {
            true => Ok(()),
            false => write!(formatter, "[Error]: {}", self.mistake),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Granule {
    pub id: Uid,
    pub range: KeyRange,
    pub version: Version,
    pub parents: Vec<Version>,
    pub boundaries: Vec<Bytes>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(i32)]
pub enum ClusterKind {
    #[default]
    Standalone,
    Management,
    Data,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Registration {
    pub kind: ClusterKind,
    pub metacluster: Bytes,
    pub cluster: Bytes,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClusterSettings<'a> {
    pub connection: Option<&'a [u8]>,
    pub groups: Option<i32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    Everywhere,
    ManagementOnly,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Capacity {
    pub clusters: i32,
    pub groups: i32,
    pub allocated: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Restored {
    pub outcome: Result<(), Fault>,
    pub messages: Vec<Bytes>,
}

#[derive(Clone, Copy, Debug)]
pub enum TenantOrder<'a> {
    Create {
        name: &'a [u8],
        settings: &'a Settings,
    },
    Delete {
        name: &'a [u8],
    },
    DeleteId(i64),
    Configure {
        name: &'a [u8],
        settings: &'a Settings,
        room: Room,
    },
    Rename {
        name: &'a [u8],
        new: &'a [u8],
    },
    Lock {
        name: &'a [u8],
        access: Access,
        id: Uid,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Availability {
    Available,
    Missing,
}

pub trait Feed: Clone + 'static {
    fn next(&self) -> Operation<Bytes>;
    fn reaches(&self, version: Version) -> Operation<()>;
}

pub trait Draft: Transaction {
    fn choose(&self, chosen: &Chosen) -> Result<(), Fault>;
    fn erase(&self, key: &[u8]) -> Result<(), Fault>;
}

pub trait Desk: Clone + 'static {
    type Host: Surveyor + Clerk + Notary + Planner;
    type Transaction: Draft + Estimating;
    type Feed: Feed;

    fn host(&self) -> &Self::Host;
    fn begin(&self, place: Place) -> Self::Transaction;
    fn enter_tenant(&self, name: &[u8]) -> Operation<Presence>;
    fn leave_tenant(&self);
    fn say(&self, text: &[u8]);
    fn complain(&self, text: &[u8]);
    fn flush(&self);
    fn reason(&self, fault: Fault) -> String;
    fn read_line(&self, prompt: &str) -> Operation<Option<Bytes>>;
    fn remember(&self, line: &[u8]);
    fn interrupted(&self) -> Operation<()>;
    fn connected(&self) -> Operation<()>;
    fn status(&self) -> Operation<Option<Bytes>>;
    fn versions(&self) -> Versions;
    fn unique_id(&self) -> Uid;
    fn letters(&self, count: usize) -> String;
    fn reboot(&self, addresses: &[u8], reboot: Reboot) -> Operation<u64>;
    fn snapshot(&self, id: &str, command: &[u8]) -> Operation<()>;
    fn recover_into(&self, datacenter: &[u8]) -> Operation<()>;
    fn advance(&self, version: Version) -> Operation<()>;
    fn sampling(&self) -> Operation<Sampling>;
    fn second_address(&self, worker: &[u8]) -> Result<Option<Bytes>, Fault>;
    fn partner(&self, listing: &[u8]) -> Result<Option<Uid>, Fault>;
    fn store_address(&self, listing: &[u8]) -> Result<Bytes, Fault>;
    fn stable_address(&self, listing: &[u8]) -> Result<Bytes, Fault>;
    fn hot_ranges(
        &self,
        listing: &[u8],
        measure: Measure,
        range: &KeyRange,
        count: i32,
    ) -> Operation<Vec<HotRange>>;
    fn registration(&self, stored: &[u8]) -> Operation<Registration>;
    fn check_connection(&self, text: &[u8]) -> Result<(), Fault>;
    fn create_metacluster(&self, name: &[u8], prefix: i64) -> Operation<Option<Bytes>>;
    fn decommission_metacluster(&self) -> Operation<()>;
    fn register_cluster(&self, name: &[u8], settings: &ClusterSettings<'_>) -> Operation<()>;
    fn remove_cluster(
        &self,
        name: &[u8],
        kind: ClusterKind,
        force: metaclusters::Force,
    ) -> Operation<Reach>;
    fn restore_cluster(&self, restoration: &Restoration<'_>) -> Operation<Restored>;
    fn configure_cluster(
        &self,
        transaction: &Self::Transaction,
        name: &[u8],
        settings: &ClusterSettings<'_>,
    ) -> Operation<()>;
    fn list_clusters(&self, begin: &[u8], end: &[u8], limit: i32) -> Operation<Vec<Bytes>>;
    fn cluster(&self, name: &[u8]) -> Operation<Bytes>;
    fn metacluster_capacity(&self, transaction: &Self::Transaction) -> Operation<Capacity>;
    fn order_tenant(&self, order: &TenantOrder<'_>) -> Operation<()>;
    fn list_tenants(&self, listing: &Listing) -> Operation<Vec<Bytes>>;
    fn tenant(
        &self,
        transaction: &Self::Transaction,
        kind: ClusterKind,
        subject: Subject<'_>,
    ) -> Operation<Bytes>;
    fn lock_tenant(
        &self,
        transaction: &Self::Transaction,
        tenant: i64,
        access: Access,
        id: Uid,
    ) -> Operation<()>;
    fn tenant_groups(
        &self,
        transaction: &Self::Transaction,
        kind: ClusterKind,
        listing: &Listing,
    ) -> Operation<Vec<Bytes>>;
    fn tenant_group(
        &self,
        transaction: &Self::Transaction,
        kind: ClusterKind,
        name: &[u8],
    ) -> Operation<Option<Bytes>>;
    fn tenant_prefix(&self) -> Result<Option<Bytes>, Fault>;
    fn newest_version(&self) -> Operation<Version>;
    fn order_blobs(
        &self,
        deed: Deed,
        range: &KeyRange,
        version: Option<Version>,
    ) -> Operation<Verdict>;
    fn purge(&self, range: &KeyRange, version: Version, force: Force) -> Operation<Bytes>;
    fn purged(&self, purge: &[u8]) -> Operation<()>;
    fn verify_blobs(&self, range: &KeyRange, version: Option<Version>) -> Operation<Version>;
    fn granules(
        &self,
        transaction: &Self::Transaction,
        range: &KeyRange,
        count: i32,
    ) -> Operation<Vec<KeyRange>>;
    fn granule_key(&self, range: &KeyRange, version: Version) -> Result<Bytes, Fault>;
    fn granule(&self, key: &[u8], value: &[u8]) -> Result<Granule, Fault>;
    fn feed_range(&self, stored: &[u8]) -> Result<KeyRange, Fault>;
    fn change_feed(&self, id: &[u8], change: Change, range: &KeyRange) -> Operation<()>;
    fn pop_feed(&self, id: &[u8], version: Version) -> Operation<()>;
    fn follow_feed(&self, id: &[u8], begin: Version, end: Version) -> Self::Feed;
    fn store_id(&self, listing: &[u8]) -> Result<Uid, Fault>;
    fn audit(&self, order: &AuditOrder) -> Operation<Uid>;
    fn audit_record(&self, stored: &[u8]) -> Result<AuditRecord, Fault>;
    fn shards(&self, range: &KeyRange) -> Operation<Option<Vec<Shard>>>;
    fn holders(&self, key: &[u8], version: Version) -> Operation<Option<Vec<Store>>>;
    fn held(&self, store: &Store, key: &[u8], version: Version) -> Operation<Option<Bytes>>;
    fn held_rows(&self, store: &Store, range: &KeyRange, version: Version) -> Operation<Rows>;
    fn scan(&self, stored: &[u8]) -> Result<Scan, Fault>;
    fn scan_record(&self, stored: &[u8], scan: Scan) -> Result<Bytes, Fault>;
    fn schema(&self) -> Result<Bytes, Fault>;
    fn canonical(&self, place: &[u8]) -> Result<Bytes, Fault>;

    fn availability(&self, _: &[u8]) -> Availability {
        Availability::Available
    }

    fn tell(&self, text: &str) {
        self.say(text.as_bytes());
    }

    fn warn(&self, text: &str) {
        self.complain(text.as_bytes());
    }
}
