use crustacean_core::interval::Interval;

pub const SYSTEM: u8 = 0xff;
pub const SYSTEM_BEGIN: &[u8] = b"\xff";
pub const DATABASE_END: &[u8] = b"\xff\xff";

pub const COORDINATORS: &[u8] = b"\xff/coordinators";
pub const PREVIOUS_COORDINATORS: &[u8] = b"\xff/previousCoordinators";
pub const LOG_ANTI_QUORUM: &[u8] = b"\xff/conf/log_anti_quorum";
pub const DATABASE_LOCKED: &[u8] = b"\xff/dbLocked";
pub const METADATA_VERSION: &[u8] = b"\xff/metadataVersion";
pub const MUST_CONTAIN_SYSTEM_MUTATIONS: &[u8] = b"\xff/mustContainSystemMutations";
pub const WRITE_RECOVERY: &[u8] = b"\xff/writeRecovery";
pub const MINIMUM_COMMIT_VERSION: &[u8] = b"\xff/minRequiredCommitVersion";
pub const VERSION_EPOCH: &[u8] = b"\xff/versionEpoch";
pub const METACLUSTER_REGISTRATION: &[u8] = b"\xff/metacluster/clusterRegistration";
pub const GLOBALS: &[u8] = b"\xff/globals";
pub const LAST_EPOCH_END: &[u8] = b"\xff/globals/lastEpochEnd";
pub const KILL_STORAGE: &[u8] = b"\xff/globals/killStorage";
pub const CACHE_SERVERS: &[u8] = b"\xff\x02/cacheKeys/";
pub const CHECKPOINTS: &[u8] = b"\xff/checkpoint/";
pub const SERVER_KEYS: &[u8] = b"\xff/serverKeys/";
pub const CHANGE_FEEDS: &[u8] = b"\xff\x02/feed/";
pub const BLOB_WORKERS: &[u8] = b"\xff\x02/bwList/";
pub const CLIENT_INFO: &[u8] = b"\xff\x02/fdbClientInfo/";
pub const RESTORE_BEGINS: &[u8] = b"\xff/applyMutationsBegin/";
pub const RESTORE_ADDED_PREFIXES: &[u8] = b"\xff/applyMutationsAddPrefix/";
pub const RESTORE_REMOVED_PREFIXES: &[u8] = b"\xff/applyMutationsRemovePrefix/";

pub const SHARDS: Subspace = Subspace::new(b"\xff/keyServers/", b"\xff/keyServers0");
pub const SERVER_TAGS: Subspace = Subspace::new(b"\xff/serverTag/", b"\xff/serverTag0");
pub const SERVER_TAG_HISTORY: Subspace =
    Subspace::new(b"\xff/serverTagHistory/", b"\xff/serverTagHistory0");
pub const SERVER_LISTINGS: Subspace = Subspace::new(b"\xff/serverList/", b"\xff/serverList0");
pub const LOCALITIES: Subspace = Subspace::new(b"\xff/tagLocalityList/", b"\xff/tagLocalityList0");
pub const CACHED_RANGES: Subspace = Subspace::new(b"\xff/storageCache/", b"\xff/storageCache0");
pub const CONFIGURATION: Subspace = Subspace::new(b"\xff/conf/", b"\xff/conf0");
pub const TWINS: Subspace = Subspace::new(b"\xff/tss/", b"\xff/tss0");
pub const QUARANTINE: Subspace = Subspace::new(b"\xff/tssQ/", b"\xff/tssQ0");
pub const RESTORE_ENDS: Subspace =
    Subspace::new(b"\xff/applyMutationsEnd/", b"\xff/applyMutationsEnd0");
pub const RESTORE_VERSIONS: Subspace = Subspace::new(
    b"\xff/applyMutationsKeyVersionMap/",
    b"\xff/applyMutationsKeyVersionMap0",
);
pub const SYSTEM_KEYS: Subspace = Subspace::new(SYSTEM_BEGIN, DATABASE_END);
pub const BACKUP_RANGES: Subspace = Subspace::new(b"\xff/logRanges/", b"\xff/logRanges0");
pub const TENANTS: Subspace = Subspace::new(b"\xff/tenant/map/", b"\xff/tenant/map0");
pub const TEST_STATE: Subspace = Subspace::new(
    b"\xff/TESTONLYtxnStateStore/",
    b"\xff/TESTONLYtxnStateStore0",
);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Subspace {
    begin: &'static [u8],
    end: &'static [u8],
}

impl Subspace {
    pub const fn new(begin: &'static [u8], end: &'static [u8]) -> Self {
        Self { begin, end }
    }

    pub const fn prefix(&self) -> &'static [u8] {
        self.begin
    }

    pub fn end(&self) -> &'static [u8] {
        self.end
    }

    pub fn interval(&self) -> Interval<'static> {
        Interval::new(self.begin, self.end).expect("a subspace is ordered")
    }

    pub fn encloses(&self, interval: Interval) -> bool {
        self.begin <= interval.begin() && interval.end() <= self.end
    }

    pub fn clip<'a>(&self, interval: Interval<'a>) -> Option<Interval<'a>> {
        Interval::new(
            interval.begin().max(self.begin),
            interval.end().min(self.end),
        )
        .ok()
        .filter(|_| interval.begin() < self.end && self.begin < interval.end())
    }
}

pub fn is_system(key: &[u8]) -> bool {
    key.first() == Some(&SYSTEM)
}

pub fn reaches_system(interval: Interval) -> bool {
    interval.begin() < DATABASE_END && interval.end() > SYSTEM_BEGIN
}

pub fn covers(interval: Interval, key: &[u8]) -> bool {
    interval.begin() <= key && key < interval.end()
}

pub fn single_key<'a>(interval: Interval<'a>) -> Option<&'a [u8]> {
    interval
        .end()
        .strip_suffix(&[0])
        .filter(|key| *key == interval.begin())
}
