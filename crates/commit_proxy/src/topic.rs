use crate::system::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Topic {
    Shards,
    ServerKeys,
    Checkpoints,
    ServerTags,
    CachedRanges,
    CacheServers,
    Configuration,
    Membership,
    ServerListings,
    ChangeFeeds,
    Twins,
    Quarantine,
    RestoreEnds,
    RestoreVersions,
    BackupRanges,
    Globals,
    WriteRecovery,
    MinimumVersion,
    VersionEpoch,
    Tenants,
    Registration,
    Kept,
}

const EXACT: [(&[u8], Topic); 13] = [
    (b"\xff/conf/excluded", Topic::Membership),
    (b"\xff/conf/failed", Topic::Membership),
    (b"\xff/conf/excluded_locality", Topic::Membership),
    (b"\xff/conf/failed_locality", Topic::Membership),
    (COORDINATORS, Topic::Configuration),
    (PREVIOUS_COORDINATORS, Topic::Configuration),
    (WRITE_RECOVERY, Topic::WriteRecovery),
    (MINIMUM_COMMIT_VERSION, Topic::MinimumVersion),
    (VERSION_EPOCH, Topic::VersionEpoch),
    (METACLUSTER_REGISTRATION, Topic::Registration),
    (DATABASE_LOCKED, Topic::Kept),
    (METADATA_VERSION, Topic::Kept),
    (MUST_CONTAIN_SYSTEM_MUTATIONS, Topic::Kept),
];

pub const MEMBERSHIP: [Subspace; 4] = [
    Subspace::new(b"\xff/conf/excluded/", b"\xff/conf/excluded0"),
    Subspace::new(b"\xff/conf/failed/", b"\xff/conf/failed0"),
    Subspace::new(
        b"\xff/conf/excluded_locality/",
        b"\xff/conf/excluded_locality0",
    ),
    Subspace::new(b"\xff/conf/failed_locality/", b"\xff/conf/failed_locality0"),
];

const PREFIXED: [(&[u8], Topic); 26] = [
    (SHARDS.prefix(), Topic::Shards),
    (SERVER_KEYS, Topic::ServerKeys),
    (CHECKPOINTS, Topic::Checkpoints),
    (SERVER_TAGS.prefix(), Topic::ServerTags),
    (CACHED_RANGES.prefix(), Topic::CachedRanges),
    (CACHE_SERVERS, Topic::CacheServers),
    (MEMBERSHIP[0].prefix(), Topic::Membership),
    (MEMBERSHIP[1].prefix(), Topic::Membership),
    (MEMBERSHIP[2].prefix(), Topic::Membership),
    (MEMBERSHIP[3].prefix(), Topic::Membership),
    (CONFIGURATION.prefix(), Topic::Configuration),
    (SERVER_LISTINGS.prefix(), Topic::ServerListings),
    (CHANGE_FEEDS, Topic::ChangeFeeds),
    (TWINS.prefix(), Topic::Twins),
    (QUARANTINE.prefix(), Topic::Quarantine),
    (RESTORE_ENDS.prefix(), Topic::RestoreEnds),
    (RESTORE_VERSIONS.prefix(), Topic::RestoreVersions),
    (BACKUP_RANGES.prefix(), Topic::BackupRanges),
    (GLOBALS, Topic::Globals),
    (TENANTS.prefix(), Topic::Tenants),
    (RESTORE_BEGINS, Topic::Kept),
    (RESTORE_ADDED_PREFIXES, Topic::Kept),
    (RESTORE_REMOVED_PREFIXES, Topic::Kept),
    (LOCALITIES.prefix(), Topic::Kept),
    (SERVER_TAG_HISTORY.prefix(), Topic::Kept),
    (TEST_STATE.prefix(), Topic::Kept),
];

impl Topic {
    pub fn of(key: &[u8]) -> Option<Self> {
        let exact = EXACT.iter().find(|(name, _)| *name == key);
        let prefixed = || PREFIXED.iter().find(|(prefix, _)| key.starts_with(prefix));
        exact.or_else(prefixed).map(|(_, topic)| *topic)
    }
}
