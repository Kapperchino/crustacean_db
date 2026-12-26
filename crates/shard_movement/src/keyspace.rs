use bytes::Bytes;
use crustacean_core::key::KeyRange;

use crate::identity::Id;

pub const KEY_SERVERS: &[u8] = b"\xff/keyServers/";
pub const SERVER_KEYS: &[u8] = b"\xff/serverKeys/";
pub const SERVER_LIST: &[u8] = b"\xff/serverList/";
pub const SERVER_TAGS: &[u8] = b"\xff/serverTag/";
pub const SERVER_TAG_HISTORY: &[u8] = b"\xff/serverTagHistory/";
pub const SERVER_TAG_CONFLICTS: &[u8] = b"\xff/serverTagConflict/";
pub const TAG_LOCALITIES: &[u8] = b"\xff/tagLocalityList/";
pub const LOG_DATACENTERS: &[u8] = b"\xff\x02/tLogDatacenters/";
pub const DATA_MOVES: &[u8] = b"\xff/dataMoves/";
pub const AUDITS: &[u8] = b"\xff/audits/";
pub const AUDIT_RANGES: &[u8] = b"\xff/auditRanges/";
pub const AUDIT_SERVERS: &[u8] = b"\xff/auditServers/";
pub const CHECKPOINTS: &[u8] = b"\xff/checkpoint/";
pub const TWINS: &[u8] = b"\xff/tss/";
pub const TWIN_QUARANTINE: &[u8] = b"\xff/tssQ/";
pub const SERVER_METADATA_CHANGE: &[u8] = b"\xff\x02/serverMetadataChanges";
pub const LEASE_OWNER: &[u8] = b"\xff/moveKeysLock/Owner";
pub const LEASE_WRITE: &[u8] = b"\xff/moveKeysLock/Write";

pub const DATACENTER_REPLICAS: &[u8] = b"\xff\x02/datacenterReplicas/";
pub const HEALTHY_ZONE: &[u8] = b"\xff\x02/healthyZone";
pub const DISTRIBUTION_MODE: &[u8] = b"\xff/dataDistributionMode";
pub const REBALANCE_IGNORED: &[u8] = b"\xff\x02/rebalanceDDIgnored";
pub const PRINT_TEAMS: &[u8] = b"\xff/triggerDDTeamInfoPrint";
pub const REBOOT_WHEN_DURABLE: &[u8] = b"\xff/globals/rebootWhenDurable";
pub const WRITE_RECOVERY: &[u8] = b"\xff/writeRecovery";
pub const CACHE_SERVERS: &[u8] = b"\xff/cacheServer/";
pub const COORDINATORS: &[u8] = b"\xff/coordinators";
pub const USABLE_REGIONS: &[u8] = b"\xff/conf/usable_regions";

pub fn owned_by(prefix: &[u8], id: Id) -> Bytes {
    [prefix, &id.encoded()].concat().into()
}

pub fn owner_in(prefix: &[u8], key: &Bytes) -> Id {
    let owner = key[prefix.len()..].first_chunk();
    Id::decoded(owner.expect("the key names a server"))
}

pub fn all_under(prefix: &'static [u8]) -> KeyRange {
    KeyRange::starting_with(Bytes::from_static(prefix))
}
