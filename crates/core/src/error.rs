use std::fmt;

use serde::{Deserialize, Serialize};

use crate::error_table::{ENTRIES, Entry};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ErrorCode(pub i32);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetryClass {
    NotCommitted,
    MaybeCommitted,
    Fatal,
}

impl ErrorCode {
    pub const SUCCESS: Self = Self(0);
    pub const END_OF_STREAM: Self = Self(1);
    pub const OPERATION_FAILED: Self = Self(1000);
    pub const WRONG_SHARD_SERVER: Self = Self(1001);
    pub const ALL_ALTERNATIVES_FAILED: Self = Self(1006);
    pub const OPERATION_OBSOLETE: Self = Self(1002);
    pub const TIMED_OUT: Self = Self(1004);
    pub const NO_MORE_SERVERS: Self = Self(1008);
    pub const COORDINATED_STATE_CONFLICT: Self = Self(1005);
    pub const TRANSACTION_TOO_OLD: Self = Self(1007);
    pub const FUTURE_VERSION: Self = Self(1009);
    pub const TLOG_STOPPED: Self = Self(1011);
    pub const NOT_COMMITTED: Self = Self(1020);
    pub const COMMIT_UNKNOWN_RESULT: Self = Self(1021);
    pub const COMMIT_UNKNOWN_RESULT_FATAL: Self = Self(1022);
    pub const TRANSACTION_CANCELLED: Self = Self(1025);
    pub const CONNECTION_FAILED: Self = Self(1026);
    pub const COORDINATORS_CHANGED: Self = Self(1027);
    pub const NEW_COORDINATORS_TIMED_OUT: Self = Self(1028);
    pub const WATCH_CANCELLED: Self = Self(1029);
    pub const REQUEST_MAYBE_DELIVERED: Self = Self(1030);
    pub const TRANSACTION_TIMED_OUT: Self = Self(1031);
    pub const TOO_MANY_WATCHES: Self = Self(1032);
    pub const WATCHES_DISABLED: Self = Self(1034);
    pub const DEFAULT_ERROR_OR: Self = Self(1035);
    pub const ACCESSED_UNREADABLE: Self = Self(1036);
    pub const PROCESS_BEHIND: Self = Self(1037);
    pub const LOOKUP_FAILED: Self = Self(1041);
    pub const DATABASE_LOCKED: Self = Self(1038);
    pub const CLUSTER_VERSION_CHANGED: Self = Self(1039);
    pub const COMMIT_PROXY_MEMORY_LIMIT_EXCEEDED: Self = Self(1042);
    pub const SHUTDOWN_IN_PROGRESS: Self = Self(1043);
    pub const SERIALIZATION_FAILED: Self = Self(1044);
    pub const CONNECTION_UNREFERENCED: Self = Self(1048);
    pub const CONNECTION_IDLE: Self = Self(1049);
    pub const DISK_ADAPTER_RESET: Self = Self(1050);
    pub const BATCH_TRANSACTION_THROTTLED: Self = Self(1051);
    pub const DD_NOT_FOUND: Self = Self(1053);
    pub const MOVE_KEYS_CONFLICT: Self = Self(1010);
    pub const WRONG_CONNECTION_FILE: Self = Self(1054);
    pub const VERSION_ALREADY_COMPACTED: Self = Self(1055);
    pub const LOCAL_CONFIG_CHANGED: Self = Self(1056);
    pub const FAILED_TO_REACH_QUORUM: Self = Self(1057);
    pub const UNSUPPORTED_FORMAT_VERSION: Self = Self(1058);
    pub const UNKNOWN_CHANGE_FEED: Self = Self(1059);
    pub const CHANGE_FEED_NOT_REGISTERED: Self = Self(1060);
    pub const CHANGE_FEED_CANCELLED: Self = Self(1062);
    pub const BLOB_GRANULE_FILE_LOAD_ERROR: Self = Self(1063);
    pub const GRANULE_ASSIGNMENT_CONFLICT: Self = Self(1061);
    pub const BLOB_GRANULE_TRANSACTION_TOO_OLD: Self = Self(1064);
    pub const BLOB_MANAGER_REPLACED: Self = Self(1065);
    pub const CHANGE_FEED_POPPED: Self = Self(1066);
    pub const BLOB_WORKER_FULL: Self = Self(1077);
    pub const REMOTE_KVS_CANCELLED: Self = Self(1067);
    pub const UNEXPECTED_ENCODING_TYPE: Self = Self(1073);
    pub const GRV_PROXY_MEMORY_LIMIT_EXCEEDED: Self = Self(1078);
    pub const STORAGE_TOO_MANY_FEED_STREAMS: Self = Self(1080);
    pub const STORAGE_ENGINE_NOT_INITIALIZED: Self = Self(1081);
    pub const BLOB_GRANULE_REQUEST_FAILED: Self = Self(1079);
    pub const UNKNOWN_STORAGE_ENGINE: Self = Self(1082);
    pub const DUPLICATE_SNAPSHOT_REQUEST: Self = Self(1083);
    pub const BROKEN_PROMISE: Self = Self(1100);
    pub const OPERATION_CANCELLED: Self = Self(1101);
    pub const FUTURE_RELEASED: Self = Self(1102);
    pub const RECRUITMENT_FAILED: Self = Self(1200);
    pub const WORKER_REMOVED: Self = Self(1202);
    pub const CLUSTER_RECOVERY_FAILED: Self = Self(1203);
    pub const MASTER_MAX_VERSIONS_IN_FLIGHT: Self = Self(1204);
    pub const TLOG_FAILED: Self = Self(1205);
    pub const COMMIT_PROXY_FAILED: Self = Self(1209);
    pub const RESOLVER_FAILED: Self = Self(1210);
    pub const BACKUP_WORKER_FAILED: Self = Self(1212);
    pub const GRV_PROXY_FAILED: Self = Self(1214);
    pub const WORKER_RECOVERY_FAILED: Self = Self(1206);
    pub const PLEASE_REBOOT: Self = Self(1207);
    pub const PLEASE_REBOOT_DELETE: Self = Self(1208);
    pub const SERVER_OVERLOADED: Self = Self(1211);
    pub const TAG_THROTTLED: Self = Self(1213);
    pub const FAILED_TO_PROGRESS: Self = Self(1216);
    pub const INVALID_CLUSTER_ID: Self = Self(1217);
    pub const PLEASE_REBOOT_KV_STORE: Self = Self(1219);
    pub const INCOMPATIBLE_SOFTWARE_VERSION: Self = Self(1220);
    pub const AUDIT_STORAGE_FAILED: Self = Self(1221);
    pub const PROXY_TAG_THROTTLED: Self = Self(1223);
    pub const STORAGE_QUOTA_EXCEEDED: Self = Self(1225);
    pub const AUDIT_STORAGE_ERROR: Self = Self(1226);
    pub const MASTER_FAILED: Self = Self(1227);
    pub const AUDIT_STORAGE_CANCELLED: Self = Self(1232);
    pub const AUDIT_STORAGE_TASK_OUTDATED: Self = Self(1234);
    pub const EXTERNAL_CLIENT_ALREADY_LOADED: Self = Self(1040);
    pub const RESTART_CLUSTER_CONTROLLER: Self = Self(1218);
    pub const PLATFORM_ERROR: Self = Self(1500);
    pub const API_FUNCTION_MISSING: Self = Self(2204);
    pub const IO_ERROR: Self = Self(1510);
    pub const FILE_NOT_FOUND: Self = Self(1511);
    pub const FILE_NOT_WRITABLE: Self = Self(1514);
    pub const NO_CLUSTER_FILE_FOUND: Self = Self(1515);
    pub const FILE_TOO_LARGE: Self = Self(1516);
    pub const CHECKSUM_FAILED: Self = Self(1520);
    pub const IO_TIMEOUT: Self = Self(1521);
    pub const HTTP_REQUEST_FAILED: Self = Self(1523);
    pub const FILE_CORRUPT: Self = Self(1522);
    pub const LOCK_FILE_FAILURE: Self = Self(1529);
    pub const CLIENT_INVALID_OPERATION: Self = Self(2000);
    pub const KEY_OUTSIDE_LEGAL_RANGE: Self = Self(2004);
    pub const INVERTED_RANGE: Self = Self(2005);
    pub const INVALID_OPTION_VALUE: Self = Self(2006);
    pub const INVALID_OPTION: Self = Self(2007);
    pub const READ_VERSION_ALREADY_SET: Self = Self(2010);
    pub const VERSION_INVALID: Self = Self(2011);
    pub const RANGE_LIMITS_INVALID: Self = Self(2012);
    pub const ATTRIBUTE_NOT_FOUND: Self = Self(2014);
    pub const USED_DURING_COMMIT: Self = Self(2017);
    pub const BLOB_GRANULE_NO_RYW: Self = Self(2036);
    pub const BLOB_GRANULE_NOT_MATERIALIZED: Self = Self(2037);
    pub const INVALID_MUTATION_TYPE: Self = Self(2018);
    pub const ATTRIBUTE_TOO_LARGE: Self = Self(2019);
    pub const TRANSACTION_INVALID_VERSION: Self = Self(2020);
    pub const NO_COMMIT_VERSION: Self = Self(2021);
    pub const TRANSACTION_READ_ONLY: Self = Self(2023);
    pub const INVALID_CONFIG_DB_RANGE_READ: Self = Self(2027);
    pub const INVALID_CONFIG_DB_KEY: Self = Self(2028);
    pub const INVALID_CONFIG_PATH: Self = Self(2029);
    pub const MAPPER_BAD_INDEX: Self = Self(2030);
    pub const MAPPER_NO_SUCH_KEY: Self = Self(2031);
    pub const MAPPER_BAD_RANGE_DESCRIPTOR: Self = Self(2032);
    pub const QUICK_GET_KEY_VALUES_HAS_MORE: Self = Self(2033);
    pub const QUICK_GET_VALUE_MISS: Self = Self(2034);
    pub const QUICK_GET_KEY_VALUES_MISS: Self = Self(2035);
    pub const GET_MAPPED_KEY_VALUES_HAS_MORE: Self = Self(2038);
    pub const MAPPED_RANGE_READS_OWN_WRITES: Self = Self(2039);
    pub const CHECKPOINT_NOT_FOUND: Self = Self(2040);
    pub const KEY_NOT_TUPLE: Self = Self(2041);
    pub const VALUE_NOT_TUPLE: Self = Self(2042);
    pub const MAPPER_NOT_TUPLE: Self = Self(2043);
    pub const INVALID_THROTTLE_QUOTA: Self = Self(2045);
    pub const FAILED_TO_RESTORE_CHECKPOINT: Self = Self(2047);
    pub const INCOMPATIBLE_PROTOCOL_VERSION: Self = Self(2100);
    pub const TRANSACTION_TOO_LARGE: Self = Self(2101);
    pub const KEY_TOO_LARGE: Self = Self(2102);
    pub const VALUE_TOO_LARGE: Self = Self(2103);
    pub const CONNECTION_STRING_INVALID: Self = Self(2104);
    pub const TLS_ERROR: Self = Self(2107);
    pub const ADDRESS_IN_USE: Self = Self(2105);
    pub const UNSUPPORTED_OPERATION: Self = Self(2108);
    pub const TOO_MANY_TAGS: Self = Self(2109);
    pub const TAG_TOO_LONG: Self = Self(2110);
    pub const PERMISSION_DENIED: Self = Self(6000);
    pub const PKEY_DECODE_ERROR: Self = Self(6004);
    pub const TOO_MANY_TAG_THROTTLES: Self = Self(2111);
    pub const SPECIAL_KEYS_CROSS_MODULE_READ: Self = Self(2112);
    pub const SPECIAL_KEYS_NO_MODULE_FOUND: Self = Self(2113);
    pub const SPECIAL_KEYS_WRITE_DISABLED: Self = Self(2114);
    pub const SPECIAL_KEYS_NO_WRITE_MODULE_FOUND: Self = Self(2115);
    pub const SPECIAL_KEYS_CROSS_MODULE_CLEAR: Self = Self(2116);
    pub const SPECIAL_KEYS_API_FAILURE: Self = Self(2117);
    pub const NO_EXTERNAL_CLIENT_PROVIDED: Self = Self(2123);
    pub const TENANT_NAME_REQUIRED: Self = Self(2130);
    pub const TENANT_NOT_FOUND: Self = Self(2131);
    pub const TENANT_ALREADY_EXISTS: Self = Self(2132);
    pub const TENANT_NOT_EMPTY: Self = Self(2133);
    pub const INVALID_TENANT_NAME: Self = Self(2134);
    pub const TENANT_PREFIX_ALLOCATOR_CONFLICT: Self = Self(2135);
    pub const TENANTS_DISABLED: Self = Self(2136);
    pub const MANAGEMENT_CLUSTER_INVALID_ACCESS: Self = Self(2167);
    pub const ILLEGAL_TENANT_ACCESS: Self = Self(2138);
    pub const INVALID_TENANT_GROUP_NAME: Self = Self(2139);
    pub const INVALID_TENANT_CONFIGURATION: Self = Self(2140);
    pub const CLUSTER_NO_CAPACITY: Self = Self(2141);
    pub const TENANT_REMOVED: Self = Self(2142);
    pub const INVALID_TENANT_STATE: Self = Self(2143);
    pub const TENANT_LOCKED: Self = Self(2144);
    pub const INVALID_CLUSTER_NAME: Self = Self(2160);
    pub const INVALID_METACLUSTER_OPERATION: Self = Self(2161);
    pub const CLUSTER_ALREADY_EXISTS: Self = Self(2162);
    pub const CLUSTER_NOT_FOUND: Self = Self(2163);
    pub const CLUSTER_NOT_EMPTY: Self = Self(2164);
    pub const CLUSTER_ALREADY_REGISTERED: Self = Self(2165);
    pub const METACLUSTER_NO_CAPACITY: Self = Self(2166);
    pub const TENANT_CREATION_PERMANENTLY_FAILED: Self = Self(2168);
    pub const CLUSTER_REMOVED: Self = Self(2169);
    pub const CLUSTER_RESTORING: Self = Self(2170);
    pub const INVALID_DATA_CLUSTER: Self = Self(2171);
    pub const METACLUSTER_MISMATCH: Self = Self(2172);
    pub const CONFLICTING_RESTORE: Self = Self(2173);
    pub const INVALID_METACLUSTER_CONFIGURATION: Self = Self(2174);
    pub const INVALID_TUPLE_TYPE: Self = Self(2250);
    pub const INVALID_TUPLE_INDEX: Self = Self(2251);
    pub const KEY_NOT_FOUND: Self = Self(2400);
    pub const SNAP_PATH_NOT_WHITELISTED: Self = Self(2505);
    pub const SNAP_NOT_FULLY_RECOVERED_UNSUPPORTED: Self = Self(2506);
    pub const SNAP_LOG_ANTI_QUORUM_UNSUPPORTED: Self = Self(2507);
    pub const ENCRYPT_OPS_ERROR: Self = Self(2700);
    pub const ENCRYPT_HEADER_METADATA_MISMATCH: Self = Self(2701);
    pub const ENCRYPT_KEY_NOT_FOUND: Self = Self(2702);
    pub const ENCRYPT_HEADER_AUTHTOKEN_MISMATCH: Self = Self(2704);
    pub const ENCRYPT_UPDATE_CIPHER: Self = Self(2705);
    pub const ENCRYPT_INVALID_ID: Self = Self(2706);
    pub const ENCRYPT_KEYS_FETCH_FAILED: Self = Self(2707);
    pub const ENCRYPT_MODE_MISMATCH: Self = Self(2710);
    pub const ENCRYPT_KEY_CHECK_VALUE_MISMATCH: Self = Self(2711);
    pub const ENCRYPT_MAX_BASE_CIPHER_LEN: Self = Self(2712);
    pub const UNAUTHORIZED_ATTEMPT: Self = Self(6001);
    pub const UNKNOWN_ERROR: Self = Self(4000);
    pub const INTERNAL_ERROR: Self = Self(4100);
    pub const NOT_IMPLEMENTED: Self = Self(4200);

    fn entry(self) -> Option<&'static Entry> {
        let place = ENTRIES.binary_search_by_key(&self.0, |entry| entry.code);
        place.ok().map(|place| &ENTRIES[place])
    }

    pub fn name(self) -> &'static str {
        self.entry().map_or("UNKNOWN_ERROR", |entry| entry.name)
    }

    pub fn description(self) -> &'static str {
        self.entry()
            .map_or("UNKNOWN_ERROR", |entry| entry.description)
    }

    pub fn retry_class(self) -> RetryClass {
        match self {
            Self::COMMIT_UNKNOWN_RESULT | Self::CLUSTER_VERSION_CHANGED => {
                RetryClass::MaybeCommitted
            }
            Self::TRANSACTION_TOO_OLD
            | Self::FUTURE_VERSION
            | Self::NOT_COMMITTED
            | Self::PROCESS_BEHIND
            | Self::DATABASE_LOCKED
            | Self::COMMIT_PROXY_MEMORY_LIMIT_EXCEEDED
            | Self::BATCH_TRANSACTION_THROTTLED
            | Self::GRV_PROXY_MEMORY_LIMIT_EXCEEDED
            | Self::TAG_THROTTLED
            | Self::PROXY_TAG_THROTTLED => RetryClass::NotCommitted,
            _ => RetryClass::Fatal,
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "database error {}", self.0)
    }
}

impl std::error::Error for ErrorCode {}
