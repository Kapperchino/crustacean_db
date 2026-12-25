use std::fmt;

use serde::{Deserialize, Serialize};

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
    pub const WRONG_SHARD_SERVER: Self = Self(1001);
    pub const OPERATION_OBSOLETE: Self = Self(1002);
    pub const TIMED_OUT: Self = Self(1004);
    pub const TRANSACTION_TOO_OLD: Self = Self(1007);
    pub const FUTURE_VERSION: Self = Self(1009);
    pub const TLOG_STOPPED: Self = Self(1011);
    pub const NOT_COMMITTED: Self = Self(1020);
    pub const COMMIT_UNKNOWN_RESULT: Self = Self(1021);
    pub const TRANSACTION_CANCELLED: Self = Self(1025);
    pub const TRANSACTION_TIMED_OUT: Self = Self(1031);
    pub const TOO_MANY_WATCHES: Self = Self(1032);
    pub const WATCHES_DISABLED: Self = Self(1034);
    pub const ACCESSED_UNREADABLE: Self = Self(1036);
    pub const PROCESS_BEHIND: Self = Self(1037);
    pub const DATABASE_LOCKED: Self = Self(1038);
    pub const CLUSTER_VERSION_CHANGED: Self = Self(1039);
    pub const COMMIT_PROXY_MEMORY_LIMIT_EXCEEDED: Self = Self(1042);
    pub const DISK_ADAPTER_RESET: Self = Self(1050);
    pub const BATCH_TRANSACTION_THROTTLED: Self = Self(1051);
    pub const GRV_PROXY_MEMORY_LIMIT_EXCEEDED: Self = Self(1078);
    pub const BROKEN_PROMISE: Self = Self(1100);
    pub const OPERATION_CANCELLED: Self = Self(1101);
    pub const FUTURE_RELEASED: Self = Self(1102);
    pub const WORKER_REMOVED: Self = Self(1202);
    pub const WORKER_RECOVERY_FAILED: Self = Self(1206);
    pub const TAG_THROTTLED: Self = Self(1213);
    pub const PROXY_TAG_THROTTLED: Self = Self(1223);
    pub const PLATFORM_ERROR: Self = Self(1500);
    pub const IO_ERROR: Self = Self(1510);
    pub const FILE_NOT_FOUND: Self = Self(1511);
    pub const NO_CLUSTER_FILE_FOUND: Self = Self(1515);
    pub const CLIENT_INVALID_OPERATION: Self = Self(2000);
    pub const KEY_OUTSIDE_LEGAL_RANGE: Self = Self(2004);
    pub const INVERTED_RANGE: Self = Self(2005);
    pub const INVALID_OPTION_VALUE: Self = Self(2006);
    pub const INVALID_OPTION: Self = Self(2007);
    pub const READ_VERSION_ALREADY_SET: Self = Self(2010);
    pub const VERSION_INVALID: Self = Self(2011);
    pub const RANGE_LIMITS_INVALID: Self = Self(2012);
    pub const USED_DURING_COMMIT: Self = Self(2017);
    pub const TRANSACTION_INVALID_VERSION: Self = Self(2020);
    pub const NO_COMMIT_VERSION: Self = Self(2021);
    pub const MAPPER_BAD_INDEX: Self = Self(2030);
    pub const MAPPER_BAD_RANGE_DESCRIPTOR: Self = Self(2032);
    pub const MAPPED_RANGE_READS_OWN_WRITES: Self = Self(2039);
    pub const KEY_NOT_TUPLE: Self = Self(2041);
    pub const VALUE_NOT_TUPLE: Self = Self(2042);
    pub const MAPPER_NOT_TUPLE: Self = Self(2043);
    pub const INCOMPATIBLE_PROTOCOL_VERSION: Self = Self(2100);
    pub const TRANSACTION_TOO_LARGE: Self = Self(2101);
    pub const KEY_TOO_LARGE: Self = Self(2102);
    pub const VALUE_TOO_LARGE: Self = Self(2103);
    pub const CONNECTION_STRING_INVALID: Self = Self(2104);
    pub const UNSUPPORTED_OPERATION: Self = Self(2108);
    pub const TOO_MANY_TAGS: Self = Self(2109);
    pub const TAG_TOO_LONG: Self = Self(2110);
    pub const SPECIAL_KEYS_CROSS_MODULE_READ: Self = Self(2112);
    pub const SPECIAL_KEYS_NO_MODULE_FOUND: Self = Self(2113);
    pub const SPECIAL_KEYS_WRITE_DISABLED: Self = Self(2114);
    pub const SPECIAL_KEYS_NO_WRITE_MODULE_FOUND: Self = Self(2115);
    pub const SPECIAL_KEYS_CROSS_MODULE_CLEAR: Self = Self(2116);
    pub const SPECIAL_KEYS_API_FAILURE: Self = Self(2117);
    pub const TENANT_NAME_REQUIRED: Self = Self(2130);
    pub const TENANT_NOT_FOUND: Self = Self(2131);
    pub const TENANT_NOT_EMPTY: Self = Self(2133);
    pub const INVALID_TENANT_NAME: Self = Self(2134);
    pub const TENANT_PREFIX_ALLOCATOR_CONFLICT: Self = Self(2135);
    pub const ILLEGAL_TENANT_ACCESS: Self = Self(2138);
    pub const TENANT_REMOVED: Self = Self(2142);
    pub const SNAP_PATH_NOT_WHITELISTED: Self = Self(2505);
    pub const INTERNAL_ERROR: Self = Self(4100);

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
