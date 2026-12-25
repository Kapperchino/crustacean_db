use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;

pub const MOVE_KEYS_CONFLICT: ErrorCode = ErrorCode(1010);
pub const MOVE_CANCELLED: ErrorCode = ErrorCode(1075);
pub const DESTINATION_NOT_FOUND: ErrorCode = ErrorCode(1076);
pub const BROKEN_PROMISE: ErrorCode = ErrorCode(1100);
pub const TIMED_OUT: ErrorCode = ErrorCode(1004);
pub const TRACKER_CANCELLED: ErrorCode = ErrorCode(1215);
pub const RETRY: ErrorCode = ErrorCode(1105);
pub const RECRUITMENT_FAILED: ErrorCode = ErrorCode(1200);
pub const SERVER_REMOVED: ErrorCode = ErrorCode(1201);
pub const TOMBSTONE_ADDED: ErrorCode = ErrorCode(1229);
pub const METADATA_CORRUPTED: ErrorCode = ErrorCode(1233);
pub const OPERATION_FAILED: ErrorCode = ErrorCode(1000);
pub const AUDIT_FAILED: ErrorCode = ErrorCode(1221);
pub const AUDIT_LIMIT_EXCEEDED: ErrorCode = ErrorCode(1222);
pub const AUDIT_MISMATCH: ErrorCode = ErrorCode(1226);
pub const AUDIT_NOT_RECORDED: ErrorCode = ErrorCode(1230);
pub const AUDIT_NOT_CANCELLED: ErrorCode = ErrorCode(1231);
pub const AUDIT_CANCELLED: ErrorCode = ErrorCode(1232);
pub const AUDIT_OUTDATED: ErrorCode = ErrorCode(1234);
pub const NOT_IMPLEMENTED: ErrorCode = ErrorCode(4200);
pub const INCOMPATIBLE_RELEASE: ErrorCode = ErrorCode(2100);
pub const CONFIGURATION_CHANGED: ErrorCode = ErrorCode(1084);
pub const REQUEST_MAYBE_DELIVERED: ErrorCode = ErrorCode(1030);
pub const DUPLICATE_SNAPSHOT: ErrorCode = ErrorCode(1083);
pub const POPS_NOT_HELD: ErrorCode = ErrorCode(2500);
pub const STORAGE_SNAPSHOT_FAILED: ErrorCode = ErrorCode(2501);
pub const LOG_SNAPSHOT_FAILED: ErrorCode = ErrorCode(2502);
pub const COORDINATOR_SNAPSHOT_FAILED: ErrorCode = ErrorCode(2503);
pub const POPS_NOT_RELEASED: ErrorCode = ErrorCode(2504);
pub const SNAPSHOT_DURING_RECOVERY: ErrorCode = ErrorCode(2508);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gravity {
    Expected,
    Grave,
}

pub fn gravity(fault: Fault) -> Gravity {
    match fault.code {
        BROKEN_PROMISE | MOVE_KEYS_CONFLICT | MOVE_CANCELLED | DESTINATION_NOT_FOUND => {
            Gravity::Expected
        }
        ErrorCode::OPERATION_CANCELLED => Gravity::Expected,
        _ => Gravity::Grave,
    }
}
