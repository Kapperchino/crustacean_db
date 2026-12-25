use crustacean_core::error::ErrorCode;

pub const END_OF_STREAM: ErrorCode = ErrorCode(1);
pub const OPERATION_OBSOLETE: ErrorCode = ErrorCode(1002);
pub const TIMED_OUT: ErrorCode = ErrorCode(1004);
pub const CONNECTION_FAILED: ErrorCode = ErrorCode(1026);
pub const REQUEST_MAYBE_DELIVERED: ErrorCode = ErrorCode(1030);
pub const BROKEN_PROMISE: ErrorCode = ErrorCode(1100);
pub const WORKER_REMOVED: ErrorCode = ErrorCode(1202);
