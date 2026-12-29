use crustacean_core::error::ErrorCode;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Audience {
    Client,
    Server,
}

impl From<ErrorCode> for Audience {
    fn from(code: ErrorCode) -> Self {
        match code {
            ErrorCode::TRANSACTION_TOO_OLD
            | ErrorCode::FUTURE_VERSION
            | ErrorCode::WRONG_SHARD_SERVER
            | ErrorCode::PROCESS_BEHIND
            | ErrorCode::WATCH_CANCELLED
            | ErrorCode::UNKNOWN_CHANGE_FEED
            | ErrorCode::SERVER_OVERLOADED
            | ErrorCode::CHANGE_FEED_POPPED
            | ErrorCode::TENANT_NAME_REQUIRED
            | ErrorCode::TENANT_REMOVED
            | ErrorCode::TENANT_NOT_FOUND
            | ErrorCode::TENANT_LOCKED
            | ErrorCode::MAPPER_BAD_INDEX
            | ErrorCode::MAPPER_NO_SUCH_KEY
            | ErrorCode::MAPPER_BAD_RANGE_DESCRIPTOR
            | ErrorCode::QUICK_GET_KEY_VALUES_HAS_MORE
            | ErrorCode::QUICK_GET_VALUE_MISS
            | ErrorCode::QUICK_GET_KEY_VALUES_MISS
            | ErrorCode::GET_MAPPED_KEY_VALUES_HAS_MORE
            | ErrorCode::KEY_NOT_TUPLE
            | ErrorCode::VALUE_NOT_TUPLE
            | ErrorCode::MAPPER_NOT_TUPLE => Self::Client,
            _ => Self::Server,
        }
    }
}
