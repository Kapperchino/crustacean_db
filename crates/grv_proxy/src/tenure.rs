use crustacean_core::error::ErrorCode;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Listing {
    Listed,
    Missing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Serving,
    Removed,
}

impl Standing {
    pub fn of(recruited: u64, published: u64, listing: Listing) -> Self {
        match listing {
            Listing::Missing if published >= recruited => Self::Removed,
            _ => Self::Serving,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ending {
    Expected,
    Unexpected,
}

impl From<ErrorCode> for Ending {
    fn from(code: ErrorCode) -> Self {
        match code {
            ErrorCode::WORKER_REMOVED
            | ErrorCode::TLOG_STOPPED
            | ErrorCode::TLOG_FAILED
            | ErrorCode::COORDINATORS_CHANGED
            | ErrorCode::COORDINATED_STATE_CONFLICT
            | ErrorCode::NEW_COORDINATORS_TIMED_OUT
            | ErrorCode::MASTER_FAILED => Self::Expected,
            _ => Self::Unexpected,
        }
    }
}
