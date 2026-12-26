use crustacean_core::error::ErrorCode;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Setback {
    Uncounted,
    Conflict,
    Uncertain,
    Constrained,
    Behind,
    Throttled,
    ThrottledByProxy,
    TooOld,
    TooNew,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Retreat {
    Misused,
    BackOff(Setback),
    Pause(Setback),
    Surrender,
}

impl From<ErrorCode> for Retreat {
    fn from(code: ErrorCode) -> Self {
        match code {
            ErrorCode::SUCCESS => Self::Misused,
            ErrorCode::NOT_COMMITTED => Self::BackOff(Setback::Conflict),
            ErrorCode::COMMIT_UNKNOWN_RESULT => Self::BackOff(Setback::Uncertain),
            ErrorCode::COMMIT_PROXY_MEMORY_LIMIT_EXCEEDED
            | ErrorCode::GRV_PROXY_MEMORY_LIMIT_EXCEEDED => Self::BackOff(Setback::Constrained),
            ErrorCode::PROCESS_BEHIND => Self::BackOff(Setback::Behind),
            ErrorCode::BATCH_TRANSACTION_THROTTLED | ErrorCode::TAG_THROTTLED => {
                Self::BackOff(Setback::Throttled)
            }
            ErrorCode::PROXY_TAG_THROTTLED => Self::BackOff(Setback::ThrottledByProxy),
            ErrorCode::DATABASE_LOCKED | ErrorCode::BLOB_GRANULE_REQUEST_FAILED => {
                Self::BackOff(Setback::Uncounted)
            }
            ErrorCode::TRANSACTION_TOO_OLD => Self::Pause(Setback::TooOld),
            ErrorCode::FUTURE_VERSION => Self::Pause(Setback::TooNew),
            _ => Self::Surrender,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Growth {
    pub factor: f64,
    pub longest: f64,
    pub longest_when_constrained: f64,
}

impl Growth {
    pub fn next(&self, pause: f64, code: ErrorCode) -> f64 {
        let longest = match Retreat::from(code) {
            Retreat::BackOff(Setback::Constrained) => self.longest_when_constrained,
            _ => self.longest,
        };
        (pause * self.factor).min(longest)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitFailure {
    Uncertain,
    Expected,
    Unexpected,
}

impl From<ErrorCode> for CommitFailure {
    fn from(code: ErrorCode) -> Self {
        match code {
            ErrorCode::REQUEST_MAYBE_DELIVERED | ErrorCode::COMMIT_UNKNOWN_RESULT => {
                Self::Uncertain
            }
            ErrorCode::TRANSACTION_TOO_OLD
            | ErrorCode::NOT_COMMITTED
            | ErrorCode::DATABASE_LOCKED
            | ErrorCode::COMMIT_PROXY_MEMORY_LIMIT_EXCEEDED
            | ErrorCode::GRV_PROXY_MEMORY_LIMIT_EXCEEDED
            | ErrorCode::BATCH_TRANSACTION_THROTTLED
            | ErrorCode::TAG_THROTTLED
            | ErrorCode::PROCESS_BEHIND
            | ErrorCode::FUTURE_VERSION
            | ErrorCode::TENANT_NOT_FOUND
            | ErrorCode::ILLEGAL_TENANT_ACCESS
            | ErrorCode::PROXY_TAG_THROTTLED
            | ErrorCode::STORAGE_QUOTA_EXCEEDED
            | ErrorCode::TENANT_LOCKED => Self::Expected,
            _ => Self::Unexpected,
        }
    }
}
