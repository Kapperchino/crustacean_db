use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;

pub const WRONG_SHARD_SERVER: ErrorCode = ErrorCode(1001);
pub const ALL_ALTERNATIVES_FAILED: Fault = Fault::genuine(ErrorCode(1006));
pub const REQUEST_MAYBE_DELIVERED: ErrorCode = ErrorCode(1030);

const PASSING: [ErrorCode; 6] = [
    ErrorCode::TRANSACTION_TOO_OLD,
    ErrorCode::FUTURE_VERSION,
    WRONG_SHARD_SERVER,
    ALL_ALTERNATIVES_FAILED.code,
    ErrorCode::PROCESS_BEHIND,
    ErrorCode::OPERATION_CANCELLED,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Halt {
    Abandoned,
    Failed(Fault),
}

impl From<Fault> for Halt {
    fn from(fault: Fault) -> Self {
        Self::Failed(fault)
    }
}

pub fn passing(fault: Fault) -> Result<Fault, Fault> {
    match PASSING.contains(&fault.code) {
        true => Ok(fault),
        false => Err(fault),
    }
}
