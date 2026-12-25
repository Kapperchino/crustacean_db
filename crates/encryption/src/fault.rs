use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;

pub const OPERATION_FAILED: Fault = Fault::genuine(ErrorCode(1000));
pub const TIMED_OUT: Fault = Fault::genuine(ErrorCode(1004));
pub const CONNECTION_FAILED: Fault = Fault::genuine(ErrorCode(1026));
pub const FILE_TOO_LARGE: Fault = Fault::genuine(ErrorCode(1516));
pub const HTTP_REQUEST_FAILED: Fault = Fault::genuine(ErrorCode(1523));
pub const MALFORMED_RESPONSE: Fault = Fault::genuine(ErrorCode(1531));
pub const KEY_TOO_LONG: Fault = Fault::genuine(ErrorCode(1532));
pub const VALUE_TOO_LARGE: Fault = Fault::genuine(ErrorCode::VALUE_TOO_LARGE);
pub const KEY_NOT_FOUND: Fault = Fault::genuine(ErrorCode(2702));
pub const KEYS_FETCH_FAILED: Fault = Fault::genuine(ErrorCode(2707));
pub const INVALID_KMS_CONFIG: Fault = Fault::genuine(ErrorCode(2708));
pub const CHECK_VALUE_MISMATCH: Fault = Fault::genuine(ErrorCode(2711));
pub const NOT_IMPLEMENTED: Fault = Fault::genuine(ErrorCode(4200));

const ANSWERABLE: [Fault; 11] = [
    OPERATION_FAILED,
    TIMED_OUT,
    CONNECTION_FAILED,
    Fault::IO,
    Fault::MISSING,
    FILE_TOO_LARGE,
    HTTP_REQUEST_FAILED,
    MALFORMED_RESPONSE,
    VALUE_TOO_LARGE,
    KEYS_FETCH_FAILED,
    INVALID_KMS_CONFIG,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Answerable,
    Fatal,
}

impl From<Fault> for Verdict {
    fn from(fault: Fault) -> Self {
        match ANSWERABLE.iter().any(|known| known.code == fault.code) {
            true => Self::Answerable,
            false => Self::Fatal,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Setback {
    Unreachable,
    Refused,
    Fatal,
}

impl From<Fault> for Setback {
    fn from(fault: Fault) -> Self {
        let is = |known: Fault| known.code == fault.code;
        match fault {
            _ if is(TIMED_OUT) || is(CONNECTION_FAILED) => Self::Unreachable,
            _ if is(KEY_NOT_FOUND) || is(KEYS_FETCH_FAILED) => Self::Refused,
            _ => Self::Fatal,
        }
    }
}
