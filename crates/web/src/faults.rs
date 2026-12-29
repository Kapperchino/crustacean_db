use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;

pub const CONNECTION_FAILED: Fault = Fault::genuine(ErrorCode(1026));
pub const LOOKUP_FAILED: Fault = Fault::genuine(ErrorCode(1041));
pub const FILE_TOO_LARGE: Fault = Fault::genuine(ErrorCode(1516));
pub const OUT_OF_SEQUENCE: Fault = Fault::genuine(ErrorCode(1517));
pub const BAD_RESPONSE: Fault = Fault::genuine(ErrorCode(1518));
pub const NOT_ACCEPTED: Fault = Fault::genuine(ErrorCode(1519));
pub const CHECKSUM_FAILED: Fault = Fault::genuine(ErrorCode(1520));
pub const REQUEST_FAILED: Fault = Fault::genuine(ErrorCode(1523));
pub const UNAUTHORIZED: Fault = Fault::genuine(ErrorCode(1524));
pub const MISMATCHED_ID: Fault = Fault::genuine(ErrorCode(1525));
pub const INVALID_ADDRESS: Fault = Fault::genuine(ErrorCode(2314));
pub const CREDENTIALS_MISSING: Fault = Fault::genuine(ErrorCode(2317));
pub const CREDENTIALS_UNREADABLE: Fault = Fault::genuine(ErrorCode(2318));
