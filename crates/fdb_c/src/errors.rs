use std::ffi::{CStr, c_char, c_int};

use crustacean_core::error::{ErrorCode, RetryClass};

pub const FUTURE_NOT_SET: ErrorCode = ErrorCode(2015);
pub const INVALID_MUTATION_TYPE: ErrorCode = ErrorCode(2018);
pub const INVALID_DATABASE_NAME: ErrorCode = ErrorCode(2013);
pub const NETWORK_NOT_SETUP: ErrorCode = ErrorCode(2008);
pub const NETWORK_ALREADY_SETUP: ErrorCode = ErrorCode(2009);
pub const NETWORK_CANNOT_BE_RESTARTED: ErrorCode = ErrorCode(2025);
pub const BLOCKED_FROM_NETWORK_THREAD: ErrorCode = ErrorCode(2026);
pub const API_VERSION_UNSET: ErrorCode = ErrorCode(2200);
pub const API_VERSION_ALREADY_SET: ErrorCode = ErrorCode(2201);
pub const API_VERSION_INVALID: ErrorCode = ErrorCode(2202);
pub const API_VERSION_NOT_SUPPORTED: ErrorCode = ErrorCode(2203);
pub const EXACT_MODE_WITHOUT_LIMITS: ErrorCode = ErrorCode(2210);
pub const SNAPSHOT_COMMAND_NOT_ALLOWED: ErrorCode = ErrorCode(2505);
pub const SNAPSHOT_IDENTIFIER_INVALID: ErrorCode = ErrorCode(2509);

pub const FILE_NOT_FOUND: ErrorCode = ErrorCode(1511);
pub const NO_EXTERNAL_CLIENT_PROVIDED: ErrorCode = ErrorCode(2123);
pub const ALL_EXTERNAL_CLIENTS_FAILED: ErrorCode = ErrorCode(2124);

const RETRYABLE: c_int = 50_000;
const MAYBE_COMMITTED: c_int = 50_001;
const RETRYABLE_NOT_COMMITTED: c_int = 50_002;

fn describe(code: c_int) -> &'static CStr {
    match code {
        0 => c"Success",
        1007 => c"The read version is older than the database still keeps",
        1009 => c"The read version is newer than the database has reached",
        1020 => c"Another transaction changed data this one read",
        1021 => c"The connection was lost before the commit result was known",
        1025 => c"The transaction was cancelled",
        1031 => c"The transaction ran past its timeout",
        1032 => c"The database handle has reached its watch limit",
        1034 => c"Watches need read-your-writes to be enabled",
        1036 => c"The key holds a versionstamp that is not known until commit",
        1037 => c"The server has not caught up to the requested version",
        1101 => c"The operation was cancelled",
        1102 => c"The memory held by this future was already released",
        1000 => c"The operation failed",
        1511 => c"The file was not found",
        1515 => c"No cluster file was found",
        2000 => c"The client requested something invalid",
        2004 => c"The key is outside the range this transaction may use",
        2005 => c"The range ends before it begins",
        2006 => c"The option value is not acceptable",
        2007 => c"The option is not recognised here",
        2008 => c"The network has not been set up",
        2009 => c"The network is already set up",
        2010 => c"The transaction already has a read version",
        2011 => c"The version is not valid",
        2012 => c"The range limits are not valid",
        2013 => c"The database name must be DB",
        2015 => c"The future has no result yet",
        2017 => c"The transaction was used while it was committing",
        2018 => c"The atomic operation is not recognised",
        2020 => c"The transaction did not commit, so it has no versionstamp",
        2021 => c"A read-only transaction has no commit version",
        2025 => c"The network cannot be started twice",
        2026 => c"The network thread cannot wait on a future",
        2030 => c"The mapper refers to an element that does not exist",
        2032 => c"The mapper has a misplaced range descriptor",
        2039 => c"A mapped range cannot read keys this transaction has written",
        2041 => c"The mapper needs a key that is a tuple",
        2042 => c"The mapper needs a value that is a tuple",
        2043 => c"The mapper is not a tuple",
        2101 => c"The transaction is larger than its size limit",
        2102 => c"The key is too long",
        2103 => c"The value is too long",
        2104 => c"The connection string is malformed",
        2108 => c"This server does not support the operation",
        2109 => c"The transaction has too many tags",
        2110 => c"The transaction tag is too long",
        2112 => c"The read crosses special key modules",
        2113 => c"No special key module covers this key",
        2114 => c"Special key writes are not enabled on this transaction",
        2115 => c"No writable special key module covers this key",
        2116 => c"The clear crosses special key modules",
        2117 => c"A special key request failed",
        2123 => c"The local client is disabled and no external client was given",
        2124 => c"No external client could be loaded",
        2131 => c"No tenant has that name",
        2132 => c"A tenant with that name already exists",
        2133 => c"The tenant still contains data",
        2134 => c"The tenant name is not valid",
        2135 => c"The new tenant prefix already holds data",
        2138 => c"A tenant transaction cannot use this special key",
        2200 => c"An API version must be selected first",
        2201 => c"The API version was already selected",
        2202 => c"The API version is not valid",
        2203 => c"The API version is not supported",
        2210 => c"Exact streaming mode needs a row or byte limit",
        2505 => c"The snapshot command is not on the allowed list",
        2509 => c"The snapshot identifier must be 32 hexadecimal digits",
        4100 => c"An internal error occurred",
        _ => c"Unrecognised error",
    }
}

pub fn checked(code: c_int) -> Result<(), ErrorCode> {
    match code {
        0 => Ok(()),
        failure => Err(ErrorCode(failure)),
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn fdb_get_error(code: c_int) -> *const c_char {
    describe(code).as_ptr()
}

#[unsafe(no_mangle)]
pub extern "C" fn fdb_error_predicate(predicate: c_int, code: c_int) -> c_int {
    let matches = match (predicate, ErrorCode(code).retry_class()) {
        (RETRYABLE, class) => class != RetryClass::Fatal,
        (MAYBE_COMMITTED, class) => class == RetryClass::MaybeCommitted,
        (RETRYABLE_NOT_COMMITTED, class) => class == RetryClass::NotCommitted,
        _ => false,
    };
    c_int::from(matches)
}
