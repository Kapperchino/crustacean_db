use std::{
    collections::BTreeMap,
    ffi::{CStr, CString, c_char, c_int},
    sync::Mutex,
};

use crustacean_core::error::{ErrorCode, RetryClass};

use crate::convert::lock;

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
pub const ALL_EXTERNAL_CLIENTS_FAILED: ErrorCode = ErrorCode(2124);
pub const INCOMPATIBLE_CLIENT: ErrorCode = ErrorCode(2125);
pub const ENVIRONMENT_OPTION_FAILED: ErrorCode = ErrorCode(2022);

const RETRYABLE: c_int = 50_000;
const MAYBE_COMMITTED: c_int = 50_001;
const RETRYABLE_NOT_COMMITTED: c_int = 50_002;

static DESCRIPTIONS: Mutex<BTreeMap<c_int, &'static CStr>> = Mutex::new(BTreeMap::new());

fn describe(code: c_int) -> &'static CStr {
    let description = || {
        let text = CString::new(ErrorCode(code).description()).unwrap_or_default();
        &*Box::leak(text.into_boxed_c_str())
    };
    lock(&DESCRIPTIONS).entry(code).or_insert_with(description)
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
