use std::{
    ffi::c_int,
    ops::{Bound, RangeBounds},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use crustacean_client::{
    attempt::Attempt,
    database::Database,
    options::{Adjustment, RetryLimit, Setting, SizeLimit, SystemKeys},
};
use crustacean_core::error::ErrorCode;

use crate::{
    external::{self, Setting as ClientSetting},
    network::{self, ClientMode, api_version},
    trace::{self, Setting as TraceSetting},
};

const MAX_IDENTIFIER: usize = 100;
const SPAN_LENGTH: usize = 33;
const SHARED_READ_VERSION_CACHE: c_int = 720;
pub const EXTERNAL_CLIENT: c_int = 1_001;
const TRANSPORT_ID: c_int = 1_002;
const MAX_WATCHES: i64 = 1_000_000;
const MAX_CLIENT_THREADS: i64 = 1_024;

type Recognised = Option<Result<Setting, ErrorCode>>;

fn integer(value: &Bytes, allowed: impl RangeBounds<i64>) -> Result<i64, ErrorCode> {
    value
        .as_ref()
        .try_into()
        .ok()
        .map(i64::from_le_bytes)
        .filter(|number| allowed.contains(number))
        .ok_or(ErrorCode::INVALID_OPTION_VALUE)
}

fn transport_id(value: &Bytes) -> Result<u64, ErrorCode> {
    std::str::from_utf8(value)
        .ok()
        .and_then(|digits| digits.parse().ok())
        .ok_or(ErrorCode::INVALID_OPTION_VALUE)
}

fn milliseconds(value: &Bytes) -> Result<Duration, ErrorCode> {
    integer(value, 0..=i64::from(i32::MAX)).map(|number| Duration::from_millis(number as u64))
}

fn flag(setting: Setting, value: &Bytes) -> Result<Setting, ErrorCode> {
    value
        .is_empty()
        .then_some(setting)
        .ok_or(ErrorCode::INVALID_OPTION_VALUE)
}

fn sized(
    setting: Setting,
    value: &Bytes,
    allowed: impl RangeBounds<usize>,
    otherwise: ErrorCode,
) -> Result<Setting, ErrorCode> {
    allowed
        .contains(&value.len())
        .then_some(setting)
        .ok_or(otherwise)
}

fn transaction_setting(code: c_int, value: &Bytes) -> Recognised {
    let malformed = ErrorCode::INVALID_OPTION_VALUE;
    match code {
        500 => {
            Some(milliseconds(value).map(|timeout| {
                Setting::Timeout(Some(timeout).filter(|timeout| !timeout.is_zero()))
            }))
        }
        501 => Some(
            integer(value, (Bound::Unbounded, Bound::<i64>::Unbounded))
                .and_then(RetryLimit::try_from)
                .map(Setting::RetryLimit),
        ),
        502 => Some(milliseconds(value).map(Setting::MaxRetryDelay)),
        503 => Some(
            integer(value, (Bound::Unbounded, Bound::<i64>::Unbounded))
                .and_then(SizeLimit::try_from)
                .map(Setting::SizeLimit),
        ),
        405 => Some(
            integer(value, -1..=i64::from(i32::MAX))
                .ok()
                .filter(|length| *length != 0)
                .map(|_| Setting::WithoutEffect)
                .ok_or(malformed),
        ),
        402 | 403 => Some(sized(
            Setting::LogIdentifier(value.clone()),
            value,
            1..=MAX_IDENTIFIER,
            malformed,
        )),
        504 => Some(sized(
            Setting::WithoutEffect,
            value,
            16..=255,
            ErrorCode::INVALID_OPTION,
        )),
        900 => Some(sized(
            Setting::WithoutEffect,
            value,
            SPAN_LENGTH..=SPAN_LENGTH,
            malformed,
        )),
        800 | 801 => Some(Ok(Setting::Tag(value.clone()))),
        2000 => Some(Ok(Setting::AuthorizationToken)),
        21 | 110 | 120 | 130 | 304 | 401 | 507..=511 => Some(Ok(Setting::WithoutEffect)),
        1101 => Some(match (api_version(), network::client_mode()) {
            (SHARED_READ_VERSION_CACHE.., ClientMode::Direct) => Err(ErrorCode::INVALID_OPTION),
            _ => flag(Setting::WithoutEffect, value),
        }),
        _ => transaction_flag(code).map(|setting| flag(setting, value)),
    }
}

fn transaction_flag(code: c_int) -> Option<Setting> {
    match code {
        10 | 20 | 40 | 50 | 52 | 200 | 201 | 300 | 400 | 406 | 505 | 700 | 702 | 710 | 1000
        | 1102 => Some(Setting::WithoutEffect),
        23 => Some(Setting::AddressesWithPort),
        30 => Some(Setting::NextWriteExempt),
        51 => Some(Setting::OwnWritesHidden),
        301 => Some(Setting::SystemKeys(SystemKeys::Writable)),
        302 => Some(Setting::SystemKeys(SystemKeys::Readable)),
        303 => Some(Setting::RawAccess),
        404 => Some(Setting::LogTransaction),
        600 => Some(Setting::SnapshotVisibility(Adjustment::Raise)),
        601 => Some(Setting::SnapshotVisibility(Adjustment::Lower)),
        701 => Some(Setting::CommitProtectionDisabled),
        711 => Some(Setting::ProvisionalProxies),
        712 => Some(Setting::ConflictReportsKept),
        713 => Some(Setting::SpecialScopeRelaxed),
        714 => Some(Setting::SpecialWritesEnabled),
        1100 => Some(Setting::UnreadableKeysBypassed),
        _ => None,
    }
}

pub fn transaction(attempt: &Arc<Attempt>, code: c_int, value: &Bytes) -> Result<(), ErrorCode> {
    transaction_setting(code, value)
        .map(|setting| attempt.configure(setting))
        .ok_or(ErrorCode::INVALID_OPTION)
}

fn default_for(code: c_int) -> Option<c_int> {
    match code {
        405 | 500..=503 | 701 => Some(code),
        504 => Some(20),
        505 => Some(23),
        506 => Some(505),
        700 => Some(1100),
        702 => Some(712),
        _ => None,
    }
}

pub fn database(database: &Database, code: c_int, value: &Bytes) -> Result<(), ErrorCode> {
    let default = default_for(code)
        .and_then(|code| transaction_setting(code, value).map(|setting| (code, setting)));
    match (default, code) {
        (Some((code, setting)), _) => {
            database.set_default(code, setting);
            Ok(())
        }
        (None, 10 | 20 | 26 | 27 | 900) => {
            database.defer(adjust(database, code, value));
            Ok(())
        }
        (None, 21 | 22 | 800) => Ok(()),
        _ => Err(ErrorCode::INVALID_OPTION),
    }
}

fn adjust(database: &Database, code: c_int, value: &Bytes) -> Result<(), ErrorCode> {
    let visibility = |adjustment| {
        flag(Setting::WithoutEffect, value).map(|_| database.adjust_snapshot_visibility(adjustment))
    };
    match code {
        20 => integer(value, 0..=MAX_WATCHES).map(|limit| database.set_max_watches(limit as usize)),
        26 => visibility(Adjustment::Raise),
        27 => visibility(Adjustment::Lower),
        _ => integer(value, 0..=i64::from(i32::MAX)).map(|_| ()),
    }
}

pub fn network(code: c_int, value: &Bytes) -> Result<(), ErrorCode> {
    match code {
        62 => external::configure(ClientSetting::Library(value.clone())),
        63 => external::configure(ClientSetting::Directory(value.clone())),
        64 => external::configure(ClientSetting::DisableLocalClient),
        65 => integer(value, 1..=MAX_CLIENT_THREADS)
            .and_then(|threads| external::configure(ClientSetting::ThreadsPerVersion(threads))),
        66 => Err(ErrorCode::UNSUPPORTED_OPERATION),
        67 => external::configure(ClientSetting::RetainCopies),
        60 | 61 | 68 | 69 => Ok(()),
        72 | EXTERNAL_CLIENT => network::serve_multiple_versions(),
        _ => shared(code, value).and_then(|_| external::forward(code, value.clone())),
    }
}

fn shared(code: c_int, value: &Bytes) -> Result<(), ErrorCode> {
    match code {
        30 => trace::configure(Ok(TraceSetting::Directory(value.clone()))),
        33 => trace::configure(Ok(TraceSetting::LogGroup(value.clone()))),
        34 => trace::configure(value.as_ref().try_into().map(TraceSetting::Format)),
        35 => [b"now".as_slice(), b"realtime"]
            .contains(&value.as_ref())
            .then_some(())
            .ok_or(ErrorCode::INVALID_OPTION_VALUE),
        36 => trace::configure(value.as_ref().try_into().map(TraceSetting::Identifier)),
        39 => trace::configure(Ok(TraceSetting::PartialSuffix(value.clone()))),
        31 | 32 | 50 | 51 | 82 | 83 => integer(value, 0..=i64::from(i32::MAX)).map(|_| ()),
        TRANSPORT_ID => transport_id(value).map(|_| ()),
        10 | 20 | 37 | 38 | 40..=43 | 45..=49 | 52..=54 | 70 | 71 | 80 | 81 | 90 | 91 | 1000 => {
            Ok(())
        }
        _ => Err(ErrorCode::INVALID_OPTION),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn given(id: &'static str) -> Result<(), ErrorCode> {
        shared(TRANSPORT_ID, &Bytes::from_static(id.as_bytes()))
    }

    #[test]
    fn a_transport_id_is_given_as_a_decimal_text_of_64_bits() {
        for id in ["2", "1072365447516824549", "18446744073709551615"] {
            assert_eq!(given(id), Ok(()));
        }
        for id in ["", "-1", "18446744073709551616", "transport"] {
            assert_eq!(given(id), Err(ErrorCode::INVALID_OPTION_VALUE));
        }
    }
}
