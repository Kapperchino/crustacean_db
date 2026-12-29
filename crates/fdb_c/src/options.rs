use std::{ffi::c_int, ops::RangeInclusive};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_native_client::wishes::Parameter;

use crate::{
    external::{self, Setting as ClientSetting},
    network,
    trace::{self, Setting as TraceSetting},
};

pub const EXTERNAL_CLIENT: c_int = 1_001;
const TRANSPORT_ID: c_int = 1_002;
const MAX_CLIENT_THREADS: i64 = 1_024;
const LARGEST_NUMBER: i64 = i32::MAX as i64;

pub const DATABASE_OPTIONS: &[c_int] = &[
    10, 20, 21, 22, 26, 27, 405, 500, 501, 502, 503, 504, 505, 506, 700, 701, 702, 800, 900,
];

pub const TRANSACTION_OPTIONS: &[c_int] = &[
    10, 20, 21, 23, 30, 40, 50, 51, 52, 110, 120, 130, 200, 201, 300, 301, 302, 303, 304, 400, 401,
    402, 403, 404, 405, 406, 500, 501, 502, 503, 504, 505, 507, 508, 509, 510, 511, 600, 601, 700,
    701, 702, 710, 711, 712, 713, 714, 800, 801, 900, 1000, 1100, 1101, 1102, 2000,
];

pub fn known(options: &[c_int], code: c_int) -> Result<(), ErrorCode> {
    let is_known = options.contains(&code);
    is_known.then_some(()).ok_or(ErrorCode::INVALID_OPTION)
}

fn integer(value: &Bytes, allowed: RangeInclusive<i64>) -> Result<i64, ErrorCode> {
    let number = Parameter(Some(value)).number(allowed);
    number.map_err(ErrorCode::from)
}

fn transport_id(value: &Bytes) -> Result<u64, ErrorCode> {
    std::str::from_utf8(value)
        .ok()
        .and_then(|digits| digits.parse().ok())
        .ok_or(ErrorCode::INVALID_OPTION_VALUE)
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

fn note(setting: TraceSetting) -> Result<(), ErrorCode> {
    trace::configure(setting);
    Ok(())
}

fn shared(code: c_int, value: &Bytes) -> Result<(), ErrorCode> {
    match code {
        30 => note(TraceSetting::Directory(value.clone())),
        31 => integer(value, -1..=LARGEST_NUMBER)
            .and_then(|bytes| note(TraceSetting::RollBytes(bytes))),
        32 => integer(value, -1..=LARGEST_NUMBER)
            .and_then(|bytes| note(TraceSetting::MostBytes(bytes))),
        33 => note(TraceSetting::LogGroup(value.clone())),
        34 => trace::format(value).and_then(note),
        35 => [b"now".as_slice(), b"realtime"]
            .contains(&value.as_ref())
            .then_some(())
            .ok_or(ErrorCode::INVALID_OPTION_VALUE),
        36 => trace::identifier(value).and_then(note),
        39 => note(TraceSetting::PartialSuffix(value.clone())),
        TRANSPORT_ID => transport_id(value).map(drop),
        50 | 51 | 82 | 83 => integer(value, 0..=LARGEST_NUMBER).map(|_| ()),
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
