use std::ffi::{CStr, c_char, c_int};

use bytes::Bytes;
use crustacean_client::attempt::Isolation;
use crustacean_core::{
    error::ErrorCode,
    protocol::Direction,
    selector::{Anchor, KeySelector},
};

pub unsafe fn bytes(data: *const u8, len: c_int) -> Bytes {
    match (data.is_null(), usize::try_from(len)) {
        (false, Ok(len)) => {
            Bytes::copy_from_slice(unsafe { std::slice::from_raw_parts(data, len) })
        }
        _ => Bytes::new(),
    }
}

pub unsafe fn text(pointer: *const c_char) -> Option<String> {
    (!pointer.is_null())
        .then(|| unsafe { CStr::from_ptr(pointer) })
        .map(|text| text.to_string_lossy().into_owned())
        .filter(|text| !text.is_empty())
}

pub unsafe fn selector(data: *const u8, len: c_int, or_equal: c_int, offset: c_int) -> KeySelector {
    KeySelector {
        key: unsafe { bytes(data, len) },
        anchor: match or_equal {
            0 => Anchor::BeforeKey,
            _ => Anchor::AfterKey,
        },
        offset,
    }
}

pub fn isolation(snapshot: c_int) -> Isolation {
    match snapshot {
        0 => Isolation::Serializable,
        _ => Isolation::Snapshot,
    }
}

pub fn direction(reverse: c_int) -> Direction {
    match reverse {
        0 => Direction::Forward,
        _ => Direction::Reverse,
    }
}

pub fn status(outcome: Result<(), ErrorCode>) -> c_int {
    outcome.map_or_else(|error| error.0, |_| 0)
}
