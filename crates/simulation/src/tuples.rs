use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    tuple::{
        Kind, LastElement, OwnKinds, bytes, described, fixed, integer, of_integer, of_real,
        of_single, offsets, real, single, string, text, truncated_integer,
    },
};
use crustacean_exported::exported;

use crate::memory::{Collector, Items, flagged};

const DONE: i32 = ErrorCode::SUCCESS.0;
const REFUSED: i32 = ErrorCode::INVALID_TUPLE_TYPE.0;

fn give(collector: Collector<Items<u8>>, written: &[u8]) {
    collector.extend([Items::from(written)]);
}

fn placed<T>(place: &mut T, found: Option<T>) -> i32 {
    match found {
        Some(found) => {
            *place = found;
            DONE
        }
        None => REFUSED,
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tuple_offsets(
    packed: Items<u8>,
    excludes_incomplete: i32,
    includes_own_kinds: i32,
    collector: Collector<usize>,
) -> i32 {
    let last = flagged(excludes_incomplete, LastElement::Whole, LastElement::Kept);
    let own = flagged(includes_own_kinds, OwnKinds::Allowed, OwnKinds::Refused);
    match offsets(unsafe { packed.as_slice() }, last, own) {
        Some(offsets) => {
            collector.extend(offsets);
            DONE
        }
        None => REFUSED,
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_tuple_kind(code: u8, kind: &mut Kind) -> i32 {
    placed(kind, Kind::of(code))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tuple_write_string(
    content: Items<u8>,
    is_text: i32,
    collector: Collector<Items<u8>>,
) {
    let content = unsafe { content.as_slice() };
    let written = match is_text {
        0 => bytes(content),
        _ => string(content),
    };
    give(collector, &written);
}

#[exported]
pub extern "C-unwind" fn crustacean_tuple_write_integer(
    number: i64,
    collector: Collector<Items<u8>>,
) {
    give(collector, &of_integer(number));
}

#[exported]
pub extern "C-unwind" fn crustacean_tuple_write_float(
    number: f32,
    collector: Collector<Items<u8>>,
) {
    give(collector, &of_single(number));
}

#[exported]
pub extern "C-unwind" fn crustacean_tuple_write_double(
    number: f64,
    collector: Collector<Items<u8>>,
) {
    give(collector, &of_real(number));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tuple_read_string(
    element: Items<u8>,
    collector: Collector<Items<u8>>,
) -> i32 {
    match text(&unsafe { element.to_bytes() }) {
        Some(text) => {
            give(collector, &text);
            DONE
        }
        None => REFUSED,
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tuple_read_integer(
    element: Items<u8>,
    allows_incomplete: i32,
    number: &mut i64,
) -> i32 {
    let element = fixed(unsafe { element.as_slice() });
    let read = match allows_incomplete {
        0 => integer(element),
        _ => truncated_integer(element),
    };
    placed(number, read)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tuple_read_float(
    element: Items<u8>,
    number: &mut f32,
) -> i32 {
    placed(number, single(fixed(unsafe { element.as_slice() })))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tuple_read_double(
    element: Items<u8>,
    number: &mut f64,
) -> i32 {
    placed(number, real(fixed(unsafe { element.as_slice() })))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tuple_describe(
    packed: Items<u8>,
    collector: Collector<Items<u8>>,
) -> i32 {
    let packed: Bytes = unsafe { packed.to_bytes() };
    match described(&packed) {
        Ok(text) => {
            give(collector, text.as_bytes());
            DONE
        }
        Err(code) => code.0,
    }
}
