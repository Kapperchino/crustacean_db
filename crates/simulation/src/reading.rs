use crustacean_blob::{
    horizon::{Advance, Horizon, Retention},
    reading::{Catchup, Frontier, Source, Wait, buffered},
};
use crustacean_core::version::Version;
use crustacean_exported::exported;

use crate::memory::Items;

#[repr(C, packed)]
pub struct RawDelta {
    mutations: [usize; 2],
    version: i64,
    committed: i64,
}

#[repr(C)]
pub struct RawWindow {
    first: usize,
    end: usize,
}

#[exported]
pub extern "C-unwind" fn crustacean_read_source(
    read: i64,
    active_since: i64,
    first: i64,
) -> Source {
    Source::new(Version(read), Version(active_since), Version(first))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_read_buffered(
    deltas: Items<RawDelta>,
    since: i64,
    until: i64,
) -> RawWindow {
    let window = buffered(
        unsafe { deltas.as_slice() },
        |delta| Version(delta.version),
        Version(since),
        Version(until),
    );
    RawWindow {
        first: window.start,
        end: window.end,
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_catchup_new(read: i64) -> *mut Catchup {
    Box::into_raw(Box::new(Catchup::new(Version(read))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_catchup_drop(catchup: *mut Catchup) {
    drop(unsafe { Box::from_raw(catchup) });
}

#[exported]
pub extern "C-unwind" fn crustacean_catchup_next(
    catchup: &mut Catchup,
    frontier: &Frontier,
) -> Wait {
    catchup.next(frontier)
}

#[exported]
pub extern "C-unwind" fn crustacean_horizon_new(retention: Retention) -> *mut Horizon {
    Box::into_raw(Box::new(Horizon::new(retention)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_horizon_drop(horizon: *mut Horizon) {
    drop(unsafe { Box::from_raw(horizon) });
}

#[exported]
pub extern "C-unwind" fn crustacean_horizon_note(horizon: &mut Horizon, read: i64) -> Advance {
    horizon.note(Version(read))
}

#[exported]
pub extern "C-unwind" fn crustacean_horizon_covering(horizon: &Horizon, version: i64) -> i64 {
    horizon.covering(Version(version)).map_or(-1, |at| at.0)
}
