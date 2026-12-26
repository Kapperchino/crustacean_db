use bytes::Bytes;
use crustacean_core::{error::ErrorCode, metrics::Metrics};
use crustacean_exported::exported;
use crustacean_native_client::{
    exclusion::{Coordinator, ExclusionCheck},
    splits::{Chunk, Fairness, MeasureTrouble, Splits, joined},
};

use crate::memory::{Collector, Items};

type Receiver = Collector<Items<u8>>;

fn copied(keys: &Items<Items<u8>>) -> Vec<Bytes> {
    unsafe { keys.as_slice() }
        .iter()
        .map(|key| Bytes::copy_from_slice(unsafe { key.as_slice() }))
        .collect()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_splits_after(
    last: Items<u8>,
    used: Metrics,
) -> *mut Splits {
    let last = Bytes::copy_from_slice(unsafe { last.as_slice() });
    Box::into_raw(Box::new(Splits::after(last, used)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_splits_starting_at(begin: Items<u8>) -> *mut Splits {
    let begin = Bytes::copy_from_slice(unsafe { begin.as_slice() });
    Box::into_raw(Box::new(Splits::starting_at(begin)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_splits_close(splits: *mut Splits) {
    drop(unsafe { Box::from_raw(splits) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_splits_take(
    splits: &mut Splits,
    points: Items<Items<u8>>,
    used: Metrics,
) -> i32 {
    splits
        .take(copied(&points), used)
        .map_or_else(|code| code.0, |()| ErrorCode::SUCCESS.0)
}

#[exported]
pub extern "C-unwind" fn crustacean_splits_drop_small_end(
    splits: &mut Splits,
    limit: Metrics,
    share: f64,
) {
    splits.drop_small_end(Fairness { limit, share });
}

#[exported]
pub extern "C-unwind" fn crustacean_splits_used(splits: &Splits) -> Metrics {
    splits.used()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_splits_last(splits: &Splits, receiver: Receiver) {
    receiver.extend([Items::from(splits.last().as_ref())]);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_splits_points(splits: &Splits, receiver: Receiver) {
    receiver.extend(splits.points().iter().map(|key| Items::from(key.as_ref())));
}

#[repr(C)]
pub struct RawChunk {
    begin: Items<u8>,
    points: Items<Items<u8>>,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_splits_join(
    begin: Items<u8>,
    end: Items<u8>,
    chunks: Items<RawChunk>,
    receiver: Receiver,
) {
    let key = |key: &Items<u8>| Bytes::copy_from_slice(unsafe { key.as_slice() });
    let chunks = unsafe { chunks.as_slice() }
        .iter()
        .map(|chunk| Chunk {
            begin: key(&chunk.begin),
            points: copied(&chunk.points),
        })
        .collect();
    let points = joined(key(&begin), key(&end), chunks);
    receiver.extend(points.iter().map(|key| Items::from(key.as_ref())));
}

#[exported]
pub extern "C-unwind" fn crustacean_measure_trouble(code: i32) -> i32 {
    match MeasureTrouble::from(ErrorCode(code)) {
        MeasureTrouble::Moved => 0,
        MeasureTrouble::Early => 1,
        MeasureTrouble::Fatal => 2,
    }
}

#[repr(C)]
pub struct RawExclusionCheck {
    tolerance: i32,
    excluded: i32,
    safe: i32,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_exclusion_check(
    coordinators: Items<i32>,
) -> RawExclusionCheck {
    let coordinators: Vec<Coordinator> = unsafe { coordinators.as_slice() }
        .iter()
        .map(|kind| match kind {
            0 => Coordinator::Kept,
            1 => Coordinator::Excluded,
            _ => Coordinator::Unreachable,
        })
        .collect();
    let check = ExclusionCheck::of(&coordinators);
    RawExclusionCheck {
        tolerance: check.tolerance,
        excluded: check.excluded,
        safe: i32::from(check.is_safe()),
    }
}
