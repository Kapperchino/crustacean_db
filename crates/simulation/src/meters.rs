use crustacean_exported::exported;
use std::ffi::c_void;

use crustacean_runtime::host::Host;
use crustacean_storage_server::{
    division::{self, Division, Tail, WriteSplits},
    load::Load,
    meters::{Measured, Meters, Scales},
    sample::{Choice, Removed, Sampling},
};

use crate::{
    flow::Outcome,
    host::FlowHost,
    memory::{Items, Span},
    priorities,
};

#[repr(C)]
pub struct RawWeight {
    probability: f64,
    amount: i64,
    sampled: u32,
}

#[repr(C)]
pub struct RawPrevious {
    amount: i64,
    known: u32,
}

#[repr(C)]
pub struct RawExpired {
    context: *mut c_void,
    receive: extern "C-unwind" fn(*mut c_void, Items<u8>, Load),
}

#[repr(C)]
pub struct RawHot {
    range: Span,
    bytes: i64,
    read: f64,
    reads: f64,
}

#[repr(C)]
pub struct RawDivision {
    range: Span,
    limits: Load,
    used: Load,
    estimated: Load,
    unlimited: i64,
    least_bytes: i64,
    least_written: i64,
    jitter: f64,
    most_splits: usize,
    longest_key: usize,
    split_by_writes: u32,
    last_shard: u32,
}

#[repr(C)]
pub struct RawSplits {
    used: Load,
    more: u32,
}

#[repr(C)]
pub struct RawKeys {
    context: *mut c_void,
    receive: extern "C-unwind" fn(*mut c_void, Items<u8>),
}

fn roll() -> f64 {
    FlowHost { id: [0, 0] }.uniform()
}

#[exported]
pub extern "C-unwind" fn crustacean_meters_open(scales: Scales) -> *mut Meters {
    priorities::settle();
    Box::into_raw(Box::new(Meters::new(scales)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_meters_close(meters: *mut Meters) {
    drop(unsafe { Box::from_raw(meters) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_weigh(
    sampling: Sampling,
    key: Items<u8>,
    size: i64,
) -> RawWeight {
    let weight = sampling.weigh(unsafe { key.as_slice() }, size);
    RawWeight {
        probability: weight.probability,
        amount: weight.amount,
        sampled: u32::from(weight.choice == Choice::Sampled),
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_meters_sample(
    meters: &mut Meters,
    key: Items<u8>,
    weight: RawWeight,
) -> RawPrevious {
    let amount = Some(weight.amount).filter(|_| weight.sampled != 0);
    let previous = meters.bytes.replace(unsafe { key.as_slice() }, amount);
    RawPrevious {
        amount: previous.unwrap_or(0),
        known: u32::from(previous.is_some()),
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_meters_restore(
    meters: &mut Meters,
    key: Items<u8>,
    amount: i64,
) {
    meters.bytes.restore(unsafe { key.as_slice() }, amount);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_meters_forget(
    meters: &mut Meters,
    span: Span,
) -> *mut Removed {
    let removed = meters.bytes.remove_range(&unsafe { span.to_range() });
    Box::into_raw(Box::new(removed))
}

#[exported]
pub extern "C-unwind" fn crustacean_removed_release(removed: &mut Removed, most: usize) -> usize {
    removed.release(most)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_removed_close(removed: *mut Removed) {
    drop(unsafe { Box::from_raw(removed) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_meters_bytes(meters: &Meters, span: Span) -> i64 {
    let (begin, end) = unsafe { (span.begin.as_slice(), span.end.as_slice()) };
    meters.bytes.estimate(begin, end)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_meters_load(meters: &Meters, span: Span) -> Load {
    let (begin, end) = unsafe { (span.begin.as_slice(), span.end.as_slice()) };
    meters.load(begin, end)
}

#[exported]
pub extern "C-unwind" fn crustacean_meters_reads_waiting(meters: &Meters) -> usize {
    meters.read.waiting()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_meters_record(
    meters: &mut Meters,
    key: Items<u8>,
    load: Load,
    now: f64,
) -> Load {
    meters.record(unsafe { key.as_slice() }, load, now, roll)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_meters_expire(
    meters: *mut Meters,
    now: f64,
    expired: RawExpired,
) {
    while let Some(next) = unsafe { &mut *meters }.expire_next(now) {
        (expired.receive)(expired.context, Items::from(next.key.as_ref()), next.change);
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_meters_split(
    meters: &Meters,
    division: RawDivision,
    keys: RawKeys,
    splits: &mut RawSplits,
) -> Outcome {
    let split = Division {
        range: unsafe { division.range.to_range() },
        limits: division.limits,
        unlimited: division.unlimited,
        used: division.used,
        estimated: division.estimated,
        least_bytes: division.least_bytes,
        write_splits: match division.split_by_writes {
            0 => WriteSplits::Never,
            _ => WriteSplits::From(division.least_written),
        },
        tail: match division.last_shard {
            0 => Tail::MoreShards,
            _ => Tail::LastShard,
        },
        jitter: division.jitter,
        most_splits: division.most_splits,
        longest_key: division.longest_key,
    }
    .split(meters, roll);
    Outcome::from(split.map(
        |division::Splits {
             keys: found,
             outcome,
         }| {
            found
                .iter()
                .for_each(|key| (keys.receive)(keys.context, Items::from(key.as_ref())));
            *splits = match outcome {
                division::Outcome::Complete(used) => RawSplits { used, more: 0 },
                division::Outcome::More => RawSplits {
                    used: Load::default(),
                    more: 1,
                },
            };
        },
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_meters_split_points(
    meters: &Meters,
    span: Span,
    chunk: i64,
    keys: RawKeys,
) {
    meters
        .bytes
        .split_points(&unsafe { span.to_range() }, chunk)
        .iter()
        .for_each(|key| (keys.receive)(keys.context, Items::from(key.as_ref())));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_meters_hot_ranges(
    meters: &Meters,
    span: Span,
    chunks: i32,
    measured: u8,
    context: *mut c_void,
    receive: extern "C-unwind" fn(*mut c_void, RawHot),
) {
    let measured = match measured {
        0 => Measured::Bytes,
        1 => Measured::Read,
        2 => Measured::Reads,
        other => unreachable!("split type {other}"),
    };
    meters
        .hot_ranges(&unsafe { span.to_range() }, chunks, measured)
        .iter()
        .for_each(|hot| {
            receive(
                context,
                RawHot {
                    range: Span {
                        begin: Items::from(hot.begin.as_ref()),
                        end: Items::from(hot.end.as_ref()),
                    },
                    bytes: hot.bytes,
                    read: hot.read,
                    reads: hot.reads,
                },
            );
        });
}
