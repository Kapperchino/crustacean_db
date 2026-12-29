use std::ptr::NonNull;

use crustacean_core::key::KeyRange;
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage_server::{
    range_reading::{
        Coverage, Extent, GranuleReading, Method, RangeReading, read_granules, read_range,
    },
    slow_fetch::{SlowFetch, warn_of_slow_fetch},
};
use futures::TryFutureExt;

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Span, flagged},
};

#[repr(C)]
pub struct RawReading {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawGranules {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawShard {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawSlowFetch {
    phase: i32,
    range: Span,
}

unsafe extern "C-unwind" {
    fn crustacean_range_reading_drop(source: *mut RawReading);
    fn crustacean_range_reading_streams(source: *mut RawReading) -> i32;
    fn crustacean_range_reading_stream(source: *mut RawReading) -> *mut RawOperation;
    fn crustacean_range_reading_read(source: *mut RawReading) -> *mut RawOperation;
    fn crustacean_range_reading_send(source: *mut RawReading) -> i32;
    fn crustacean_range_reading_finish(source: *mut RawReading);
    fn crustacean_range_reading_fail(source: *mut RawReading, fault: Outcome);
    fn crustacean_granule_reading_drop(source: *mut RawGranules);
    fn crustacean_granule_reading_list(source: *mut RawGranules) -> *mut RawOperation;
    fn crustacean_granule_reading_listed(source: *mut RawGranules) -> usize;
    fn crustacean_granule_reading_recover(
        source: *mut RawGranules,
        fault: Outcome,
    ) -> *mut RawOperation;
    fn crustacean_granule_reading_covers(source: *mut RawGranules) -> i32;
    fn crustacean_granule_reading_read(
        source: *mut RawGranules,
        granule: usize,
    ) -> *mut RawOperation;
    fn crustacean_granule_reading_send(
        source: *mut RawGranules,
        granule: usize,
        is_part: i32,
    ) -> Outcome;
    fn crustacean_granule_reading_finish(source: *mut RawGranules);
    fn crustacean_granule_reading_fail(source: *mut RawGranules, fault: Outcome);
    fn crustacean_slow_fetch_describe(shard: *mut RawShard) -> RawSlowFetch;
    fn crustacean_slow_fetch_too_long() -> f64;
}

struct FlowReading(NonNull<RawReading>);

impl FlowReading {
    fn raw(&self) -> *mut RawReading {
        self.0.as_ptr()
    }
}

impl Drop for FlowReading {
    fn drop(&mut self) {
        unsafe { crustacean_range_reading_drop(self.raw()) };
    }
}

impl RangeReading for FlowReading {
    fn method(&self) -> Method {
        let streams = unsafe { crustacean_range_reading_streams(self.raw()) };
        flagged(streams, Method::Streamed, Method::Paged)
    }
    fn stream(&self) -> Operation<()> {
        finished(unsafe { crustacean_range_reading_stream(self.raw()) })
    }
    fn read(&self) -> Operation<()> {
        finished(unsafe { crustacean_range_reading_read(self.raw()) })
    }
    fn send(&self) -> Extent {
        let is_part = unsafe { crustacean_range_reading_send(self.raw()) };
        flagged(is_part, Extent::Part, Extent::Rest)
    }
    fn finish(&self) {
        unsafe { crustacean_range_reading_finish(self.raw()) };
    }
    fn fail(&self, fault: &Fault) {
        unsafe { crustacean_range_reading_fail(self.raw(), Outcome::from(*fault)) };
    }
}

struct FlowGranules(NonNull<RawGranules>);

impl FlowGranules {
    fn raw(&self) -> *mut RawGranules {
        self.0.as_ptr()
    }
}

impl Drop for FlowGranules {
    fn drop(&mut self) {
        unsafe { crustacean_granule_reading_drop(self.raw()) };
    }
}

impl GranuleReading for FlowGranules {
    fn list(&self) -> Operation<()> {
        finished(unsafe { crustacean_granule_reading_list(self.raw()) })
    }
    fn listed(&self) -> usize {
        unsafe { crustacean_granule_reading_listed(self.raw()) }
    }
    fn recover(&self, fault: &Fault) -> Operation<()> {
        finished(unsafe { crustacean_granule_reading_recover(self.raw(), Outcome::from(*fault)) })
    }
    fn coverage(&self) -> Coverage {
        let covers = unsafe { crustacean_granule_reading_covers(self.raw()) };
        flagged(covers, Coverage::Everything, Coverage::Gaps)
    }
    fn read(&self, granule: usize) -> Operation<()> {
        finished(unsafe { crustacean_granule_reading_read(self.raw(), granule) })
    }
    fn send(&self, granule: usize, extent: Extent) -> Result<(), Fault> {
        let is_part = i32::from(extent == Extent::Part);
        unsafe { crustacean_granule_reading_send(self.raw(), granule, is_part) }.finished()
    }
    fn finish(&self) {
        unsafe { crustacean_granule_reading_finish(self.raw()) };
    }
    fn fail(&self, fault: &Fault) {
        unsafe { crustacean_granule_reading_fail(self.raw(), Outcome::from(*fault)) };
    }
}

struct FlowSlowFetch {
    shard: NonNull<RawShard>,
    host: FlowHost,
}

impl FlowSlowFetch {
    fn described(&self) -> RawSlowFetch {
        unsafe { crustacean_slow_fetch_describe(self.shard.as_ptr()) }
    }
}

impl SlowFetch for FlowSlowFetch {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }
    fn too_long(&self) -> f64 {
        unsafe { crustacean_slow_fetch_too_long() }
    }
    fn phase(&self) -> i32 {
        self.described().phase
    }
    fn range(&self) -> KeyRange {
        unsafe { self.described().range.to_range() }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_range_reading_run(
    source: NonNull<RawReading>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(read_range(FlowReading(source)))
}

#[exported]
pub extern "C-unwind" fn crustacean_granule_reading_run(
    source: NonNull<RawGranules>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(read_granules(FlowGranules(source)))
}

#[exported]
pub extern "C-unwind" fn crustacean_slow_fetch_run(
    shard: NonNull<RawShard>,
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost { id: [0; 2] };
    let warning = warn_of_slow_fetch(FlowSlowFetch { shard, host });
    completion.run::<()>(warning.map_ok(|never| match never {}))
}
