use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_exported::exported;
use crustacean_native_client::{
    chart::Direction,
    journey::Shard,
    streaming::{Arrival, Condition, Fragment, Parcel, Portion, RangeStream, stream_range},
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    correspondence::told,
    flow::{Outcome, RawCompletion, RawOperation, fetched, finished, started},
    host::FlowHost,
    memory::{Collector, Items, collected, flagged},
    status::asked,
};

type RawFragment = c_void;
type RawStream = c_void;

#[repr(C)]
struct RawParcel {
    from_start: i32,
    to_end: i32,
    has_boundary: i32,
    boundary: Items<u8>,
}

impl From<&Parcel> for RawParcel {
    fn from(parcel: &Parcel) -> Self {
        Self {
            from_start: parcel.from_start.into(),
            to_end: parcel.to_end.into(),
            has_boundary: parcel.through.is_some().into(),
            boundary: parcel.through.as_deref().unwrap_or_default().into(),
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_fragment_drop(fragment: *mut RawFragment);
    fn crustacean_fragment_locate(
        fragment: *mut RawFragment,
        begin: Items<u8>,
        end: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_fragment_prepare(
        fragment: *mut RawFragment,
        shard: usize,
        begin: Items<u8>,
        end: Items<u8>,
    ) -> Outcome;
    fn crustacean_fragment_begin(fragment: *mut RawFragment);
    fn crustacean_fragment_replicas(fragment: *mut RawFragment, failed: Collector<i32>);
    fn crustacean_fragment_await_replica(fragment: *mut RawFragment) -> *mut RawOperation;
    fn crustacean_fragment_replaced(fragment: *mut RawFragment) -> *mut RawOperation;
    fn crustacean_fragment_open(fragment: *mut RawFragment, replica: usize);
    fn crustacean_fragment_drained(fragment: *mut RawFragment) -> *mut RawOperation;
    fn crustacean_fragment_next(fragment: *mut RawFragment) -> *mut RawOperation;
    fn crustacean_fragment_count_reply(fragment: *mut RawFragment);
    fn crustacean_fragment_accept(
        fragment: *mut RawFragment,
        ended: i32,
        portion: Collector<Items<u8>>,
    );
    fn crustacean_fragment_send(fragment: *mut RawFragment, parcel: RawParcel);
    fn crustacean_fragment_finish(fragment: *mut RawFragment);
    fn crustacean_fragment_fail(fragment: *mut RawFragment, fault: Outcome);
    fn crustacean_fragment_tell_twin(fragment: *mut RawFragment, fault: Outcome);
    fn crustacean_fragment_forget(fragment: *mut RawFragment, begin: Items<u8>, end: Items<u8>);
    fn crustacean_fragment_wait_out(fragment: *mut RawFragment) -> *mut RawOperation;

    fn crustacean_range_stream_drop(stream: *mut RawStream);
    fn crustacean_range_stream_start(stream: *mut RawStream) -> *mut RawOperation;
    fn crustacean_range_stream_resolve(stream: *mut RawStream, end: i32) -> *mut RawOperation;
    fn crustacean_range_stream_claim(stream: *mut RawStream, begin: Items<u8>, end: Items<u8>);
    fn crustacean_range_stream_locate(stream: *mut RawStream, key: Items<u8>) -> *mut RawOperation;
    fn crustacean_range_stream_split(
        stream: *mut RawStream,
        begin: Items<u8>,
        end: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_range_stream_fragment(stream: *mut RawStream) -> *mut RawOperation;
    fn crustacean_range_stream_finish(stream: *mut RawStream) -> *mut RawOperation;
}

struct FragmentDesk(NonNull<RawFragment>);

impl Drop for FragmentDesk {
    fn drop(&mut self) {
        unsafe { crustacean_fragment_drop(self.0.as_ptr()) };
    }
}

#[derive(Clone)]
struct FlowFragment {
    host: FlowHost,
    desk: Rc<FragmentDesk>,
}

impl FlowFragment {
    fn received(raw: u64) -> Self {
        let raw = NonNull::new(raw as *mut RawFragment).expect("a fragment was created");
        Self {
            host: FlowHost { id: [0; 2] },
            desk: Rc::new(FragmentDesk(raw)),
        }
    }

    fn raw(&self) -> *mut RawFragment {
        self.desk.0.as_ptr()
    }
}

impl Hosted for FlowFragment {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }
}

fn condition(failed: i32) -> Condition {
    flagged(failed, Condition::Failed, Condition::Healthy)
}

impl Fragment for FlowFragment {
    fn locate(&self, Shard { begin, end }: &Shard) -> Operation<Vec<Shard>> {
        told(unsafe { crustacean_fragment_locate(self.raw(), begin[..].into(), end[..].into()) })
    }

    fn prepare(&self, shard: usize, Shard { begin, end }: &Shard) -> Result<(), Fault> {
        let (begin, end) = (begin[..].into(), end[..].into());
        unsafe { crustacean_fragment_prepare(self.raw(), shard, begin, end) }.finished()
    }

    fn begin(&self) {
        unsafe { crustacean_fragment_begin(self.raw()) };
    }

    fn replicas(&self) -> Vec<Condition> {
        let failed: Vec<i32> =
            collected(|failed| unsafe { crustacean_fragment_replicas(self.raw(), failed) });
        failed.into_iter().map(condition).collect()
    }

    fn await_replica(&self) -> Operation<()> {
        finished(unsafe { crustacean_fragment_await_replica(self.raw()) })
    }

    fn replaced(&self) -> Operation<()> {
        finished(unsafe { crustacean_fragment_replaced(self.raw()) })
    }

    fn open(&self, replica: usize) {
        unsafe { crustacean_fragment_open(self.raw(), replica) };
    }

    fn drained(&self) -> Operation<()> {
        finished(unsafe { crustacean_fragment_drained(self.raw()) })
    }

    fn next(&self) -> Operation<()> {
        finished(unsafe { crustacean_fragment_next(self.raw()) })
    }

    fn count_reply(&self) {
        unsafe { crustacean_fragment_count_reply(self.raw()) };
    }

    fn accept(&self, arrival: Arrival) -> Portion {
        let ended = (arrival == Arrival::End).into();
        let portions: Vec<PortionText> =
            collected(|portion| unsafe { crustacean_fragment_accept(self.raw(), ended, portion) });
        let mut portions = portions.into_iter().map(|PortionText(portion)| portion);
        portions.next().expect("a reply has a portion")
    }

    fn send(&self, parcel: &Parcel) {
        unsafe { crustacean_fragment_send(self.raw(), parcel.into()) };
    }

    fn finish(&self) {
        unsafe { crustacean_fragment_finish(self.raw()) };
    }

    fn fail(&self, fault: Fault) {
        unsafe { crustacean_fragment_fail(self.raw(), fault.into()) };
    }

    fn tell_twin(&self, fault: Fault) {
        unsafe { crustacean_fragment_tell_twin(self.raw(), fault.into()) };
    }

    fn forget(&self, Shard { begin, end }: &Shard) {
        unsafe { crustacean_fragment_forget(self.raw(), begin[..].into(), end[..].into()) };
    }

    fn wait_out(&self) -> Operation<()> {
        finished(unsafe { crustacean_fragment_wait_out(self.raw()) })
    }
}

struct PortionText(Portion);

impl From<Items<u8>> for PortionText {
    fn from(text: Items<u8>) -> Self {
        Self(unsafe { asked(&text) })
    }
}

struct StreamDesk(NonNull<RawStream>);

impl Drop for StreamDesk {
    fn drop(&mut self) {
        unsafe { crustacean_range_stream_drop(self.0.as_ptr()) };
    }
}

#[derive(Clone)]
struct FlowRangeStream {
    host: FlowHost,
    desk: Rc<StreamDesk>,
}

impl FlowRangeStream {
    fn raw(&self) -> *mut RawStream {
        self.desk.0.as_ptr()
    }

    fn resolve(&self, end: i32) -> Operation<Bytes> {
        fetched(unsafe { crustacean_range_stream_resolve(self.raw(), end) })
            .map_ok(Bytes::from)
            .boxed_local()
    }
}

impl Hosted for FlowRangeStream {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }
}

impl RangeStream for FlowRangeStream {
    type Fragment = FlowFragment;

    fn start(&self) -> Operation<()> {
        finished(unsafe { crustacean_range_stream_start(self.raw()) })
    }

    fn resolve_begin(&self) -> Operation<Bytes> {
        self.resolve(0)
    }

    fn resolve_end(&self) -> Operation<Bytes> {
        self.resolve(1)
    }

    fn claim(&self, begin: &Bytes, end: &Bytes) {
        unsafe { crustacean_range_stream_claim(self.raw(), begin[..].into(), end[..].into()) };
    }

    fn locate(&self, key: &Bytes) -> Operation<Shard> {
        told(unsafe { crustacean_range_stream_locate(self.raw(), key[..].into()) })
    }

    fn split(&self, Shard { begin, end }: &Shard) -> Operation<Vec<Bytes>> {
        told(unsafe { crustacean_range_stream_split(self.raw(), begin[..].into(), end[..].into()) })
    }

    fn fragment(&self) -> Operation<FlowFragment> {
        started(unsafe { crustacean_range_stream_fragment(self.raw()) })
            .map_ok(FlowFragment::received)
            .boxed_local()
    }

    fn finish(&self) -> Operation<()> {
        finished(unsafe { crustacean_range_stream_finish(self.raw()) })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_range_stream_range(
    desk: *mut RawStream,
    reverse: i32,
    completion: RawCompletion,
) -> u64 {
    let desk = NonNull::new(desk).expect("a range stream is given");
    let stream = FlowRangeStream {
        host: FlowHost { id: [0; 2] },
        desk: Rc::new(StreamDesk(desk)),
    };
    let direction = flagged(reverse, Direction::Backward, Direction::Forward);
    completion.run(stream_range(stream, direction))
}
