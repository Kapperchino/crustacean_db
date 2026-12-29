use std::ffi::c_void;

use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_native_client::feed::{
    cache::{Cached, Reading, Recording},
    check::{FeedCheck, Side},
    cursor::{Cursor, Reply},
    gathering::{Content, Gathering, gather},
    merge::Round,
    part::{Arrival, Head, Part, follow_part},
    reader::{Page, Reader, Sent, Shipment, Store, Supply, read_feed},
    twin::{Difference, TwinFeed, compare_feeds},
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    desk::{RawDesk, Seat},
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::{Items, flagged},
    native_feed::RawCached,
};

#[repr(C)]
pub struct RawArrival {
    batches: usize,
    first_mutations: usize,
    first: Version,
    last: Version,
    least_of_server: Version,
    is_latest: i32,
}

#[repr(C)]
pub struct RawReading {
    original_begin: Version,
    begin: Version,
    end: Version,
}

#[repr(C)]
pub struct RawPage {
    rows: usize,
    supply: Supply,
}

#[repr(C)]
pub struct RawShipment {
    sent: Sent,
    supply: Supply,
}

unsafe extern "C-unwind" {
    fn crustacean_feed_part_drop(desk: *mut RawDesk);
    fn crustacean_feed_part_hear(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_part_arrival(desk: *mut RawDesk) -> RawArrival;
    fn crustacean_feed_part_adopt(desk: *mut RawDesk);
    fn crustacean_feed_part_is_quiet(desk: *mut RawDesk) -> i32;
    fn crustacean_feed_part_is_consumed(desk: *mut RawDesk) -> i32;
    fn crustacean_feed_part_consumed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_part_wish(desk: *mut RawDesk, version: Version);
    fn crustacean_feed_part_batch(desk: *mut RawDesk, position: usize) -> Head;
    fn crustacean_feed_part_pass_on(desk: *mut RawDesk, position: usize);
    fn crustacean_feed_part_pass_empty(desk: *mut RawDesk) -> Version;
    fn crustacean_feed_part_end(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_feed_part_is_current(desk: *mut RawDesk) -> i32;
    fn crustacean_feed_part_catch_up(desk: *mut RawDesk);
    fn crustacean_feed_part_server_version(desk: *mut RawDesk) -> Version;
    fn crustacean_feed_part_server_reaches(
        desk: *mut RawDesk,
        version: Version,
    ) -> *mut RawOperation;
    fn crustacean_feed_part_raise_server(desk: *mut RawDesk, version: Version);
    fn crustacean_feed_gathering_drop(desk: *mut RawDesk);
    fn crustacean_feed_gathering_streams(desk: *mut RawDesk) -> usize;
    fn crustacean_feed_gathering_failed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_gathering_hear(desk: *mut RawDesk, stream: usize) -> *mut RawOperation;
    fn crustacean_feed_gathering_is_consumed(desk: *mut RawDesk) -> i32;
    fn crustacean_feed_gathering_consumed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_gathering_returned(desk: *mut RawDesk) -> Version;
    fn crustacean_feed_gathering_advance(desk: *mut RawDesk, version: Version);
    fn crustacean_feed_gathering_next(desk: *mut RawDesk) -> Version;
    fn crustacean_feed_gathering_unite(
        desk: *mut RawDesk,
        streams: Items<usize>,
        version: Version,
    ) -> Content;
    fn crustacean_feed_gathering_deliver(desk: *mut RawDesk);
    fn crustacean_feed_reader_drop(desk: *mut RawDesk);
    fn crustacean_feed_reader_store(desk: *mut RawDesk) -> Store;
    fn crustacean_feed_reader_store_filled(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_reader_learn_prefix(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_reader_cached(desk: *mut RawDesk) -> RawCached;
    fn crustacean_feed_reader_reading(desk: *mut RawDesk) -> RawReading;
    fn crustacean_feed_reader_load(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_reader_page(desk: *mut RawDesk) -> RawPage;
    fn crustacean_feed_reader_send(
        desk: *mut RawDesk,
        row: usize,
        shipment: &mut RawShipment,
    ) -> Outcome;
    fn crustacean_feed_reader_consumed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_reader_return_sent(desk: *mut RawDesk);
    fn crustacean_feed_reader_step(desk: *mut RawDesk);
    fn crustacean_feed_reader_record(desk: *mut RawDesk, recording: Recording);
    fn crustacean_feed_reader_follow(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_reader_end(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_feed_reader_retire(desk: *mut RawDesk);
    fn crustacean_feed_twin_drop(desk: *mut RawDesk);
    fn crustacean_feed_twin_check(desk: *mut RawDesk) -> *mut c_void;
    fn crustacean_feed_twin_hear_storage(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_twin_hear_test(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_feed_twin_adopt_test(desk: *mut RawDesk);
    fn crustacean_feed_twin_count_timeout(desk: *mut RawDesk);
    fn crustacean_feed_twin_blame(desk: *mut RawDesk, side: Side, fault: Outcome);
    fn crustacean_feed_twin_record(desk: *mut RawDesk, difference: Difference);
    fn crustacean_feed_twin_complete(desk: *mut RawDesk);
}

fn versioned(operation: *mut RawOperation) -> Operation<i64> {
    started(operation)
        .map_ok(|version| version as i64)
        .boxed_local()
}

#[derive(Clone)]
struct FlowPart(Seat);

impl Hosted for FlowPart {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Part for FlowPart {
    fn hear(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_part_hear(self.0.raw()) })
    }

    fn arrival(&self) -> Arrival {
        let raw = unsafe { crustacean_feed_part_arrival(self.0.raw()) };
        Arrival {
            reply: Reply {
                batches: raw.batches,
                first_mutations: raw.first_mutations,
                first: raw.first,
            },
            last: raw.last,
            least_of_server: raw.least_of_server,
            is_latest: flagged(raw.is_latest, true, false),
        }
    }

    fn adopt(&self) {
        unsafe { crustacean_feed_part_adopt(self.0.raw()) };
    }

    fn is_quiet(&self) -> bool {
        flagged(
            unsafe { crustacean_feed_part_is_quiet(self.0.raw()) },
            true,
            false,
        )
    }

    fn is_consumed(&self) -> bool {
        flagged(
            unsafe { crustacean_feed_part_is_consumed(self.0.raw()) },
            true,
            false,
        )
    }

    fn consumed(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_part_consumed(self.0.raw()) })
    }

    fn wish(&self, version: Version) {
        unsafe { crustacean_feed_part_wish(self.0.raw(), version) };
    }

    fn batch(&self, position: usize) -> Head {
        unsafe { crustacean_feed_part_batch(self.0.raw(), position) }
    }

    fn pass_on(&self, position: usize) {
        unsafe { crustacean_feed_part_pass_on(self.0.raw(), position) };
    }

    fn pass_empty(&self) -> Version {
        unsafe { crustacean_feed_part_pass_empty(self.0.raw()) }
    }

    fn end(&self, fault: Fault) {
        unsafe { crustacean_feed_part_end(self.0.raw(), fault.into()) };
    }

    fn is_current(&self) -> bool {
        flagged(
            unsafe { crustacean_feed_part_is_current(self.0.raw()) },
            true,
            false,
        )
    }

    fn catch_up(&self) {
        unsafe { crustacean_feed_part_catch_up(self.0.raw()) };
    }

    fn server_version(&self) -> Version {
        unsafe { crustacean_feed_part_server_version(self.0.raw()) }
    }

    fn server_reaches(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_feed_part_server_reaches(self.0.raw(), version) })
    }

    fn raise_server(&self, version: Version) {
        unsafe { crustacean_feed_part_raise_server(self.0.raw(), version) };
    }
}

#[derive(Clone)]
struct FlowGathering(Seat);

impl Hosted for FlowGathering {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Gathering for FlowGathering {
    fn streams(&self) -> usize {
        unsafe { crustacean_feed_gathering_streams(self.0.raw()) }
    }

    fn failed(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_gathering_failed(self.0.raw()) })
    }

    fn hear(&self, stream: usize) -> Operation<i64> {
        versioned(unsafe { crustacean_feed_gathering_hear(self.0.raw(), stream) })
    }

    fn is_consumed(&self) -> bool {
        flagged(
            unsafe { crustacean_feed_gathering_is_consumed(self.0.raw()) },
            true,
            false,
        )
    }

    fn consumed(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_gathering_consumed(self.0.raw()) })
    }

    fn returned(&self) -> Version {
        unsafe { crustacean_feed_gathering_returned(self.0.raw()) }
    }

    fn advance(&self, version: Version) {
        unsafe { crustacean_feed_gathering_advance(self.0.raw(), version) };
    }

    fn next(&self) -> Version {
        unsafe { crustacean_feed_gathering_next(self.0.raw()) }
    }

    fn unite(&self, round: &Round) -> Content {
        let streams = Items::from(&round.streams[..]);
        unsafe { crustacean_feed_gathering_unite(self.0.raw(), streams, round.version) }
    }

    fn deliver(&self) {
        unsafe { crustacean_feed_gathering_deliver(self.0.raw()) };
    }
}

#[derive(Clone)]
struct FlowReader(Seat);

impl Hosted for FlowReader {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Reader for FlowReader {
    fn store(&self) -> Store {
        unsafe { crustacean_feed_reader_store(self.0.raw()) }
    }

    fn store_filled(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_reader_store_filled(self.0.raw()) })
    }

    fn learn_prefix(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_reader_learn_prefix(self.0.raw()) })
    }

    fn cached(&self) -> Option<Cached> {
        unsafe { crustacean_feed_reader_cached(self.0.raw()) }.into()
    }

    fn reading(&self) -> Reading {
        let raw = unsafe { crustacean_feed_reader_reading(self.0.raw()) };
        Reading {
            original_begin: raw.original_begin,
            begin: raw.begin,
            end: raw.end,
        }
    }

    fn load(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_reader_load(self.0.raw()) })
    }

    fn page(&self) -> Page {
        let raw = unsafe { crustacean_feed_reader_page(self.0.raw()) };
        Page {
            rows: raw.rows,
            supply: raw.supply,
        }
    }

    fn send(&self, row: usize) -> Result<Shipment, Fault> {
        let mut raw = RawShipment {
            sent: Sent::Nothing,
            supply: Supply::Open,
        };
        unsafe { crustacean_feed_reader_send(self.0.raw(), row, &mut raw) }.finished()?;
        Ok(Shipment {
            sent: raw.sent,
            supply: raw.supply,
        })
    }

    fn consumed(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_reader_consumed(self.0.raw()) })
    }

    fn return_sent(&self) {
        unsafe { crustacean_feed_reader_return_sent(self.0.raw()) };
    }

    fn step(&self) {
        unsafe { crustacean_feed_reader_step(self.0.raw()) };
    }

    fn record(&self, recording: Recording) {
        unsafe { crustacean_feed_reader_record(self.0.raw(), recording) };
    }

    fn follow(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_reader_follow(self.0.raw()) })
    }

    fn end(&self, fault: Fault) {
        unsafe { crustacean_feed_reader_end(self.0.raw(), fault.into()) };
    }

    fn retire(&self) {
        unsafe { crustacean_feed_reader_retire(self.0.raw()) };
    }
}

#[derive(Clone)]
struct FlowTwin(Seat);

impl Hosted for FlowTwin {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl TwinFeed for FlowTwin {
    fn consult<T>(&self, question: impl FnOnce(&mut FeedCheck) -> T) -> T {
        question(unsafe { &mut *crustacean_feed_twin_check(self.0.raw()).cast() })
    }

    fn hear_storage(&self) -> Operation<i64> {
        versioned(unsafe { crustacean_feed_twin_hear_storage(self.0.raw()) })
    }

    fn hear_test(&self) -> Operation<()> {
        finished(unsafe { crustacean_feed_twin_hear_test(self.0.raw()) })
    }

    fn adopt_test(&self) {
        unsafe { crustacean_feed_twin_adopt_test(self.0.raw()) };
    }

    fn count_timeout(&self) {
        unsafe { crustacean_feed_twin_count_timeout(self.0.raw()) };
    }

    fn blame(&self, side: Side, fault: Fault) {
        unsafe { crustacean_feed_twin_blame(self.0.raw(), side, fault.into()) };
    }

    fn record(&self, difference: Difference) {
        unsafe { crustacean_feed_twin_record(self.0.raw(), difference) };
    }

    fn complete(&self) {
        unsafe { crustacean_feed_twin_complete(self.0.raw()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_part_run(
    desk: *mut RawDesk,
    begin: Version,
    end: Version,
    completion: RawCompletion,
) -> u64 {
    completion.run(follow_part(
        FlowPart(Seat::taken(desk, crustacean_feed_part_drop)),
        Cursor::over(begin, end),
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_gathering_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(gather(FlowGathering(Seat::taken(
        desk,
        crustacean_feed_gathering_drop,
    ))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_reader_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(read_feed(FlowReader(Seat::taken(
        desk,
        crustacean_feed_reader_drop,
    ))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_twin_run(
    desk: *mut RawDesk,
    patience: f64,
    completion: RawCompletion,
) -> u64 {
    completion.run(compare_feeds(
        FlowTwin(Seat::taken(desk, crustacean_feed_twin_drop)),
        patience,
    ))
}
