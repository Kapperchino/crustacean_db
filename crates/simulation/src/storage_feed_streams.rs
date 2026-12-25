use std::ptr::NonNull;

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage_server::{
    feed_copy::{Custody, Extent},
    feed_read::{
        Answer, Ciphers, Completeness, Mode, Place, Popped, Query, Reading, Recorded, Relevance,
        Row, Scrutiny, Snapshot, Stamp, read_feed,
    },
    feed_requests::{
        Described, Overlap, Poppable, Popping, VersionUpdate, Watch, list_overlapping, pop_feed,
        update_version, watch_moves,
    },
    feed_stream::{Admission, Progress, Subscription, stream_feed},
    feed_survey::Existence,
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    storage_feeds::{RawExtent, custody, failed},
};

fn popped(allowed: u32) -> Popped {
    match allowed {
        0 => Popped::Refused,
        _ => Popped::Allowed,
    }
}

fn completeness(raw: u64) -> Completeness {
    match raw {
        0 => Completeness::Partial,
        _ => Completeness::Complete,
    }
}

fn existence(destroyed: u32) -> Existence {
    match destroyed {
        0 => Existence::Alive,
        _ => Existence::Destroyed,
    }
}

fn answered(answer: Answer) -> u64 {
    let complete = u64::from(answer.completeness == Completeness::Complete);
    complete | (u64::from(answer.mode as u32) << 1)
}

#[repr(C)]
struct RawStamp {
    version: i64,
    known_committed: i64,
}

impl From<RawStamp> for Stamp {
    fn from(raw: RawStamp) -> Self {
        Self {
            version: Version(raw.version),
            known_committed: Version(raw.known_committed),
        }
    }
}

impl From<Stamp> for RawStamp {
    fn from(stamp: Stamp) -> Self {
        Self {
            version: stamp.version.0,
            known_committed: stamp.known_committed.0,
        }
    }
}

#[repr(C)]
struct RawQuery {
    extent: RawExtent,
    limit: i64,
    mode: Mode,
    latest: u32,
    popped: u32,
}

impl From<RawQuery> for Query {
    fn from(raw: RawQuery) -> Self {
        Self {
            extent: raw.extent.into(),
            place: match raw.latest {
                0 => Place::Behind,
                _ => Place::Latest,
            },
            mode: raw.mode,
            popped: popped(raw.popped),
            limit: raw.limit,
        }
    }
}

#[repr(C)]
struct RawSnapshot {
    latest: RawStamp,
    emptied: i64,
    stored: i64,
    fetched: i64,
    durably_fetched: i64,
    durable: i64,
}

impl From<RawSnapshot> for Snapshot {
    fn from(raw: RawSnapshot) -> Self {
        Self {
            latest: raw.latest.into(),
            emptied: Version(raw.emptied),
            stored: Version(raw.stored),
            fetched: Version(raw.fetched),
            durably_fetched: Version(raw.durably_fetched),
            durable: Version(raw.durable),
        }
    }
}

#[repr(C)]
struct RawRecorded {
    version: i64,
    bytes: i64,
    present: u32,
}

impl From<RawRecorded> for Option<Recorded> {
    fn from(raw: RawRecorded) -> Self {
        (raw.present != 0).then_some(Recorded {
            version: Version(raw.version),
            bytes: raw.bytes,
        })
    }
}

#[repr(C)]
struct RawRow {
    stamp: RawStamp,
    bytes: i64,
    kept: u32,
}

impl From<RawRow> for Row {
    fn from(raw: RawRow) -> Self {
        Self {
            stamp: raw.stamp.into(),
            bytes: raw.bytes,
            relevance: match raw.kept {
                0 => Relevance::Filtered,
                _ => Relevance::Kept,
            },
        }
    }
}

#[repr(C)]
struct RawDescribed {
    created: i64,
    stopped: i64,
    described: i64,
    leaving: u32,
    destroyed: u32,
    present: u32,
}

impl From<RawDescribed> for Option<Described> {
    fn from(raw: RawDescribed) -> Self {
        (raw.present != 0).then_some(Described {
            created: Version(raw.created),
            stopped: Version(raw.stopped),
            described: Version(raw.described),
            custody: custody(raw.leaving),
            existence: existence(raw.destroyed),
        })
    }
}

#[repr(C)]
struct RawPoppable {
    emptied: i64,
    stored: i64,
    destroyed: u32,
    present: u32,
}

impl From<RawPoppable> for Option<Poppable> {
    fn from(raw: RawPoppable) -> Self {
        (raw.present != 0).then_some(Poppable {
            emptied: Version(raw.emptied),
            stored: Version(raw.stored),
            existence: existence(raw.destroyed),
        })
    }
}

#[repr(C)]
pub struct RawReading {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_feed_read_drop(feed: *mut RawReading);
    fn crustacean_storage_feed_read_query(feed: *mut RawReading) -> RawQuery;
    fn crustacean_storage_feed_read_version(feed: *mut RawReading) -> i64;
    fn crustacean_storage_feed_read_reached(
        feed: *mut RawReading,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_feed_read_check(feed: *mut RawReading) -> Outcome;
    fn crustacean_storage_feed_read_snapshot(feed: *mut RawReading) -> RawSnapshot;
    fn crustacean_storage_feed_read_scrutiny(feed: *mut RawReading) -> u32;
    fn crustacean_storage_feed_read_first_recorded(feed: *mut RawReading) -> usize;
    fn crustacean_storage_feed_read_recorded(feed: *mut RawReading, index: usize) -> RawRecorded;
    fn crustacean_storage_feed_read_remember(feed: *mut RawReading, index: usize) -> RawStamp;
    fn crustacean_storage_feed_read_remembered(feed: *mut RawReading, index: usize) -> i64;
    fn crustacean_storage_feed_read_durably_fetched(
        feed: *mut RawReading,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_feed_read_lock(feed: *mut RawReading) -> *mut RawOperation;
    fn crustacean_storage_feed_read_read_disk(
        feed: *mut RawReading,
        extent: RawExtent,
    ) -> *mut RawOperation;
    fn crustacean_storage_feed_read_count_disk_read(feed: *mut RawReading) -> Outcome;
    fn crustacean_storage_feed_read_decode(feed: *mut RawReading) -> Outcome;
    fn crustacean_storage_feed_read_fetch_ciphers(feed: *mut RawReading) -> *mut RawOperation;
    fn crustacean_storage_feed_read_rows(feed: *mut RawReading) -> usize;
    fn crustacean_storage_feed_read_row_version(feed: *mut RawReading, index: usize) -> i64;
    fn crustacean_storage_feed_read_answer_row(feed: *mut RawReading, index: usize) -> RawRow;
    fn crustacean_storage_feed_read_emptied(feed: *mut RawReading) -> i64;
    fn crustacean_storage_feed_read_is_forced_to_catch_up(feed: *mut RawReading) -> u32;
    fn crustacean_storage_feed_read_answered(feed: *mut RawReading) -> i64;
    fn crustacean_storage_feed_read_answer_remembered(feed: *mut RawReading, from: usize);
    fn crustacean_storage_feed_read_answer_nothing_new(feed: *mut RawReading, stamp: RawStamp);
    fn crustacean_storage_feed_read_report_popped(feed: *mut RawReading);
    fn crustacean_storage_feed_read_finish(feed: *mut RawReading);
}

struct FlowReading {
    feed: NonNull<RawReading>,
    host: FlowHost,
}

impl FlowReading {
    fn raw(&self) -> *mut RawReading {
        self.feed.as_ptr()
    }
}

impl Drop for FlowReading {
    fn drop(&mut self) {
        unsafe { crustacean_storage_feed_read_drop(self.raw()) };
    }
}

impl Reading for FlowReading {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn query(&self) -> Query {
        unsafe { crustacean_storage_feed_read_query(self.raw()) }.into()
    }

    fn version(&self) -> Version {
        Version(unsafe { crustacean_storage_feed_read_version(self.raw()) })
    }

    fn reached(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_read_reached(self.raw(), version.0) })
    }

    fn check(&self) -> Result<Custody, Fault> {
        unsafe { crustacean_storage_feed_read_check(self.raw()) }
            .result()
            .map(|leaving| custody(leaving as u32))
    }

    fn snapshot(&self) -> Snapshot {
        unsafe { crustacean_storage_feed_read_snapshot(self.raw()) }.into()
    }

    fn scrutiny(&self) -> Scrutiny {
        match unsafe { crustacean_storage_feed_read_scrutiny(self.raw()) } {
            0 => Scrutiny::Off,
            _ => Scrutiny::On,
        }
    }

    fn first_recorded(&self) -> usize {
        unsafe { crustacean_storage_feed_read_first_recorded(self.raw()) }
    }

    fn recorded(&self, index: usize) -> Option<Recorded> {
        unsafe { crustacean_storage_feed_read_recorded(self.raw(), index) }.into()
    }

    fn remember(&self, index: usize) -> Stamp {
        unsafe { crustacean_storage_feed_read_remember(self.raw(), index) }.into()
    }

    fn remembered(&self, index: usize) -> Option<Version> {
        Some(Version(unsafe {
            crustacean_storage_feed_read_remembered(self.raw(), index)
        }))
        .filter(|&version| version != Version::NONE)
    }

    fn durably_fetched(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_read_durably_fetched(self.raw(), version.0) })
    }

    fn lock(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_read_lock(self.raw()) })
    }

    fn read_disk(&self, extent: Extent) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_read_read_disk(self.raw(), extent.into()) })
    }

    fn count_disk_read(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_feed_read_count_disk_read(self.raw()) }.finished()
    }

    fn decode(&self) -> Result<Ciphers, Fault> {
        unsafe { crustacean_storage_feed_read_decode(self.raw()) }
            .result()
            .map(|missing| match missing {
                0 => Ciphers::Present,
                _ => Ciphers::Missing,
            })
    }

    fn fetch_ciphers(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_read_fetch_ciphers(self.raw()) })
    }

    fn rows(&self) -> usize {
        unsafe { crustacean_storage_feed_read_rows(self.raw()) }
    }

    fn row_version(&self, index: usize) -> Version {
        Version(unsafe { crustacean_storage_feed_read_row_version(self.raw(), index) })
    }

    fn answer_row(&self, index: usize) -> Row {
        unsafe { crustacean_storage_feed_read_answer_row(self.raw(), index) }.into()
    }

    fn emptied(&self) -> Version {
        Version(unsafe { crustacean_storage_feed_read_emptied(self.raw()) })
    }

    fn is_forced_to_catch_up(&self) -> bool {
        let raw = unsafe { crustacean_storage_feed_read_is_forced_to_catch_up(self.raw()) };
        raw != 0
    }

    fn answered(&self) -> Option<Version> {
        Some(Version(unsafe {
            crustacean_storage_feed_read_answered(self.raw())
        }))
        .filter(|&version| version != Version::NONE)
    }

    fn answer_remembered(&self, from: usize) {
        unsafe { crustacean_storage_feed_read_answer_remembered(self.raw(), from) };
    }

    fn answer_nothing_new(&self, stamp: Stamp) {
        unsafe { crustacean_storage_feed_read_answer_nothing_new(self.raw(), stamp.into()) };
    }

    fn report_popped(&self) {
        unsafe { crustacean_storage_feed_read_report_popped(self.raw()) };
    }

    fn finish(&self) {
        unsafe { crustacean_storage_feed_read_finish(self.raw()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_feed_read_run(
    feed: NonNull<RawReading>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let feed = FlowReading {
        feed,
        host: FlowHost {
            id: unsafe { *server },
        },
    };
    completion.run::<u64>(read_feed(feed).map_ok(answered))
}

#[repr(C)]
pub struct RawSubscription {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_feed_stream_drop(feed: *mut RawSubscription);
    fn crustacean_storage_feed_stream_extent(feed: *mut RawSubscription) -> RawExtent;
    fn crustacean_storage_feed_stream_popped(feed: *mut RawSubscription) -> u32;
    fn crustacean_storage_feed_stream_count(feed: *mut RawSubscription);
    fn crustacean_storage_feed_stream_admission(feed: *mut RawSubscription) -> u32;
    fn crustacean_storage_feed_stream_refuse(feed: *mut RawSubscription);
    fn crustacean_storage_feed_stream_open(feed: *mut RawSubscription);
    fn crustacean_storage_feed_stream_close(feed: *mut RawSubscription);
    fn crustacean_storage_feed_stream_available(
        feed: *mut RawSubscription,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_feed_stream_find(feed: *mut RawSubscription) -> u32;
    fn crustacean_storage_feed_stream_custody(feed: *mut RawSubscription) -> u32;
    fn crustacean_storage_feed_stream_watch_end(feed: *mut RawSubscription);
    fn crustacean_storage_feed_stream_greet(feed: *mut RawSubscription, version: i64) -> Outcome;
    fn crustacean_storage_feed_stream_ask_room(feed: *mut RawSubscription) -> u32;
    fn crustacean_storage_feed_stream_has_room(feed: *mut RawSubscription) -> *mut RawOperation;
    fn crustacean_storage_feed_stream_start_reading(
        feed: *mut RawSubscription,
        begin: i64,
        place: u32,
    ) -> u32;
    fn crustacean_storage_feed_stream_finish_reading(
        feed: *mut RawSubscription,
    ) -> *mut RawOperation;
    fn crustacean_storage_feed_stream_answered(feed: *mut RawSubscription) -> i64;
    fn crustacean_storage_feed_stream_version(feed: *mut RawSubscription) -> i64;
    fn crustacean_storage_feed_stream_previous_version(feed: *mut RawSubscription) -> i64;
    fn crustacean_storage_feed_stream_register(feed: *mut RawSubscription, version: i64);
    fn crustacean_storage_feed_stream_unregister(feed: *mut RawSubscription);
    fn crustacean_storage_feed_stream_slowest(feed: *mut RawSubscription, version: i64) -> i64;
    fn crustacean_storage_feed_stream_send(
        feed: *mut RawSubscription,
        begin: i64,
        place: u32,
        slowest: i64,
    ) -> Outcome;
    fn crustacean_storage_feed_stream_triggered(feed: *mut RawSubscription) -> *mut RawOperation;
    fn crustacean_storage_feed_stream_ended(feed: *mut RawSubscription) -> *mut RawOperation;
    fn crustacean_storage_feed_stream_fail(feed: *mut RawSubscription, code: Outcome);
    fn crustacean_storage_feed_stream_drop_idle_client(feed: *mut RawSubscription);
    fn crustacean_storage_feed_stream_reply_error(
        feed: *mut RawSubscription,
        fault: Outcome,
    ) -> Outcome;
}

struct FlowSubscription {
    feed: NonNull<RawSubscription>,
    host: FlowHost,
}

impl FlowSubscription {
    fn raw(&self) -> *mut RawSubscription {
        self.feed.as_ptr()
    }
}

impl Drop for FlowSubscription {
    fn drop(&mut self) {
        unsafe { crustacean_storage_feed_stream_drop(self.raw()) };
    }
}

impl Subscription for FlowSubscription {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn extent(&self) -> Extent {
        unsafe { crustacean_storage_feed_stream_extent(self.raw()) }.into()
    }

    fn popped(&self) -> Popped {
        popped(unsafe { crustacean_storage_feed_stream_popped(self.raw()) })
    }

    fn count(&self) {
        unsafe { crustacean_storage_feed_stream_count(self.raw()) };
    }

    fn admission(&self) -> Admission {
        match unsafe { crustacean_storage_feed_stream_admission(self.raw()) } {
            0 => Admission::Refused,
            _ => Admission::Granted,
        }
    }

    fn refuse(&self) {
        unsafe { crustacean_storage_feed_stream_refuse(self.raw()) };
    }

    fn open(&self) {
        unsafe { crustacean_storage_feed_stream_open(self.raw()) };
    }

    fn close(&self) {
        unsafe { crustacean_storage_feed_stream_close(self.raw()) };
    }

    fn available(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_stream_available(self.raw(), version.0) })
    }

    fn find(&self) -> Option<Custody> {
        match unsafe { crustacean_storage_feed_stream_find(self.raw()) } {
            0 => None,
            1 => Some(Custody::Kept),
            _ => Some(Custody::Leaving),
        }
    }

    fn custody(&self) -> Custody {
        custody(unsafe { crustacean_storage_feed_stream_custody(self.raw()) })
    }

    fn watch_end(&self) {
        unsafe { crustacean_storage_feed_stream_watch_end(self.raw()) };
    }

    fn greet(&self, version: Version) -> Result<(), Fault> {
        unsafe { crustacean_storage_feed_stream_greet(self.raw(), version.0) }.finished()
    }

    fn ask_room(&self) -> Progress {
        match unsafe { crustacean_storage_feed_stream_ask_room(self.raw()) } {
            0 => Progress::Blocked,
            _ => Progress::Ready,
        }
    }

    fn has_room(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_stream_has_room(self.raw()) })
    }

    fn start_reading(&self, begin: Version, place: Place) -> Progress {
        match unsafe {
            crustacean_storage_feed_stream_start_reading(
                self.raw(),
                begin.0,
                u32::from(place == Place::Latest),
            )
        } {
            0 => Progress::Blocked,
            _ => Progress::Ready,
        }
    }

    fn finish_reading(&self) -> Operation<Completeness> {
        started(unsafe { crustacean_storage_feed_stream_finish_reading(self.raw()) })
            .map_ok(completeness)
            .boxed_local()
    }

    fn answered(&self) -> Version {
        Version(unsafe { crustacean_storage_feed_stream_answered(self.raw()) })
    }

    fn version(&self) -> Version {
        Version(unsafe { crustacean_storage_feed_stream_version(self.raw()) })
    }

    fn previous_version(&self) -> Version {
        Version(unsafe { crustacean_storage_feed_stream_previous_version(self.raw()) })
    }

    fn register(&self, version: Version) {
        unsafe { crustacean_storage_feed_stream_register(self.raw(), version.0) };
    }

    fn unregister(&self) {
        unsafe { crustacean_storage_feed_stream_unregister(self.raw()) };
    }

    fn slowest(&self, version: Version) -> Version {
        Version(unsafe { crustacean_storage_feed_stream_slowest(self.raw(), version.0) })
    }

    fn send(&self, begin: Version, place: Place, slowest: Version) -> Result<(), Fault> {
        unsafe {
            crustacean_storage_feed_stream_send(
                self.raw(),
                begin.0,
                u32::from(place == Place::Latest),
                slowest.0,
            )
        }
        .finished()
    }

    fn triggered(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_stream_triggered(self.raw()) })
    }

    fn ended(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_stream_ended(self.raw()) })
    }

    fn fail(&self, code: ErrorCode) {
        unsafe { crustacean_storage_feed_stream_fail(self.raw(), failed(&Fault::genuine(code))) };
    }

    fn drop_idle_client(&self) {
        unsafe { crustacean_storage_feed_stream_drop_idle_client(self.raw()) };
    }

    fn reply_error(&self, fault: &Fault) -> Result<(), Fault> {
        unsafe { crustacean_storage_feed_stream_reply_error(self.raw(), failed(fault)) }.finished()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_feed_stream_run(
    feed: NonNull<RawSubscription>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let feed = FlowSubscription {
        feed,
        host: FlowHost {
            id: unsafe { *server },
        },
    };
    completion.run::<()>(stream_feed(feed))
}

#[repr(C)]
pub struct RawOverlap {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_feed_overlap_drop(feed: *mut RawOverlap);
    fn crustacean_storage_feed_overlap_wanted(feed: *mut RawOverlap) -> i64;
    fn crustacean_storage_feed_overlap_available(
        feed: *mut RawOverlap,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_feed_overlap_check(feed: *mut RawOverlap) -> Outcome;
    fn crustacean_storage_feed_overlap_feed(feed: *mut RawOverlap, index: usize) -> RawDescribed;
    fn crustacean_storage_feed_overlap_list(feed: *mut RawOverlap, index: usize, stopped: i64);
    fn crustacean_storage_feed_overlap_prepare(feed: *mut RawOverlap);
    fn crustacean_storage_feed_overlap_safe(feed: *mut RawOverlap) -> i64;
    fn crustacean_storage_feed_overlap_made_safe(
        feed: *mut RawOverlap,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_feed_overlap_send(feed: *mut RawOverlap);
    fn crustacean_storage_feed_overlap_reply_error(
        feed: *mut RawOverlap,
        fault: Outcome,
    ) -> Outcome;
}

struct FlowOverlap {
    feed: NonNull<RawOverlap>,
    host: FlowHost,
}

impl FlowOverlap {
    fn raw(&self) -> *mut RawOverlap {
        self.feed.as_ptr()
    }
}

impl Drop for FlowOverlap {
    fn drop(&mut self) {
        unsafe { crustacean_storage_feed_overlap_drop(self.raw()) };
    }
}

impl Overlap for FlowOverlap {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn wanted(&self) -> Version {
        Version(unsafe { crustacean_storage_feed_overlap_wanted(self.raw()) })
    }

    fn available(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_overlap_available(self.raw(), version.0) })
    }

    fn check(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_feed_overlap_check(self.raw()) }.finished()
    }

    fn feed(&self, index: usize) -> Option<Described> {
        unsafe { crustacean_storage_feed_overlap_feed(self.raw(), index) }.into()
    }

    fn list(&self, index: usize, stopped: Version) {
        unsafe { crustacean_storage_feed_overlap_list(self.raw(), index, stopped.0) };
    }

    fn prepare(&self) {
        unsafe { crustacean_storage_feed_overlap_prepare(self.raw()) };
    }

    fn safe(&self) -> Version {
        Version(unsafe { crustacean_storage_feed_overlap_safe(self.raw()) })
    }

    fn made_safe(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_overlap_made_safe(self.raw(), version.0) })
    }

    fn send(&self) {
        unsafe { crustacean_storage_feed_overlap_send(self.raw()) };
    }

    fn reply_error(&self, fault: &Fault) -> Result<(), Fault> {
        unsafe { crustacean_storage_feed_overlap_reply_error(self.raw(), failed(fault)) }.finished()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_feed_overlap_run(
    feed: NonNull<RawOverlap>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let feed = FlowOverlap {
        feed,
        host: FlowHost {
            id: unsafe { *server },
        },
    };
    completion.run::<()>(list_overlapping(feed))
}

#[repr(C)]
pub struct RawPopping {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_feed_pop_drop(feed: *mut RawPopping);
    fn crustacean_storage_feed_pop_version(feed: *mut RawPopping) -> i64;
    fn crustacean_storage_feed_pop_reached(
        feed: *mut RawPopping,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_feed_pop_check(feed: *mut RawPopping) -> Outcome;
    fn crustacean_storage_feed_pop_feed(feed: *mut RawPopping) -> RawPoppable;
    fn crustacean_storage_feed_pop_report(feed: *mut RawPopping);
    fn crustacean_storage_feed_pop_pop(feed: *mut RawPopping);
    fn crustacean_storage_feed_pop_record(feed: *mut RawPopping) -> i64;
    fn crustacean_storage_feed_pop_clear_stored(feed: *mut RawPopping);
    fn crustacean_storage_feed_pop_forget_stored(feed: *mut RawPopping);
    fn crustacean_storage_feed_pop_made_durable(
        feed: *mut RawPopping,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_feed_pop_send(feed: *mut RawPopping);
    fn crustacean_storage_feed_pop_fail(feed: *mut RawPopping, fault: Outcome);
}

struct FlowPopping {
    feed: NonNull<RawPopping>,
    host: FlowHost,
}

impl FlowPopping {
    fn raw(&self) -> *mut RawPopping {
        self.feed.as_ptr()
    }
}

impl Drop for FlowPopping {
    fn drop(&mut self) {
        unsafe { crustacean_storage_feed_pop_drop(self.raw()) };
    }
}

impl Popping for FlowPopping {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn version(&self) -> Version {
        Version(unsafe { crustacean_storage_feed_pop_version(self.raw()) })
    }

    fn reached(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_pop_reached(self.raw(), version.0) })
    }

    fn check(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_feed_pop_check(self.raw()) }.finished()
    }

    fn feed(&self) -> Option<Poppable> {
        unsafe { crustacean_storage_feed_pop_feed(self.raw()) }.into()
    }

    fn report(&self) {
        unsafe { crustacean_storage_feed_pop_report(self.raw()) };
    }

    fn pop(&self) {
        unsafe { crustacean_storage_feed_pop_pop(self.raw()) };
    }

    fn record(&self) -> Version {
        Version(unsafe { crustacean_storage_feed_pop_record(self.raw()) })
    }

    fn clear_stored(&self) {
        unsafe { crustacean_storage_feed_pop_clear_stored(self.raw()) };
    }

    fn forget_stored(&self) {
        unsafe { crustacean_storage_feed_pop_forget_stored(self.raw()) };
    }

    fn made_durable(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_pop_made_durable(self.raw(), version.0) })
    }

    fn send(&self) {
        unsafe { crustacean_storage_feed_pop_send(self.raw()) };
    }

    fn fail(&self, fault: &Fault) {
        unsafe { crustacean_storage_feed_pop_fail(self.raw(), failed(fault)) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_feed_pop_run(
    feed: NonNull<RawPopping>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let feed = FlowPopping {
        feed,
        host: FlowHost {
            id: unsafe { *server },
        },
    };
    completion.run::<()>(pop_feed(feed))
}

#[repr(C)]
pub struct RawWatch {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_feed_watch_drop(feed: *mut RawWatch);
    fn crustacean_storage_feed_watch_start(feed: *mut RawWatch) -> u32;
    fn crustacean_storage_feed_watch_moved(feed: *mut RawWatch) -> *mut RawOperation;
    fn crustacean_storage_feed_watch_stop(feed: *mut RawWatch);
    fn crustacean_storage_feed_watch_fail(feed: *mut RawWatch, code: Outcome);
}

struct FlowWatch {
    feed: NonNull<RawWatch>,
}

impl FlowWatch {
    fn raw(&self) -> *mut RawWatch {
        self.feed.as_ptr()
    }
}

impl Drop for FlowWatch {
    fn drop(&mut self) {
        unsafe { crustacean_storage_feed_watch_drop(self.raw()) };
    }
}

impl Watch for FlowWatch {
    fn start(&self) -> bool {
        let raw = unsafe { crustacean_storage_feed_watch_start(self.raw()) };
        raw != 0
    }

    fn moved(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_watch_moved(self.raw()) })
    }

    fn stop(&self) {
        unsafe { crustacean_storage_feed_watch_stop(self.raw()) };
    }

    fn fail(&self, code: ErrorCode) {
        unsafe { crustacean_storage_feed_watch_fail(self.raw(), failed(&Fault::genuine(code))) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_feed_watch_run(
    feed: NonNull<RawWatch>,
    completion: RawCompletion,
) -> u64 {
    let feed = FlowWatch { feed };
    completion.run::<()>(watch_moves(feed))
}

#[repr(C)]
pub struct RawVersionUpdate {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_feed_update_drop(feed: *mut RawVersionUpdate);
    fn crustacean_storage_feed_update_count(feed: *mut RawVersionUpdate);
    fn crustacean_storage_feed_update_reached(feed: *mut RawVersionUpdate) -> *mut RawOperation;
    fn crustacean_storage_feed_update_send(feed: *mut RawVersionUpdate);
}

struct FlowVersionUpdate {
    feed: NonNull<RawVersionUpdate>,
    host: FlowHost,
}

impl FlowVersionUpdate {
    fn raw(&self) -> *mut RawVersionUpdate {
        self.feed.as_ptr()
    }
}

impl Drop for FlowVersionUpdate {
    fn drop(&mut self) {
        unsafe { crustacean_storage_feed_update_drop(self.raw()) };
    }
}

impl VersionUpdate for FlowVersionUpdate {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn count(&self) {
        unsafe { crustacean_storage_feed_update_count(self.raw()) };
    }

    fn reached(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_update_reached(self.raw()) })
    }

    fn send(&self) {
        unsafe { crustacean_storage_feed_update_send(self.raw()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_feed_update_run(
    feed: NonNull<RawVersionUpdate>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let feed = FlowVersionUpdate {
        feed,
        host: FlowHost {
            id: unsafe { *server },
        },
    };
    completion.run::<()>(update_version(feed))
}
