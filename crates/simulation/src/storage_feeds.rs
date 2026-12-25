use std::ptr::NonNull;

use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage_server::{
    acquisition::Server,
    feed_copy::{Budget, Copied, Copying, Custody, Extent, Local, Pursuit, copy_feed, pursue_feed},
    feed_dispatch::{Dispatch, Removal, Selection, dispatch_feeds},
    feed_survey::{Description, Existence, Known, Listed, Missing, Sighting, Survey, survey_feeds},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
};

pub(crate) fn failed(fault: &Fault) -> Outcome {
    Outcome::from(Err::<u64, _>(*fault))
}

pub(crate) fn custody(leaving: u32) -> Custody {
    match leaving {
        0 => Custody::Kept,
        _ => Custody::Leaving,
    }
}

#[repr(C)]
pub(crate) struct RawExtent {
    begin: i64,
    end: i64,
}

impl From<Extent> for RawExtent {
    fn from(extent: Extent) -> Self {
        Self {
            begin: extent.begin.0,
            end: extent.end.0,
        }
    }
}

impl From<RawExtent> for Extent {
    fn from(raw: RawExtent) -> Self {
        Self {
            begin: Version(raw.begin),
            end: Version(raw.end),
        }
    }
}

#[repr(C)]
struct RawLocal {
    emptied: i64,
    fetched: i64,
    durably_fetched: i64,
    leaving: u32,
}

impl From<RawLocal> for Local {
    fn from(raw: RawLocal) -> Self {
        Self {
            emptied: Version(raw.emptied),
            fetched: Version(raw.fetched),
            durably_fetched: Version(raw.durably_fetched),
            custody: custody(raw.leaving),
        }
    }
}

#[repr(C)]
struct RawCopied {
    first: i64,
    last: i64,
    versions: i64,
}

impl From<Copied> for RawCopied {
    fn from(copied: Copied) -> Self {
        Self {
            first: copied.first.0,
            last: copied.last.0,
            versions: copied.versions,
        }
    }
}

#[repr(C)]
struct RawListed {
    emptied: i64,
    stopped: i64,
    described: i64,
    present: u32,
}

impl From<RawListed> for Option<Listed> {
    fn from(raw: RawListed) -> Self {
        (raw.present != 0).then_some(Listed {
            emptied: Version(raw.emptied),
            stopped: Version(raw.stopped),
            described: Version(raw.described),
        })
    }
}

#[repr(C)]
struct RawKnown {
    emptied: i64,
    stopped: i64,
    leaving: u32,
    destroyed: u32,
    present: u32,
}

impl From<RawKnown> for Option<Known> {
    fn from(raw: RawKnown) -> Self {
        (raw.present != 0).then_some(Known {
            emptied: Version(raw.emptied),
            stopped: Version(raw.stopped),
            custody: custody(raw.leaving),
            existence: match raw.destroyed {
                0 => Existence::Alive,
                _ => Existence::Destroyed,
            },
        })
    }
}

#[repr(C)]
struct RawMissing {
    left_at: i64,
    surveyed_at: i64,
    present: u32,
}

impl From<RawMissing> for Option<Missing> {
    fn from(raw: RawMissing) -> Self {
        (raw.present != 0).then_some(Missing {
            left_at: Version(raw.left_at),
            surveyed_at: Version(raw.surveyed_at),
        })
    }
}

#[repr(C)]
pub struct RawCopying {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_feed_copy_drop(feed: *mut RawCopying);
    fn crustacean_storage_feed_copy_wanted(feed: *mut RawCopying) -> RawExtent;
    fn crustacean_storage_feed_copy_local(feed: *mut RawCopying) -> RawLocal;
    fn crustacean_storage_feed_copy_lock(feed: *mut RawCopying) -> *mut RawOperation;
    fn crustacean_storage_feed_copy_hold_lock(feed: *mut RawCopying);
    fn crustacean_storage_feed_copy_durably_fetched(
        feed: *mut RawCopying,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_feed_copy_report_nothing(feed: *mut RawCopying, start: i64);
    fn crustacean_storage_feed_copy_open(feed: *mut RawCopying, start: i64);
    fn crustacean_storage_feed_copy_reached(
        feed: *mut RawCopying,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_feed_copy_budget(feed: *mut RawCopying) -> u32;
    fn crustacean_storage_feed_copy_budget_changed(feed: *mut RawCopying) -> *mut RawOperation;
    fn crustacean_storage_feed_copy_next_batch(feed: *mut RawCopying) -> *mut RawOperation;
    fn crustacean_storage_feed_copy_batch_version(feed: *mut RawCopying, index: usize) -> i64;
    fn crustacean_storage_feed_copy_popped(feed: *mut RawCopying) -> i64;
    fn crustacean_storage_feed_copy_pop(feed: *mut RawCopying);
    fn crustacean_storage_feed_copy_write(feed: *mut RawCopying, index: usize);
    fn crustacean_storage_feed_copy_skip(feed: *mut RawCopying, index: usize);
    fn crustacean_storage_feed_copy_clear_written(feed: *mut RawCopying, extent: RawExtent);
    fn crustacean_storage_feed_copy_clear_logged(feed: *mut RawCopying, extent: RawExtent);
    fn crustacean_storage_feed_copy_count_batch(feed: *mut RawCopying);
    fn crustacean_storage_feed_copy_report_failure(feed: *mut RawCopying, fault: Outcome);
    fn crustacean_storage_feed_copy_report(feed: *mut RawCopying, start: i64, copied: RawCopied);
}

struct FlowCopying {
    feed: NonNull<RawCopying>,
    host: FlowHost,
}

impl FlowCopying {
    fn raw(&self) -> *mut RawCopying {
        self.feed.as_ptr()
    }
}

impl Drop for FlowCopying {
    fn drop(&mut self) {
        unsafe { crustacean_storage_feed_copy_drop(self.raw()) };
    }
}

impl Copying for FlowCopying {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn wanted(&self) -> Extent {
        unsafe { crustacean_storage_feed_copy_wanted(self.raw()) }.into()
    }

    fn local(&self) -> Local {
        unsafe { crustacean_storage_feed_copy_local(self.raw()) }.into()
    }

    fn lock(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_copy_lock(self.raw()) })
    }

    fn hold_lock(&self) {
        unsafe { crustacean_storage_feed_copy_hold_lock(self.raw()) };
    }

    fn durably_fetched(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_copy_durably_fetched(self.raw(), version.0) })
    }

    fn report_nothing(&self, start: Version) {
        unsafe { crustacean_storage_feed_copy_report_nothing(self.raw(), start.0) };
    }

    fn open(&self, start: Version) {
        unsafe { crustacean_storage_feed_copy_open(self.raw(), start.0) };
    }

    fn reached(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_copy_reached(self.raw(), version.0) })
    }

    fn budget(&self) -> Budget {
        match unsafe { crustacean_storage_feed_copy_budget(self.raw()) } {
            0 => Budget::Left,
            _ => Budget::Used,
        }
    }

    fn budget_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_copy_budget_changed(self.raw()) })
    }

    fn next_batch(&self) -> Operation<usize> {
        started(unsafe { crustacean_storage_feed_copy_next_batch(self.raw()) })
            .map_ok(|count| count as usize)
            .boxed_local()
    }

    fn batch_version(&self, index: usize) -> Version {
        Version(unsafe { crustacean_storage_feed_copy_batch_version(self.raw(), index) })
    }

    fn popped(&self) -> Version {
        Version(unsafe { crustacean_storage_feed_copy_popped(self.raw()) })
    }

    fn pop(&self) {
        unsafe { crustacean_storage_feed_copy_pop(self.raw()) };
    }

    fn write(&self, index: usize) {
        unsafe { crustacean_storage_feed_copy_write(self.raw(), index) };
    }

    fn skip(&self, index: usize) {
        unsafe { crustacean_storage_feed_copy_skip(self.raw(), index) };
    }

    fn clear_written(&self, extent: Extent) {
        unsafe { crustacean_storage_feed_copy_clear_written(self.raw(), extent.into()) };
    }

    fn clear_logged(&self, extent: Extent) {
        unsafe { crustacean_storage_feed_copy_clear_logged(self.raw(), extent.into()) };
    }

    fn count_batch(&self) {
        unsafe { crustacean_storage_feed_copy_count_batch(self.raw()) };
    }

    fn report_failure(&self, fault: &Fault) {
        unsafe { crustacean_storage_feed_copy_report_failure(self.raw(), failed(fault)) };
    }

    fn report(&self, start: Version, copied: Copied) {
        unsafe { crustacean_storage_feed_copy_report(self.raw(), start.0, copied.into()) };
    }
}

#[repr(C)]
pub struct RawPursuit {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_feed_pursuit_drop(feed: *mut RawPursuit);
    fn crustacean_storage_feed_pursuit_wanted(feed: *mut RawPursuit) -> RawExtent;
    fn crustacean_storage_feed_pursuit_announce(feed: *mut RawPursuit);
    fn crustacean_storage_feed_pursuit_cleanup(feed: *mut RawPursuit) -> i64;
    fn crustacean_storage_feed_pursuit_report_cleanup(feed: *mut RawPursuit, version: i64);
    fn crustacean_storage_feed_pursuit_report_interruption(feed: *mut RawPursuit);
    fn crustacean_storage_feed_pursuit_made_durable(
        feed: *mut RawPursuit,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_feed_pursuit_committed(feed: *mut RawPursuit) -> i64;
    fn crustacean_storage_feed_pursuit_reached_commit(
        feed: *mut RawPursuit,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_feed_pursuit_copy(feed: *mut RawPursuit) -> *mut RawOperation;
    fn crustacean_storage_feed_pursuit_note_fetch(feed: *mut RawPursuit);
    fn crustacean_storage_feed_pursuit_destroy(feed: *mut RawPursuit);
}

struct FlowPursuit {
    feed: NonNull<RawPursuit>,
    host: FlowHost,
}

impl FlowPursuit {
    fn raw(&self) -> *mut RawPursuit {
        self.feed.as_ptr()
    }
}

impl Drop for FlowPursuit {
    fn drop(&mut self) {
        unsafe { crustacean_storage_feed_pursuit_drop(self.raw()) };
    }
}

impl Pursuit for FlowPursuit {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn wanted(&self) -> Extent {
        unsafe { crustacean_storage_feed_pursuit_wanted(self.raw()) }.into()
    }

    fn announce(&self) {
        unsafe { crustacean_storage_feed_pursuit_announce(self.raw()) };
    }

    fn cleanup(&self) -> Option<Version> {
        Some(Version(unsafe {
            crustacean_storage_feed_pursuit_cleanup(self.raw())
        }))
        .filter(|&version| version != Version::NONE)
    }

    fn report_cleanup(&self, version: Version) {
        unsafe { crustacean_storage_feed_pursuit_report_cleanup(self.raw(), version.0) };
    }

    fn report_interruption(&self) {
        unsafe { crustacean_storage_feed_pursuit_report_interruption(self.raw()) };
    }

    fn made_durable(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_pursuit_made_durable(self.raw(), version.0) })
    }

    fn committed(&self) -> Version {
        Version(unsafe { crustacean_storage_feed_pursuit_committed(self.raw()) })
    }

    fn reached_commit(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_pursuit_reached_commit(self.raw(), version.0) })
    }

    fn copy(&self) -> Operation<Version> {
        started(unsafe { crustacean_storage_feed_pursuit_copy(self.raw()) })
            .map_ok(|version| Version(version as i64))
            .boxed_local()
    }

    fn note_fetch(&self) {
        unsafe { crustacean_storage_feed_pursuit_note_fetch(self.raw()) };
    }

    fn destroy(&self) {
        unsafe { crustacean_storage_feed_pursuit_destroy(self.raw()) };
    }
}

#[repr(C)]
pub struct RawDispatch {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_feed_dispatch_drop(feed: *mut RawDispatch);
    fn crustacean_storage_feed_dispatch_server(feed: *mut RawDispatch) -> u32;
    fn crustacean_storage_feed_dispatch_selection(feed: *mut RawDispatch) -> u32;
    fn crustacean_storage_feed_dispatch_take_slot(feed: *mut RawDispatch) -> *mut RawOperation;
    fn crustacean_storage_feed_dispatch_hold_slot(feed: *mut RawDispatch);
    fn crustacean_storage_feed_dispatch_start(feed: *mut RawDispatch);
    fn crustacean_storage_feed_dispatch_removal(feed: *mut RawDispatch) -> u32;
    fn crustacean_storage_feed_dispatch_next_removal(feed: *mut RawDispatch) -> *mut RawOperation;
    fn crustacean_storage_feed_dispatch_drop_removed(feed: *mut RawDispatch);
    fn crustacean_storage_feed_dispatch_drop_fetched(feed: *mut RawDispatch) -> Outcome;
    fn crustacean_storage_feed_dispatch_first_fetched(feed: *mut RawDispatch) -> *mut RawOperation;
    fn crustacean_storage_feed_dispatch_forget_feed_removals(feed: *mut RawDispatch);
}

struct FlowDispatch {
    feed: NonNull<RawDispatch>,
    host: FlowHost,
}

impl FlowDispatch {
    fn raw(&self) -> *mut RawDispatch {
        self.feed.as_ptr()
    }
}

impl Drop for FlowDispatch {
    fn drop(&mut self) {
        unsafe { crustacean_storage_feed_dispatch_drop(self.raw()) };
    }
}

impl Dispatch for FlowDispatch {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn server(&self) -> Server {
        match unsafe { crustacean_storage_feed_dispatch_server(self.raw()) } {
            0 => Server::Running,
            _ => Server::ShuttingDown,
        }
    }

    fn selection(&self) -> Selection {
        match unsafe { crustacean_storage_feed_dispatch_selection(self.raw()) } {
            0 => Selection::Empty,
            _ => Selection::Feeds,
        }
    }

    fn take_slot(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_dispatch_take_slot(self.raw()) })
    }

    fn hold_slot(&self) {
        unsafe { crustacean_storage_feed_dispatch_hold_slot(self.raw()) };
    }

    fn start(&self) {
        unsafe { crustacean_storage_feed_dispatch_start(self.raw()) };
    }

    fn removal(&self) -> Removal {
        match unsafe { crustacean_storage_feed_dispatch_removal(self.raw()) } {
            0 => Removal::Absent,
            _ => Removal::Pending,
        }
    }

    fn next_removal(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_dispatch_next_removal(self.raw()) })
    }

    fn drop_removed(&self) {
        unsafe { crustacean_storage_feed_dispatch_drop_removed(self.raw()) };
    }

    fn drop_fetched(&self) -> Result<usize, Fault> {
        unsafe { crustacean_storage_feed_dispatch_drop_fetched(self.raw()) }
            .result()
            .map(|count| count as usize)
    }

    fn first_fetched(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_dispatch_first_fetched(self.raw()) })
    }

    fn forget_feed_removals(&self) {
        unsafe { crustacean_storage_feed_dispatch_forget_feed_removals(self.raw()) };
    }
}

#[repr(C)]
pub struct RawSurvey {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_storage_feed_survey_drop(feed: *mut RawSurvey);
    fn crustacean_storage_feed_survey_version(feed: *mut RawSurvey) -> i64;
    fn crustacean_storage_feed_survey_reached(
        feed: *mut RawSurvey,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_feed_survey_announce(feed: *mut RawSurvey, version: i64);
    fn crustacean_storage_feed_survey_request(
        feed: *mut RawSurvey,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_storage_feed_survey_collect_leaving(feed: *mut RawSurvey);
    fn crustacean_storage_feed_survey_drop_destroyed(feed: *mut RawSurvey) -> Outcome;
    fn crustacean_storage_feed_survey_listed(feed: *mut RawSurvey, index: usize) -> RawListed;
    fn crustacean_storage_feed_survey_report(feed: *mut RawSurvey, index: usize, version: i64);
    fn crustacean_storage_feed_survey_known(feed: *mut RawSurvey, index: usize) -> RawKnown;
    fn crustacean_storage_feed_survey_create(feed: *mut RawSurvey, index: usize);
    fn crustacean_storage_feed_survey_sight(feed: *mut RawSurvey, index: usize) -> u32;
    fn crustacean_storage_feed_survey_revive(feed: *mut RawSurvey, index: usize, version: i64);
    fn crustacean_storage_feed_survey_stop(feed: *mut RawSurvey, index: usize, version: i64);
    fn crustacean_storage_feed_survey_empty(feed: *mut RawSurvey, index: usize, version: i64);
    fn crustacean_storage_feed_survey_select(feed: *mut RawSurvey, index: usize);
    fn crustacean_storage_feed_survey_describe(
        feed: *mut RawSurvey,
        index: usize,
        version: i64,
    ) -> u32;
    fn crustacean_storage_feed_survey_record(feed: *mut RawSurvey, index: usize);
    fn crustacean_storage_feed_survey_missing(feed: *mut RawSurvey, index: usize) -> RawMissing;
    fn crustacean_storage_feed_survey_destroy(feed: *mut RawSurvey, index: usize);
}

struct FlowSurvey {
    feed: NonNull<RawSurvey>,
}

impl FlowSurvey {
    fn raw(&self) -> *mut RawSurvey {
        self.feed.as_ptr()
    }
}

impl Drop for FlowSurvey {
    fn drop(&mut self) {
        unsafe { crustacean_storage_feed_survey_drop(self.raw()) };
    }
}

impl Survey for FlowSurvey {
    fn version(&self) -> Version {
        Version(unsafe { crustacean_storage_feed_survey_version(self.raw()) })
    }

    fn reached(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_survey_reached(self.raw(), version.0) })
    }

    fn announce(&self, version: Version) {
        unsafe { crustacean_storage_feed_survey_announce(self.raw(), version.0) };
    }

    fn request(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_feed_survey_request(self.raw(), version.0) })
    }

    fn collect_leaving(&self) {
        unsafe { crustacean_storage_feed_survey_collect_leaving(self.raw()) };
    }

    fn drop_destroyed(&self) -> Result<(), Fault> {
        unsafe { crustacean_storage_feed_survey_drop_destroyed(self.raw()) }.finished()
    }

    fn listed(&self, index: usize) -> Option<Listed> {
        unsafe { crustacean_storage_feed_survey_listed(self.raw(), index) }.into()
    }

    fn report(&self, index: usize, version: Version) {
        unsafe { crustacean_storage_feed_survey_report(self.raw(), index, version.0) };
    }

    fn known(&self, index: usize) -> Option<Known> {
        unsafe { crustacean_storage_feed_survey_known(self.raw(), index) }.into()
    }

    fn create(&self, index: usize) {
        unsafe { crustacean_storage_feed_survey_create(self.raw(), index) };
    }

    fn sight(&self, index: usize) -> Sighting {
        match unsafe { crustacean_storage_feed_survey_sight(self.raw(), index) } {
            0 => Sighting::Unexpected,
            _ => Sighting::Expected,
        }
    }

    fn revive(&self, index: usize, version: Version) {
        unsafe { crustacean_storage_feed_survey_revive(self.raw(), index, version.0) };
    }

    fn stop(&self, index: usize, version: Version) {
        unsafe { crustacean_storage_feed_survey_stop(self.raw(), index, version.0) };
    }

    fn empty(&self, index: usize, version: Version) {
        unsafe { crustacean_storage_feed_survey_empty(self.raw(), index, version.0) };
    }

    fn select(&self, index: usize) {
        unsafe { crustacean_storage_feed_survey_select(self.raw(), index) };
    }

    fn describe(&self, index: usize, version: Version) -> Description {
        match unsafe { crustacean_storage_feed_survey_describe(self.raw(), index, version.0) } {
            0 => Description::Current,
            _ => Description::Changed,
        }
    }

    fn record(&self, index: usize) {
        unsafe { crustacean_storage_feed_survey_record(self.raw(), index) };
    }

    fn missing(&self, index: usize) -> Option<Missing> {
        unsafe { crustacean_storage_feed_survey_missing(self.raw(), index) }.into()
    }

    fn destroy(&self, index: usize) {
        unsafe { crustacean_storage_feed_survey_destroy(self.raw(), index) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_feed_copy_run(
    feed: NonNull<RawCopying>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let feed = FlowCopying {
        feed,
        host: FlowHost {
            id: unsafe { *server },
        },
    };
    completion.run::<u64>(copy_feed(feed).map_ok(|version| version.0 as u64))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_feed_pursuit_run(
    feed: NonNull<RawPursuit>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let feed = FlowPursuit {
        feed,
        host: FlowHost {
            id: unsafe { *server },
        },
    };
    completion.run::<u64>(pursue_feed(feed).map_ok(|version| version.0 as u64))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_feed_dispatch_run(
    feed: NonNull<RawDispatch>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let feed = FlowDispatch {
        feed,
        host: FlowHost {
            id: unsafe { *server },
        },
    };
    completion.run::<()>(dispatch_feeds(feed))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_feed_survey_run(
    feed: NonNull<RawSurvey>,
    completion: RawCompletion,
) -> u64 {
    let feed = FlowSurvey { feed };
    completion.run::<()>(survey_feeds(feed))
}
