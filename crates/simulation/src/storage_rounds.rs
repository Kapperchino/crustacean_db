use std::{
    ffi::{CStr, c_char},
    ptr::NonNull,
};

use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage_server::{
    durability::{
        Amount, Budget, Errand, Feed, Progress, Reporting, Rest, Sharing, Store, Tuning, Written,
        make_durable,
    },
    feed_copy::Custody,
};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
};

#[repr(C)]
pub struct RawRounds {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawTuning {
    commit_bytes: i64,
    remembered_commits: usize,
    commit_reports: f64,
    engine_reports: f64,
    shares_budget: u32,
    reports_late_commits: u32,
    reports_late_engine_work: u32,
}

#[repr(C)]
struct RawVersions {
    oldest: i64,
    durable: i64,
    desired: i64,
    reboots_after: i64,
}

#[repr(C)]
struct RawWritten {
    reached: i64,
    left: i64,
    complete: u32,
}

#[repr(C)]
struct RawFeed {
    fetched: i64,
    durably_fetched: i64,
    stored: i64,
    cleaned_at: i64,
    known: u32,
    leaving: u32,
    cleaned: u32,
}

unsafe extern "C-unwind" {
    fn crustacean_storage_rounds_drop(rounds: *mut RawRounds);
    fn crustacean_storage_rounds_tuning(rounds: *mut RawRounds) -> RawTuning;
    fn crustacean_storage_rounds_versions(rounds: *mut RawRounds) -> RawVersions;
    fn crustacean_storage_rounds_disabled_until(rounds: *mut RawRounds) -> f64;
    fn crustacean_storage_rounds_budget_used(rounds: *mut RawRounds) -> u32;
    fn crustacean_storage_rounds_grant(rounds: *mut RawRounds, bytes: i64);
    fn crustacean_storage_rounds_renew_budget(rounds: *mut RawRounds);
    fn crustacean_storage_rounds_needed(rounds: *mut RawRounds, version: i64) -> *mut RawOperation;
    fn crustacean_storage_rounds_rested(rounds: *mut RawRounds) -> *mut RawOperation;
    fn crustacean_storage_rounds_rest(rounds: *mut RawRounds, until_next_commit: u32);
    fn crustacean_storage_rounds_open(rounds: *mut RawRounds);
    fn crustacean_storage_rounds_close(rounds: *mut RawRounds, outcome: Outcome);
    fn crustacean_storage_rounds_drop_stale_checkpoints(rounds: *mut RawRounds, version: i64);
    fn crustacean_storage_rounds_next(rounds: *mut RawRounds, errand: Errand) -> i64;
    fn crustacean_storage_rounds_add_ranges(rounds: *mut RawRounds) -> *mut RawOperation;
    fn crustacean_storage_rounds_map_added(rounds: *mut RawRounds);
    fn crustacean_storage_rounds_unmap_removed(rounds: *mut RawRounds);
    fn crustacean_storage_rounds_remove_ranges(rounds: *mut RawRounds);
    fn crustacean_storage_rounds_create_checkpoints(rounds: *mut RawRounds) -> *mut RawOperation;
    fn crustacean_storage_rounds_forget_checkpoints(rounds: *mut RawRounds);
    fn crustacean_storage_rounds_write(
        rounds: *mut RawRounds,
        after: i64,
        until: i64,
        left: i64,
        amount: Amount,
    ) -> RawWritten;
    fn crustacean_storage_rounds_forget(rounds: *mut RawRounds, version: i64) -> *mut RawOperation;
    fn crustacean_storage_rounds_write_moved(rounds: *mut RawRounds, after: i64, until: i64);
    fn crustacean_storage_rounds_record(rounds: *mut RawRounds, version: i64);
    fn crustacean_storage_rounds_changed_feeds(rounds: *mut RawRounds, version: i64) -> usize;
    fn crustacean_storage_rounds_feed(rounds: *mut RawRounds, index: usize) -> RawFeed;
    fn crustacean_storage_rounds_write_feed(
        rounds: *mut RawRounds,
        index: usize,
        after: i64,
        until: i64,
    ) -> usize;
    fn crustacean_storage_rounds_feed_reached(rounds: *mut RawRounds, index: usize, version: i64);
    fn crustacean_storage_rounds_fetch_continues(rounds: *mut RawRounds, index: usize);
    fn crustacean_storage_rounds_trim_feed(rounds: *mut RawRounds, index: usize, version: i64);
    fn crustacean_storage_rounds_feed_durably_fetched(
        rounds: *mut RawRounds,
        index: usize,
        version: i64,
    );
    fn crustacean_storage_rounds_feed_fetch_ended(rounds: *mut RawRounds, index: usize);
    fn crustacean_storage_rounds_drop_cleaned_feeds(rounds: *mut RawRounds, version: i64);
    fn crustacean_storage_rounds_count_feed_mutations(rounds: *mut RawRounds, count: usize);
    fn crustacean_storage_rounds_written(rounds: *mut RawRounds, seconds: f64, version: i64)
    -> i64;
    fn crustacean_storage_rounds_can_commit(rounds: *mut RawRounds) -> *mut RawOperation;
    fn crustacean_storage_rounds_commit(rounds: *mut RawRounds) -> i64;
    fn crustacean_storage_rounds_committed(rounds: *mut RawRounds) -> *mut RawOperation;
    fn crustacean_storage_rounds_fetched_bytes(rounds: *mut RawRounds) -> i64;
    fn crustacean_storage_rounds_reports_engine_work(rounds: *mut RawRounds) -> u32;
    fn crustacean_storage_rounds_report_engine_work(rounds: *mut RawRounds, reason: *const c_char);
    fn crustacean_storage_rounds_commit_took(rounds: *mut RawRounds, seconds: f64);
    fn crustacean_storage_rounds_lock(rounds: *mut RawRounds) -> *mut RawOperation;
    fn crustacean_storage_rounds_unlock(rounds: *mut RawRounds);
    fn crustacean_storage_rounds_release_log(rounds: *mut RawRounds);
    fn crustacean_storage_rounds_advance(rounds: *mut RawRounds, version: i64) -> u32;
    fn crustacean_storage_rounds_advancing_took(rounds: *mut RawRounds, seconds: f64);
}

fn known(version: i64) -> Option<Version> {
    Some(Version(version)).filter(|version| version.0 != -1)
}

fn reporting(raw: u32) -> Reporting {
    match raw {
        0 => Reporting::Off,
        _ => Reporting::On,
    }
}

fn progress(complete: u32) -> Progress {
    match complete {
        0 => Progress::Partial,
        _ => Progress::Complete,
    }
}

impl From<RawFeed> for Option<Feed> {
    fn from(raw: RawFeed) -> Self {
        (raw.known != 0).then(|| Feed {
            fetched: known(raw.fetched),
            durably_fetched: Version(raw.durably_fetched),
            stored: Version(raw.stored),
            custody: match raw.leaving {
                0 => Custody::Kept,
                _ => Custody::Leaving,
            },
            cleaned_at: (raw.cleaned != 0).then_some(Version(raw.cleaned_at)),
        })
    }
}

struct FlowRounds {
    rounds: NonNull<RawRounds>,
    host: FlowHost,
}

impl FlowRounds {
    fn raw(&self) -> *mut RawRounds {
        self.rounds.as_ptr()
    }

    fn versions(&self) -> RawVersions {
        unsafe { crustacean_storage_rounds_versions(self.raw()) }
    }
}

impl Drop for FlowRounds {
    fn drop(&mut self) {
        unsafe { crustacean_storage_rounds_drop(self.raw()) };
    }
}

impl Store for FlowRounds {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn tuning(&self) -> Tuning {
        let raw = unsafe { crustacean_storage_rounds_tuning(self.raw()) };
        Tuning {
            commit_bytes: raw.commit_bytes,
            remembered_commits: raw.remembered_commits,
            budget: match raw.shares_budget {
                0 => Sharing::Separate,
                _ => Sharing::Shared,
            },
            late_commits: reporting(raw.reports_late_commits),
            late_engine_work: reporting(raw.reports_late_engine_work),
            commit_reports: raw.commit_reports,
            engine_reports: raw.engine_reports,
        }
    }

    fn oldest(&self) -> Version {
        Version(self.versions().oldest)
    }

    fn durable(&self) -> Version {
        Version(self.versions().durable)
    }

    fn desired(&self) -> Version {
        Version(self.versions().desired)
    }

    fn reboots_after(&self) -> Version {
        Version(self.versions().reboots_after)
    }

    fn disabled_until(&self) -> f64 {
        unsafe { crustacean_storage_rounds_disabled_until(self.raw()) }
    }

    fn budget(&self) -> Budget {
        match unsafe { crustacean_storage_rounds_budget_used(self.raw()) } {
            0 => Budget::Left,
            _ => Budget::Used,
        }
    }

    fn grant(&self, bytes: i64) {
        unsafe { crustacean_storage_rounds_grant(self.raw(), bytes) };
    }

    fn renew_budget(&self) {
        unsafe { crustacean_storage_rounds_renew_budget(self.raw()) };
    }

    fn needed(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_rounds_needed(self.raw(), version.0) })
    }

    fn rested(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_rounds_rested(self.raw()) })
    }

    fn rest(&self, rest: Rest) {
        let until_next_commit = u32::from(rest == Rest::UntilNextCommit);
        unsafe { crustacean_storage_rounds_rest(self.raw(), until_next_commit) };
    }

    fn open_round(&self) {
        unsafe { crustacean_storage_rounds_open(self.raw()) };
    }

    fn close_round(&self, outcome: Result<(), Fault>) {
        let outcome = Outcome::from(outcome.map(|()| 0));
        unsafe { crustacean_storage_rounds_close(self.raw(), outcome) };
    }

    fn drop_stale_checkpoints(&self, version: Version) {
        unsafe { crustacean_storage_rounds_drop_stale_checkpoints(self.raw(), version.0) };
    }

    fn next(&self, errand: Errand) -> Option<Version> {
        known(unsafe { crustacean_storage_rounds_next(self.raw(), errand) })
    }

    fn add_ranges(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_rounds_add_ranges(self.raw()) })
    }

    fn map_added_ranges(&self) {
        unsafe { crustacean_storage_rounds_map_added(self.raw()) };
    }

    fn unmap_removed_ranges(&self) {
        unsafe { crustacean_storage_rounds_unmap_removed(self.raw()) };
    }

    fn remove_ranges(&self) {
        unsafe { crustacean_storage_rounds_remove_ranges(self.raw()) };
    }

    fn create_checkpoints(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_rounds_create_checkpoints(self.raw()) })
    }

    fn forget_checkpoints(&self) {
        unsafe { crustacean_storage_rounds_forget_checkpoints(self.raw()) };
    }

    fn write(&self, after: Version, until: Version, left: i64, amount: Amount) -> Written {
        let raw =
            unsafe { crustacean_storage_rounds_write(self.raw(), after.0, until.0, left, amount) };
        Written {
            reached: Version(raw.reached),
            left: raw.left,
            progress: progress(raw.complete),
        }
    }

    fn forget(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_storage_rounds_forget(self.raw(), version.0) })
    }

    fn write_moved(&self, after: Version, until: Version) {
        unsafe { crustacean_storage_rounds_write_moved(self.raw(), after.0, until.0) };
    }

    fn record(&self, version: Version) {
        unsafe { crustacean_storage_rounds_record(self.raw(), version.0) };
    }

    fn changed_feeds(&self, version: Version) -> usize {
        unsafe { crustacean_storage_rounds_changed_feeds(self.raw(), version.0) }
    }

    fn feed(&self, index: usize) -> Option<Feed> {
        unsafe { crustacean_storage_rounds_feed(self.raw(), index) }.into()
    }

    fn write_feed(&self, index: usize, after: Version, until: Version) -> usize {
        unsafe { crustacean_storage_rounds_write_feed(self.raw(), index, after.0, until.0) }
    }

    fn feed_reached(&self, index: usize, version: Version) {
        unsafe { crustacean_storage_rounds_feed_reached(self.raw(), index, version.0) };
    }

    fn fetch_continues(&self, index: usize) {
        unsafe { crustacean_storage_rounds_fetch_continues(self.raw(), index) };
    }

    fn trim_feed(&self, index: usize, version: Version) {
        unsafe { crustacean_storage_rounds_trim_feed(self.raw(), index, version.0) };
    }

    fn feed_durably_fetched(&self, index: usize, version: Version) {
        unsafe { crustacean_storage_rounds_feed_durably_fetched(self.raw(), index, version.0) };
    }

    fn feed_fetch_ended(&self, index: usize) {
        unsafe { crustacean_storage_rounds_feed_fetch_ended(self.raw(), index) };
    }

    fn drop_cleaned_feeds(&self, version: Version) {
        unsafe { crustacean_storage_rounds_drop_cleaned_feeds(self.raw(), version.0) };
    }

    fn count_feed_mutations(&self, count: usize) {
        unsafe { crustacean_storage_rounds_count_feed_mutations(self.raw(), count) };
    }

    fn written(&self, seconds: f64, version: Version) -> i64 {
        unsafe { crustacean_storage_rounds_written(self.raw(), seconds, version.0) }
    }

    fn can_commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_rounds_can_commit(self.raw()) })
    }

    fn commit(&self) -> i64 {
        unsafe { crustacean_storage_rounds_commit(self.raw()) }
    }

    fn committed(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_rounds_committed(self.raw()) })
    }

    fn fetched_bytes(&self) -> i64 {
        unsafe { crustacean_storage_rounds_fetched_bytes(self.raw()) }
    }

    fn engine_reports_its_work(&self) -> Reporting {
        reporting(unsafe { crustacean_storage_rounds_reports_engine_work(self.raw()) })
    }

    fn report_engine_work(&self, reason: &'static CStr) {
        unsafe { crustacean_storage_rounds_report_engine_work(self.raw(), reason.as_ptr()) };
    }

    fn commit_took(&self, seconds: f64) {
        unsafe { crustacean_storage_rounds_commit_took(self.raw(), seconds) };
    }

    fn lock(&self) -> Operation<()> {
        finished(unsafe { crustacean_storage_rounds_lock(self.raw()) })
    }

    fn unlock(&self) {
        unsafe { crustacean_storage_rounds_unlock(self.raw()) };
    }

    fn release_log(&self) {
        unsafe { crustacean_storage_rounds_release_log(self.raw()) };
    }

    fn advance(&self, version: Version) -> Progress {
        progress(unsafe { crustacean_storage_rounds_advance(self.raw(), version.0) })
    }

    fn advancing_took(&self, seconds: f64) {
        unsafe { crustacean_storage_rounds_advancing_took(self.raw(), seconds) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_rounds_run(
    rounds: NonNull<RawRounds>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let store = FlowRounds {
        rounds,
        host: FlowHost {
            id: unsafe { *server },
        },
    };
    completion.run::<()>(async move { match make_durable(store).await? {} })
}
