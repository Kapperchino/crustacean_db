use std::{ffi::c_void, ptr::NonNull};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage_server::{
    cache::{
        pulling::{Pulling, pull},
        updating::{Epochs, Notice, Order, Turn, Updater},
        upkeep::{
            CacheDesk, Compacting, Opening, Question, Registering, Registration, compact, open,
            serve, stay_registered,
        },
        warming::{self, Phase, Reply, Warming, warm},
    },
    feed_copy::Custody,
    foresight::{Backing, Unbacked},
    intake::Contents,
    shard_assignment::{
        Availability, Difference, Fetching, Holding, Reassignment, Shards, Stretch, Territory,
        reassign,
    },
    window::Window,
};
use futures::TryFutureExt;

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    foresight::{RawMutation, RawReceiver, Request},
    host::FlowHost,
    memory::{Items, Span},
    storage_assignment::RawReassignment,
    storage_feeds::failed,
};

#[repr(C)]
pub struct RawWarming {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_cache_warmup_drop(source: *mut RawWarming);
    fn crustacean_cache_warmup_started(source: *mut RawWarming) -> *mut RawOperation;
    fn crustacean_cache_warmup_check(source: *mut RawWarming) -> Outcome;
    fn crustacean_cache_warmup_last_available(source: *mut RawWarming) -> Outcome;
    fn crustacean_cache_warmup_oldest(source: *mut RawWarming) -> i64;
    fn crustacean_cache_warmup_version(source: *mut RawWarming) -> i64;
    fn crustacean_cache_warmup_forgotten(
        source: *mut RawWarming,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_cache_warmup_report_settled(source: *mut RawWarming);
    fn crustacean_cache_warmup_take_slot(source: *mut RawWarming) -> *mut RawOperation;
    fn crustacean_cache_warmup_hold_slot(source: *mut RawWarming);
    fn crustacean_cache_warmup_release_slot(source: *mut RawWarming);
    fn crustacean_cache_warmup_lock(source: *mut RawWarming) -> *mut RawOperation;
    fn crustacean_cache_warmup_unlock(source: *mut RawWarming);
    fn crustacean_cache_warmup_enter(source: *mut RawWarming, phase: u32);
    fn crustacean_cache_warmup_report_unblocked(source: *mut RawWarming, version: i64);
    fn crustacean_cache_warmup_open_read(source: *mut RawWarming, version: i64) -> Outcome;
    fn crustacean_cache_warmup_read(source: *mut RawWarming) -> *mut RawOperation;
    fn crustacean_cache_warmup_reply(source: *mut RawWarming) -> u32;
    fn crustacean_cache_warmup_keep_last(source: *mut RawWarming);
    fn crustacean_cache_warmup_keep_part(source: *mut RawWarming) -> Outcome;
    fn crustacean_cache_warmup_read_from_mark(source: *mut RawWarming);
    fn crustacean_cache_warmup_read_past_last(source: *mut RawWarming);
    fn crustacean_cache_warmup_has_progressed(source: *mut RawWarming) -> u32;
    fn crustacean_cache_warmup_cut_short(source: *mut RawWarming);
    fn crustacean_cache_warmup_contents(source: *mut RawWarming) -> u32;
    fn crustacean_cache_warmup_count_block(source: *mut RawWarming, version: i64);
    fn crustacean_cache_warmup_rows(source: *mut RawWarming) -> usize;
    fn crustacean_cache_warmup_store(
        source: *mut RawWarming,
        index: usize,
        version: i64,
    ) -> Outcome;
    fn crustacean_cache_warmup_report_overflow(source: *mut RawWarming);
    fn crustacean_cache_warmup_lingering(source: *mut RawWarming) -> *mut RawOperation;
    fn crustacean_cache_warmup_report_failed_block(source: *mut RawWarming, fault: Outcome);
    fn crustacean_cache_warmup_forget_updates(source: *mut RawWarming, through: i64);
    fn crustacean_cache_warmup_ignore_locality(source: *mut RawWarming);
    fn crustacean_cache_warmup_report_attempts(
        source: *mut RawWarming,
        count: u32,
        last: i64,
        next: i64,
    );
    fn crustacean_cache_warmup_retry_delay(source: *mut RawWarming) -> f64;
    fn crustacean_cache_warmup_complete(source: *mut RawWarming);
    fn crustacean_cache_warmup_turn_in_update(source: *mut RawWarming) -> *mut RawOperation;
    fn crustacean_cache_warmup_transfer(source: *mut RawWarming, version: i64) -> Outcome;
    fn crustacean_cache_warmup_finish(source: *mut RawWarming) -> Outcome;
    fn crustacean_cache_warmup_discard_fetched(source: *mut RawWarming);
    fn crustacean_cache_warmup_discard_applied(source: *mut RawWarming);
    fn crustacean_cache_warmup_fail(source: *mut RawWarming, fault: Outcome);
}

struct FlowWarming {
    source: NonNull<RawWarming>,
    host: FlowHost,
}

impl FlowWarming {
    fn raw(&self) -> *mut RawWarming {
        self.source.as_ptr()
    }
}

impl Drop for FlowWarming {
    fn drop(&mut self) {
        unsafe { crustacean_cache_warmup_drop(self.raw()) };
    }
}

impl Warming for FlowWarming {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn started(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_warmup_started(self.raw()) })
    }

    fn check(&self) -> Result<(), Fault> {
        unsafe { crustacean_cache_warmup_check(self.raw()) }.finished()
    }

    fn last_available(&self) -> Result<Version, Fault> {
        unsafe { crustacean_cache_warmup_last_available(self.raw()) }
            .result()
            .map(|version| Version(version as i64))
    }

    fn oldest(&self) -> Version {
        Version(unsafe { crustacean_cache_warmup_oldest(self.raw()) })
    }

    fn version(&self) -> Version {
        Version(unsafe { crustacean_cache_warmup_version(self.raw()) })
    }

    fn forgotten(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_cache_warmup_forgotten(self.raw(), version.0) })
    }

    fn report_settled(&self) {
        unsafe { crustacean_cache_warmup_report_settled(self.raw()) };
    }

    fn take_slot(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_warmup_take_slot(self.raw()) })
    }

    fn hold_slot(&self) {
        unsafe { crustacean_cache_warmup_hold_slot(self.raw()) };
    }

    fn release_slot(&self) {
        unsafe { crustacean_cache_warmup_release_slot(self.raw()) };
    }

    fn lock(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_warmup_lock(self.raw()) })
    }

    fn unlock(&self) {
        unsafe { crustacean_cache_warmup_unlock(self.raw()) };
    }

    fn enter(&self, phase: Phase) {
        unsafe { crustacean_cache_warmup_enter(self.raw(), phase as u32) };
    }

    fn report_unblocked(&self, version: Version) {
        unsafe { crustacean_cache_warmup_report_unblocked(self.raw(), version.0) };
    }

    fn open_read(&self, version: Version) -> Result<(), Fault> {
        unsafe { crustacean_cache_warmup_open_read(self.raw(), version.0) }.finished()
    }

    fn read(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_warmup_read(self.raw()) })
    }

    fn reply(&self) -> Reply {
        match unsafe { crustacean_cache_warmup_reply(self.raw()) } {
            0 => Reply::Last,
            1 => Reply::ReadThrough,
            _ => Reply::Partial,
        }
    }

    fn keep_last(&self) {
        unsafe { crustacean_cache_warmup_keep_last(self.raw()) };
    }

    fn keep_part(&self) -> Result<(), Fault> {
        unsafe { crustacean_cache_warmup_keep_part(self.raw()) }.finished()
    }

    fn read_from_mark(&self) {
        unsafe { crustacean_cache_warmup_read_from_mark(self.raw()) };
    }

    fn read_past_last(&self) {
        unsafe { crustacean_cache_warmup_read_past_last(self.raw()) };
    }

    fn has_progressed(&self) -> bool {
        let raw = unsafe { crustacean_cache_warmup_has_progressed(self.raw()) };
        raw != 0
    }

    fn cut_short(&self) {
        unsafe { crustacean_cache_warmup_cut_short(self.raw()) };
    }

    fn contents(&self) -> warming::Contents {
        match unsafe { crustacean_cache_warmup_contents(self.raw()) } {
            0 => warming::Contents::Whole,
            _ => warming::Contents::Cut,
        }
    }

    fn count_block(&self, version: Version) {
        unsafe { crustacean_cache_warmup_count_block(self.raw(), version.0) };
    }

    fn rows(&self) -> usize {
        unsafe { crustacean_cache_warmup_rows(self.raw()) }
    }

    fn store(&self, index: usize, version: Version) -> Result<(), Fault> {
        unsafe { crustacean_cache_warmup_store(self.raw(), index, version.0) }.finished()
    }

    fn report_overflow(&self) {
        unsafe { crustacean_cache_warmup_report_overflow(self.raw()) };
    }

    fn lingering(&self) -> Option<Operation<()>> {
        NonNull::new(unsafe { crustacean_cache_warmup_lingering(self.raw()) })
            .map(|operation| finished(operation.as_ptr()))
    }

    fn report_failed_block(&self, fault: &Fault) {
        unsafe { crustacean_cache_warmup_report_failed_block(self.raw(), failed(fault)) };
    }

    fn forget_updates(&self, through: Version) {
        unsafe { crustacean_cache_warmup_forget_updates(self.raw(), through.0) };
    }

    fn ignore_locality(&self) {
        unsafe { crustacean_cache_warmup_ignore_locality(self.raw()) };
    }

    fn report_attempts(&self, count: u32, last: Version, next: Version) {
        unsafe { crustacean_cache_warmup_report_attempts(self.raw(), count, last.0, next.0) };
    }

    fn retry_delay(&self) -> f64 {
        unsafe { crustacean_cache_warmup_retry_delay(self.raw()) }
    }

    fn complete(&self) {
        unsafe { crustacean_cache_warmup_complete(self.raw()) };
    }

    fn turn_in_update(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_warmup_turn_in_update(self.raw()) })
    }

    fn transfer(&self, version: Version) -> Result<(), Fault> {
        unsafe { crustacean_cache_warmup_transfer(self.raw(), version.0) }.finished()
    }

    fn finish(&self) -> Result<(), Fault> {
        unsafe { crustacean_cache_warmup_finish(self.raw()) }.finished()
    }

    fn discard_fetched(&self) {
        unsafe { crustacean_cache_warmup_discard_fetched(self.raw()) };
    }

    fn discard_applied(&self) {
        unsafe { crustacean_cache_warmup_discard_applied(self.raw()) };
    }

    fn fail(&self, fault: &Fault) {
        unsafe { crustacean_cache_warmup_fail(self.raw(), failed(fault)) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cache_warmup_run(
    source: NonNull<RawWarming>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let source = FlowWarming {
        source,
        host: FlowHost {
            id: unsafe { *server },
        },
    };
    completion.run::<()>(warm(source))
}

#[repr(C)]
pub struct RawPulling {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_cache_pull_drop(source: *mut RawPulling);
    fn crustacean_cache_pull_count_batch(source: *mut RawPulling);
    fn crustacean_cache_pull_more(source: *mut RawPulling) -> *mut RawOperation;
    fn crustacean_cache_pull_log_changed(source: *mut RawPulling) -> *mut RawOperation;
    fn crustacean_cache_pull_follow_log(source: *mut RawPulling);
    fn crustacean_cache_pull_acknowledge(source: *mut RawPulling) -> Outcome;
    fn crustacean_cache_pull_lock(source: *mut RawPulling) -> *mut RawOperation;
    fn crustacean_cache_pull_hold(source: *mut RawPulling);
    fn crustacean_cache_pull_report_slow_lock(source: *mut RawPulling, seconds: f64);
    fn crustacean_cache_pull_prepare(source: *mut RawPulling);
    fn crustacean_cache_pull_epoch(source: *mut RawPulling) -> u64;
    fn crustacean_cache_pull_survey(source: *mut RawPulling) -> Outcome;
    fn crustacean_cache_pull_find_keys(source: *mut RawPulling) -> *mut RawOperation;
    fn crustacean_cache_pull_adopt_keys(source: *mut RawPulling);
    fn crustacean_cache_pull_finish_fetches(source: *mut RawPulling);
    fn crustacean_cache_pull_start_applying(source: *mut RawPulling) -> Outcome;
    fn crustacean_cache_pull_changes(source: *mut RawPulling) -> usize;
    fn crustacean_cache_pull_apply_change(source: *mut RawPulling, change: usize) -> Outcome;
    fn crustacean_cache_pull_start_messages(source: *mut RawPulling);
    fn crustacean_cache_pull_message(source: *mut RawPulling) -> i64;
    fn crustacean_cache_pull_count_version(source: *mut RawPulling);
    fn crustacean_cache_pull_apply_message(source: *mut RawPulling, version: i64) -> Outcome;
    fn crustacean_cache_pull_end_of_messages(source: *mut RawPulling) -> i64;
    fn crustacean_cache_pull_last_with_data(source: *mut RawPulling, version: i64);
    fn crustacean_cache_pull_finish_applying(source: *mut RawPulling);
    fn crustacean_cache_pull_version(source: *mut RawPulling) -> i64;
    fn crustacean_cache_pull_publish(source: *mut RawPulling, version: i64) -> Outcome;
    fn crustacean_cache_pull_check(source: *mut RawPulling) -> Outcome;
    fn crustacean_cache_pull_finish(source: *mut RawPulling);
    fn crustacean_cache_pull_report_failure(source: *mut RawPulling, fault: Outcome);
}

struct FlowPulling {
    source: NonNull<RawPulling>,
    host: FlowHost,
}

impl FlowPulling {
    fn raw(&self) -> *mut RawPulling {
        self.source.as_ptr()
    }
}

impl Drop for FlowPulling {
    fn drop(&mut self) {
        unsafe { crustacean_cache_pull_drop(self.raw()) };
    }
}

impl Pulling for FlowPulling {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn count_batch(&self) {
        unsafe { crustacean_cache_pull_count_batch(self.raw()) };
    }

    fn more(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_pull_more(self.raw()) })
    }

    fn log_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_pull_log_changed(self.raw()) })
    }

    fn follow_log(&self) {
        unsafe { crustacean_cache_pull_follow_log(self.raw()) };
    }

    fn acknowledge(&self) -> Result<(), Fault> {
        unsafe { crustacean_cache_pull_acknowledge(self.raw()) }.finished()
    }

    fn lock(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_pull_lock(self.raw()) })
    }

    fn hold(&self) {
        unsafe { crustacean_cache_pull_hold(self.raw()) };
    }

    fn report_slow_lock(&self, seconds: f64) {
        unsafe { crustacean_cache_pull_report_slow_lock(self.raw(), seconds) };
    }

    fn prepare(&self) {
        unsafe { crustacean_cache_pull_prepare(self.raw()) };
    }

    fn epoch(&self) -> u64 {
        unsafe { crustacean_cache_pull_epoch(self.raw()) }
    }

    fn survey(&self) -> Result<Contents, Fault> {
        unsafe { crustacean_cache_pull_survey(self.raw()) }
            .result()
            .map(|contents| match contents {
                0 => Contents::Encrypted,
                1 => Contents::Settled,
                _ => Contents::Ordinary,
            })
    }

    fn find_keys(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_pull_find_keys(self.raw()) })
    }

    fn adopt_keys(&self) {
        unsafe { crustacean_cache_pull_adopt_keys(self.raw()) };
    }

    fn finish_fetches(&self) {
        unsafe { crustacean_cache_pull_finish_fetches(self.raw()) };
    }

    fn start_applying(&self) -> Result<(), Fault> {
        unsafe { crustacean_cache_pull_start_applying(self.raw()) }.finished()
    }

    fn changes(&self) -> usize {
        unsafe { crustacean_cache_pull_changes(self.raw()) }
    }

    fn apply_change(&self, change: usize) -> Result<usize, Fault> {
        unsafe { crustacean_cache_pull_apply_change(self.raw(), change) }
            .result()
            .map(|count| count as usize)
    }

    fn start_messages(&self) {
        unsafe { crustacean_cache_pull_start_messages(self.raw()) };
    }

    fn message(&self) -> Option<Version> {
        Some(Version(unsafe {
            crustacean_cache_pull_message(self.raw())
        }))
        .filter(|&version| version != Version::NONE)
    }

    fn count_version(&self) {
        unsafe { crustacean_cache_pull_count_version(self.raw()) };
    }

    fn apply_message(&self, version: Option<Version>) -> Result<(), Fault> {
        unsafe {
            crustacean_cache_pull_apply_message(self.raw(), version.unwrap_or(Version::NONE).0)
        }
        .finished()
    }

    fn end_of_messages(&self) -> Version {
        Version(unsafe { crustacean_cache_pull_end_of_messages(self.raw()) })
    }

    fn last_with_data(&self, version: Version) {
        unsafe { crustacean_cache_pull_last_with_data(self.raw(), version.0) };
    }

    fn finish_applying(&self) {
        unsafe { crustacean_cache_pull_finish_applying(self.raw()) };
    }

    fn version(&self) -> Version {
        Version(unsafe { crustacean_cache_pull_version(self.raw()) })
    }

    fn publish(&self, version: Version) -> Result<(), Fault> {
        unsafe { crustacean_cache_pull_publish(self.raw(), version.0) }.finished()
    }

    fn check(&self) -> Result<(), Fault> {
        unsafe { crustacean_cache_pull_check(self.raw()) }.finished()
    }

    fn finish(&self) {
        unsafe { crustacean_cache_pull_finish(self.raw()) };
    }

    fn report_failure(&self, fault: &Fault) {
        unsafe { crustacean_cache_pull_report_failure(self.raw(), failed(fault)) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cache_pull_run(
    source: NonNull<RawPulling>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let source = FlowPulling {
        source,
        host: FlowHost {
            id: unsafe { *server },
        },
    };
    completion.run::<()>(pull(source).map_ok(|never| match never {}))
}

#[repr(C)]
pub struct RawCompacting {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_cache_compaction_drop(source: *mut RawCompacting);
    fn crustacean_cache_compaction_wanted(source: *mut RawCompacting) -> *mut RawOperation;
    fn crustacean_cache_compaction_compact(source: *mut RawCompacting) -> *mut RawOperation;
    fn crustacean_cache_compaction_finish(source: *mut RawCompacting);
}

struct FlowCompacting {
    source: NonNull<RawCompacting>,
    host: FlowHost,
}

impl FlowCompacting {
    fn raw(&self) -> *mut RawCompacting {
        self.source.as_ptr()
    }
}

impl Drop for FlowCompacting {
    fn drop(&mut self) {
        unsafe { crustacean_cache_compaction_drop(self.raw()) };
    }
}

impl Compacting for FlowCompacting {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn wanted(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_compaction_wanted(self.raw()) })
    }

    fn compact(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_compaction_compact(self.raw()) })
    }

    fn finish(&self) {
        unsafe { crustacean_cache_compaction_finish(self.raw()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cache_compaction_run(
    source: NonNull<RawCompacting>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let source = FlowCompacting {
        source,
        host: FlowHost {
            id: unsafe { *server },
        },
    };
    completion.run::<()>(compact(source).map_ok(|never| match never {}))
}

#[repr(C)]
pub struct RawOpening {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_cache_opening_drop(source: *mut RawOpening);
    fn crustacean_cache_opening_read(source: *mut RawOpening) -> *mut RawOperation;
    fn crustacean_cache_opening_apply(source: *mut RawOpening) -> Outcome;
    fn crustacean_cache_opening_retry(source: *mut RawOpening, fault: Outcome)
    -> *mut RawOperation;
    fn crustacean_cache_opening_fail(source: *mut RawOpening, fault: Outcome);
}

struct FlowOpening {
    source: NonNull<RawOpening>,
}

impl FlowOpening {
    fn raw(&self) -> *mut RawOpening {
        self.source.as_ptr()
    }
}

impl Drop for FlowOpening {
    fn drop(&mut self) {
        unsafe { crustacean_cache_opening_drop(self.raw()) };
    }
}

impl Opening for FlowOpening {
    fn read(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_opening_read(self.raw()) })
    }

    fn apply(&self) -> Result<(), Fault> {
        unsafe { crustacean_cache_opening_apply(self.raw()) }.finished()
    }

    fn retry(&self, fault: &Fault) -> Operation<()> {
        finished(unsafe { crustacean_cache_opening_retry(self.raw(), failed(fault)) })
    }

    fn fail(&self, fault: &Fault) {
        unsafe { crustacean_cache_opening_fail(self.raw(), failed(fault)) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cache_opening_run(
    source: NonNull<RawOpening>,
    completion: RawCompletion,
) -> u64 {
    let source = FlowOpening { source };
    completion.run::<()>(open(source))
}

#[repr(C)]
pub struct RawRegistering {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_cache_registration_drop(source: *mut RawRegistering);
    fn crustacean_cache_registration_look_up(source: *mut RawRegistering) -> *mut RawOperation;
    fn crustacean_cache_registration_registration(source: *mut RawRegistering) -> u32;
    fn crustacean_cache_registration_register(source: *mut RawRegistering) -> *mut RawOperation;
    fn crustacean_cache_registration_reset(source: *mut RawRegistering);
    fn crustacean_cache_registration_retry(
        source: *mut RawRegistering,
        fault: Outcome,
    ) -> *mut RawOperation;
}

struct FlowRegistering {
    source: NonNull<RawRegistering>,
    host: FlowHost,
}

impl FlowRegistering {
    fn raw(&self) -> *mut RawRegistering {
        self.source.as_ptr()
    }
}

impl Drop for FlowRegistering {
    fn drop(&mut self) {
        unsafe { crustacean_cache_registration_drop(self.raw()) };
    }
}

impl Registering for FlowRegistering {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn look_up(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_registration_look_up(self.raw()) })
    }

    fn registration(&self) -> Registration {
        match unsafe { crustacean_cache_registration_registration(self.raw()) } {
            0 => Registration::Present,
            _ => Registration::Missing,
        }
    }

    fn register(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_registration_register(self.raw()) })
    }

    fn reset(&self) {
        unsafe { crustacean_cache_registration_reset(self.raw()) };
    }

    fn retry(&self, fault: &Fault) -> Operation<()> {
        finished(unsafe { crustacean_cache_registration_retry(self.raw(), failed(fault)) })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cache_registration_run(
    source: NonNull<RawRegistering>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let source = FlowRegistering {
        source,
        host: FlowHost {
            id: unsafe { *server },
        },
    };
    completion.run::<()>(stay_registered(source).map_ok(|never| match never {}))
}

#[repr(C)]
pub struct RawCacheDesk {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_cache_desk_drop(source: *mut RawCacheDesk);
    fn crustacean_cache_desk_opened(source: *mut RawCacheDesk) -> *mut RawOperation;
    fn crustacean_cache_desk_start(source: *mut RawCacheDesk);
    fn crustacean_cache_desk_count_turn(source: *mut RawCacheDesk);
    fn crustacean_cache_desk_asked(source: *mut RawCacheDesk, question: u32) -> *mut RawOperation;
    fn crustacean_cache_desk_answer(source: *mut RawCacheDesk, question: u32) -> Outcome;
    fn crustacean_cache_desk_failed(source: *mut RawCacheDesk) -> *mut RawOperation;
}

struct FlowCacheDesk {
    source: NonNull<RawCacheDesk>,
}

impl FlowCacheDesk {
    fn raw(&self) -> *mut RawCacheDesk {
        self.source.as_ptr()
    }
}

impl Drop for FlowCacheDesk {
    fn drop(&mut self) {
        unsafe { crustacean_cache_desk_drop(self.raw()) };
    }
}

impl CacheDesk for FlowCacheDesk {
    fn opened(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_desk_opened(self.raw()) })
    }

    fn start(&self) {
        unsafe { crustacean_cache_desk_start(self.raw()) };
    }

    fn count_turn(&self) {
        unsafe { crustacean_cache_desk_count_turn(self.raw()) };
    }

    fn asked(&self, question: Question) -> Operation<()> {
        finished(unsafe { crustacean_cache_desk_asked(self.raw(), question as u32) })
    }

    fn answer(&self, question: Question) -> Result<(), Fault> {
        unsafe { crustacean_cache_desk_answer(self.raw(), question as u32) }.finished()
    }

    fn failed(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_desk_failed(self.raw()) })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cache_desk_run(
    source: NonNull<RawCacheDesk>,
    completion: RawCompletion,
) -> u64 {
    let source = FlowCacheDesk { source };
    completion.run::<()>(serve(source).map_ok(|never| match never {}))
}

#[repr(C)]
pub struct RawTerritory {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawStretch {
    range: Span,
    newest: i64,
}

unsafe extern "C-unwind" {
    fn crustacean_cache_territory_validate(territory: *mut RawTerritory) -> Outcome;
    fn crustacean_cache_territory_pieces(territory: *mut RawTerritory) -> usize;
    fn crustacean_cache_territory_piece(territory: *mut RawTerritory, index: usize) -> u32;
    fn crustacean_cache_territory_check_removal(
        territory: *mut RawTerritory,
        range: Span,
    ) -> Outcome;
    fn crustacean_cache_territory_offer(territory: *mut RawTerritory, range: Span, newest: i64);
    fn crustacean_cache_territory_merge(territory: *mut RawTerritory);
    fn crustacean_cache_territory_release(territory: *mut RawTerritory);
    fn crustacean_cache_territory_remove(territory: *mut RawTerritory, range: Span);
    fn crustacean_cache_territory_difference(territory: *mut RawTerritory) -> u32;
    fn crustacean_cache_territory_check_piece(
        territory: *mut RawTerritory,
        index: usize,
    ) -> Outcome;
    fn crustacean_cache_territory_split(territory: *mut RawTerritory, index: usize, holding: u32);
    fn crustacean_cache_territory_stretches(
        territory: *mut RawTerritory,
        context: *mut c_void,
        receive: unsafe extern "C-unwind" fn(*mut c_void, RawStretch),
    );
    fn crustacean_cache_territory_place(territory: *mut RawTerritory, range: Span, holding: u32);
    fn crustacean_cache_territory_fetching(territory: *mut RawTerritory, range: Span) -> u32;
}

struct FlowTerritory(NonNull<RawTerritory>);

impl FlowTerritory {
    fn raw(&self) -> *mut RawTerritory {
        self.0.as_ptr()
    }
}

fn holding(raw: u32) -> Holding {
    match raw {
        0 => Holding::Unassigned,
        1 => Holding::Arriving,
        _ => Holding::Readable,
    }
}

fn raw_holding(holding: Holding) -> u32 {
    match holding {
        Holding::Unassigned => 0,
        Holding::Arriving | Holding::MovingIn => 1,
        Holding::Readable => 2,
    }
}

unsafe extern "C-unwind" fn receive_stretch(stretches: *mut c_void, raw: RawStretch) {
    let (begin, end) = unsafe { raw.range.as_slices() };
    let [begin, end] = [begin, end].map(Bytes::copy_from_slice);
    let range = KeyRange::new(begin, end).expect("the end of a stretch follows its beginning");
    unsafe { &mut *stretches.cast::<Vec<Stretch>>() }.push(Stretch {
        range,
        newest: Version(raw.newest),
    });
}

impl Territory for FlowTerritory {
    fn validate(&self) -> Result<(), Fault> {
        unsafe { crustacean_cache_territory_validate(self.raw()) }.finished()
    }

    fn count(&self) {}

    fn pieces(&self) -> usize {
        unsafe { crustacean_cache_territory_pieces(self.raw()) }
    }

    fn piece(&self, index: usize) -> Option<Holding> {
        unsafe { crustacean_cache_territory_piece(self.raw(), index) }
            .checked_sub(1)
            .map(holding)
    }

    fn check_removal(&self, range: &KeyRange) -> Result<(), Fault> {
        unsafe { crustacean_cache_territory_check_removal(self.raw(), range.into()) }.finished()
    }

    fn offer(&self, range: &KeyRange, newest: Version) {
        unsafe { crustacean_cache_territory_offer(self.raw(), range.into(), newest.0) };
    }

    fn deny_metrics(&self) {}

    fn merge(&self) -> Result<(), Fault> {
        unsafe { crustacean_cache_territory_merge(self.raw()) };
        Ok(())
    }

    fn release(&self) {
        unsafe { crustacean_cache_territory_release(self.raw()) };
    }

    fn remove(&self, range: &KeyRange) -> Result<(), Fault> {
        unsafe { crustacean_cache_territory_remove(self.raw(), range.into()) };
        Ok(())
    }

    fn mark(&self, _: &KeyRange, _: Availability) -> Result<(), Fault> {
        Ok(())
    }

    fn clear(&self, _: &KeyRange) -> Result<(), Fault> {
        Err(Fault::violated("a cached range is never made empty"))
    }

    fn feeds(&self) -> usize {
        0
    }

    fn feed_custody(&self, _: usize) -> Custody {
        Custody::Kept
    }

    fn remove_feed(&self, _: usize) {}

    fn move_feed(&self, _: usize) {}

    fn tracked_from(&self) -> Option<Version> {
        None
    }

    fn remember(&self) {}

    fn forget_history(&self) {}
}

impl Shards for FlowTerritory {
    fn difference(&self) -> Difference {
        match unsafe { crustacean_cache_territory_difference(self.raw()) } {
            0 => Difference::Same,
            _ => Difference::Different,
        }
    }

    fn check_piece(&self, index: usize) -> Result<(), Fault> {
        unsafe { crustacean_cache_territory_check_piece(self.raw(), index) }.finished()
    }

    fn split(&self, index: usize, holding: Holding) -> Result<(), Fault> {
        unsafe { crustacean_cache_territory_split(self.raw(), index, raw_holding(holding)) };
        Ok(())
    }

    fn stretches(&self) -> Result<Vec<Stretch>, Fault> {
        let mut stretches = Vec::new();
        unsafe {
            crustacean_cache_territory_stretches(
                self.raw(),
                (&raw mut stretches).cast(),
                receive_stretch,
            )
        };
        Ok(stretches)
    }

    fn place(&self, range: &KeyRange, holding: Holding) -> Result<(), Fault> {
        unsafe { crustacean_cache_territory_place(self.raw(), range.into(), raw_holding(holding)) };
        Ok(())
    }

    fn fetching(&self, range: &KeyRange) -> Fetching {
        match unsafe { crustacean_cache_territory_fetching(self.raw(), range.into()) } {
            0 => Fetching::Underway,
            _ => Fetching::Missing,
        }
    }

    fn trigger_watches(&self, _: &KeyRange) {}

    fn report_empty(&self, _: &KeyRange) {}

    fn report_founding(&self, _: &KeyRange) {}
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cache_territory_reassign(
    territory: NonNull<RawTerritory>,
    change: RawReassignment,
) -> Outcome {
    let change = Reassignment::from(change);
    reassign(&FlowTerritory(territory), &change).into()
}

#[repr(C)]
pub struct RawOrder {
    range: Span,
    leaving: u32,
    version: i64,
}

#[exported]
pub extern "C-unwind" fn crustacean_cache_updater_open(from: i64) -> *mut Updater {
    Box::into_raw(Box::new(Updater::new(Version(from))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cache_updater_close(updater: *mut Updater) {
    drop(unsafe { Box::from_raw(updater) });
}

#[exported]
pub extern "C-unwind" fn crustacean_cache_updater_enter(
    updater: &mut Updater,
    version: i64,
) -> u32 {
    u32::from(updater.enter(Version(version)) == Turn::New)
}

#[exported]
pub extern "C-unwind" fn crustacean_cache_updater_from(updater: &Updater) -> i64 {
    let Epochs { from, .. } = updater.epochs();
    from.0
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cache_updater_heed(
    updater: &mut Updater,
    key: *const Items<u8>,
    leaving: u32,
    context: *mut std::ffi::c_void,
    order: unsafe extern "C-unwind" fn(*mut std::ffi::c_void, RawOrder) -> Outcome,
) -> Outcome {
    let notice = unsafe { key.as_ref() }.map_or(Notice::Other, |key| Notice::Cached {
        key: unsafe { key.to_bytes() },
        custody: match leaving {
            0 => Custody::Kept,
            _ => Custody::Leaving,
        },
    });
    match updater.heed(notice) {
        Err(fault) => fault.into(),
        Ok(None) => Outcome::from(Ok(())),
        Ok(Some(Order {
            range,
            custody,
            version,
        })) => unsafe {
            order(
                context,
                RawOrder {
                    range: Span::from(&range),
                    leaving: u32::from(custody == Custody::Leaving),
                    version: version.0,
                },
            )
        },
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cache_effect(
    window: &Window,
    mutation: RawMutation,
    trusted_end: Items<u8>,
    longest_value: usize,
    receiver: RawReceiver,
) -> Outcome {
    let backing = Unbacked { longest_value };
    let effect = match unsafe { mutation.to_request() } {
        Request::Known(mutation) => {
            backing.effect(mutation, window, &unsafe { trusted_end.to_bytes() })
        }
        Request::Unknown { key, operand } => backing.unknown_effect(key, operand, window),
        Request::Inverted => Err(Fault::violated("a cleared range is ordered")),
    };
    Outcome::from(effect.map(|effect| receiver.receive(&effect)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_window_set(
    window: &mut Window,
    key: Items<u8>,
    value: Items<u8>,
) {
    window.set(unsafe { key.to_bytes() }, unsafe { value.to_bytes() });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_window_clear(
    window: &mut Window,
    span: Span,
) -> Outcome {
    let (begin, end) = unsafe { span.as_slices() };
    let [begin, end] = [begin, end].map(Bytes::copy_from_slice);
    KeyRange::new(begin, end)
        .map(|range| window.clear(&range))
        .map_err(Fault::genuine)
        .into()
}
