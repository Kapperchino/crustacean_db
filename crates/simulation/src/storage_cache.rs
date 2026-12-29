use std::ptr::NonNull;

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
    },
    feed_copy::Custody,
    foresight::{Backing, Unbacked},
    intake::Contents,
    window::Window,
};
use futures::TryFutureExt;

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    foresight::{RawMutation, RawReceiver, Request},
    host::FlowHost,
    memory::{Items, Span},
    storage_feeds::failed,
};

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
