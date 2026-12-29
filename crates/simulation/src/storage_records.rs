use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_runtime::host::Operation;
use crustacean_storage_server::{
    foresight::{ClearPolicy, Gaze, Seer, foresee},
    sample_update::{
        Before, Clearance, Restoration, SampledKey, SampledRange, note_clear, note_set,
    },
    shard_state::{Description, Tenure},
};

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    memory::flagged,
};

#[repr(C)]
pub struct RawSeer {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawSampledKey {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawSampledRange {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawSize {
    size: i64,
    is_sampled: i32,
}

impl From<RawSize> for Before {
    fn from(raw: RawSize) -> Self {
        flagged(raw.is_sampled, Self::Sampled(raw.size), Self::Unsampled)
    }
}

unsafe extern "C-unwind" {
    fn crustacean_seer_drop(seer: *mut RawSeer);
    fn crustacean_seer_look(seer: *mut RawSeer, gaze: Gaze) -> *mut RawOperation;
    fn crustacean_seer_learn(seer: *mut RawSeer, gaze: Gaze);

    fn crustacean_sampled_key_weigh(key: *mut RawSampledKey) -> RawSize;
    fn crustacean_sampled_key_exchange(key: *mut RawSampledKey) -> RawSize;
    fn crustacean_sampled_key_is_restored(key: *mut RawSampledKey) -> i32;
    fn crustacean_sampled_key_note_clearance(key: *mut RawSampledKey) -> i32;
    fn crustacean_sampled_key_store(key: *mut RawSampledKey, size: i64);
    fn crustacean_sampled_key_erase(key: *mut RawSampledKey);
    fn crustacean_sampled_key_notify(key: *mut RawSampledKey, delta: i64);

    fn crustacean_sampled_range_notify_watchers(range: *mut RawSampledRange);
    fn crustacean_sampled_range_bytes(range: *mut RawSampledRange) -> i64;
    fn crustacean_sampled_range_is_restored(range: *mut RawSampledRange) -> i32;
    fn crustacean_sampled_range_note_clearance(range: *mut RawSampledRange) -> i32;
    fn crustacean_sampled_range_forget(range: *mut RawSampledRange);
    fn crustacean_sampled_range_erase(range: *mut RawSampledRange);
}

struct FlowSeer(NonNull<RawSeer>);

impl Drop for FlowSeer {
    fn drop(&mut self) {
        unsafe { crustacean_seer_drop(self.0.as_ptr()) };
    }
}

impl Seer for FlowSeer {
    fn look(&self, gaze: Gaze) -> Operation<()> {
        finished(unsafe { crustacean_seer_look(self.0.as_ptr(), gaze) })
    }

    fn learn(&self, gaze: Gaze) {
        unsafe { crustacean_seer_learn(self.0.as_ptr(), gaze) };
    }
}

struct FlowKey(NonNull<RawSampledKey>);

impl SampledKey for FlowKey {
    fn weigh(&self) -> Before {
        unsafe { crustacean_sampled_key_weigh(self.0.as_ptr()) }.into()
    }

    fn exchange(&self, _: Before) -> Before {
        unsafe { crustacean_sampled_key_exchange(self.0.as_ptr()) }.into()
    }

    fn restoration(&self) -> Restoration {
        let is_restored = unsafe { crustacean_sampled_key_is_restored(self.0.as_ptr()) };
        flagged(is_restored, Restoration::Finished, Restoration::Pending)
    }

    fn note_clearance(&self) -> Clearance {
        let is_new = unsafe { crustacean_sampled_key_note_clearance(self.0.as_ptr()) };
        flagged(is_new, Clearance::Noted, Clearance::AlreadyNoted)
    }

    fn store(&self, size: i64) {
        unsafe { crustacean_sampled_key_store(self.0.as_ptr(), size) };
    }

    fn erase(&self) {
        unsafe { crustacean_sampled_key_erase(self.0.as_ptr()) };
    }

    fn notify(&self, delta: i64) {
        unsafe { crustacean_sampled_key_notify(self.0.as_ptr(), delta) };
    }
}

struct FlowRange(NonNull<RawSampledRange>);

impl SampledRange for FlowRange {
    fn notify_watchers(&self) {
        unsafe { crustacean_sampled_range_notify_watchers(self.0.as_ptr()) };
    }

    fn sampled_bytes(&self) -> i64 {
        unsafe { crustacean_sampled_range_bytes(self.0.as_ptr()) }
    }

    fn restoration(&self) -> Restoration {
        let is_restored = unsafe { crustacean_sampled_range_is_restored(self.0.as_ptr()) };
        flagged(is_restored, Restoration::Finished, Restoration::Pending)
    }

    fn note_clearance(&self) -> Clearance {
        let is_new = unsafe { crustacean_sampled_range_note_clearance(self.0.as_ptr()) };
        flagged(is_new, Clearance::Noted, Clearance::AlreadyNoted)
    }

    fn forget(&self) {
        unsafe { crustacean_sampled_range_forget(self.0.as_ptr()) };
    }

    fn erase(&self) {
        unsafe { crustacean_sampled_range_erase(self.0.as_ptr()) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_seer_hold(
    seer: NonNull<RawSeer>,
    widening: i32,
    completion: RawCompletion,
) -> u64 {
    let policy = flagged(widening, ClearPolicy::Widening, ClearPolicy::Exact);
    completion.run::<()>(foresee(FlowSeer(seer), policy))
}

#[exported]
pub extern "C-unwind" fn crustacean_sample_note_set(key: NonNull<RawSampledKey>) {
    note_set(&FlowKey(key));
}

#[exported]
pub extern "C-unwind" fn crustacean_sample_note_clear(range: NonNull<RawSampledRange>) {
    note_clear(&FlowRange(range));
}

#[exported]
pub extern "C-unwind" fn crustacean_shard_describe(tenure: Tenure) -> Description {
    tenure.describe()
}
