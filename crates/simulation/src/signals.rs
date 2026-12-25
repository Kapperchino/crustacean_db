use std::rc::Rc;

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, notified::Notified, promise::Promise};

use crate::flow::RawCompletion;

pub type Mark = Notified<Version>;
pub type Signal = Promise<()>;

#[exported]
pub unsafe extern "C-unwind" fn crustacean_mark_release(mark: *const Mark) {
    drop(unsafe { Rc::from_raw(mark) });
}

#[exported]
pub extern "C-unwind" fn crustacean_mark_get(mark: &Mark) -> i64 {
    mark.get().0
}

#[exported]
pub extern "C-unwind" fn crustacean_mark_set(mark: &Mark, version: i64) {
    mark.set(Version(version));
}

#[exported]
pub extern "C-unwind" fn crustacean_mark_reach(
    mark: &Mark,
    version: i64,
    completion: RawCompletion,
) -> u64 {
    completion.run(mark.at_least(Version(version)))
}

#[exported]
pub extern "C-unwind" fn crustacean_signal_clone(signal: &Signal) -> *mut Signal {
    Box::into_raw(Box::new(signal.clone()))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_signal_drop(signal: *mut Signal) {
    drop(unsafe { Box::from_raw(signal) });
}

#[exported]
pub extern "C-unwind" fn crustacean_signal_is_set(signal: &Signal) -> i32 {
    i32::from(signal.is_settled())
}

#[exported]
pub extern "C-unwind" fn crustacean_signal_send(signal: &Signal) {
    signal.settle(Ok(()));
}

#[exported]
pub extern "C-unwind" fn crustacean_signal_fail(signal: &Signal, code: i32) {
    signal.settle(Err(Fault::genuine(ErrorCode(code))));
}

#[exported]
pub extern "C-unwind" fn crustacean_signal_await(
    signal: &Signal,
    completion: RawCompletion,
) -> u64 {
    completion.run(signal.promised())
}
