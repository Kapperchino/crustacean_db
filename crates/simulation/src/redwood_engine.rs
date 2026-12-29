use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_redwood_tree::engine::{
    Health, Inspection, Opening, Retirement, open_engine, retire_engine,
};
use crustacean_runtime::host::{Host, Operation};
use futures::FutureExt;

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::flagged,
};

#[repr(C)]
pub struct RawEngine {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_redwood_engine_drop(engine: *mut RawEngine);
    fn crustacean_redwood_engine_report_start(engine: *mut RawEngine);
    fn crustacean_redwood_engine_open_tree(engine: *mut RawEngine) -> *mut RawOperation;
    fn crustacean_redwood_engine_adopt(engine: *mut RawEngine);
    fn crustacean_redwood_engine_begin(engine: *mut RawEngine);
    fn crustacean_redwood_engine_is_inspection_due(engine: *mut RawEngine) -> i32;
    fn crustacean_redwood_engine_last_commit(engine: *mut RawEngine) -> *mut RawOperation;
    fn crustacean_redwood_engine_forget_commit(engine: *mut RawEngine);
    fn crustacean_redwood_engine_has_failed(engine: *mut RawEngine) -> i32;
    fn crustacean_redwood_engine_clear_and_audit(engine: *mut RawEngine) -> *mut RawOperation;
    fn crustacean_redwood_engine_dismiss_users(engine: *mut RawEngine);
    fn crustacean_redwood_engine_close_tree(engine: *mut RawEngine) -> *mut RawOperation;
    fn crustacean_redwood_engine_finish(engine: *mut RawEngine);
}

struct FlowEngine(NonNull<RawEngine>);

impl Drop for FlowEngine {
    fn drop(&mut self) {
        unsafe { crustacean_redwood_engine_drop(self.0.as_ptr()) };
    }
}

impl Opening for FlowEngine {
    fn report_start(&self) {
        unsafe { crustacean_redwood_engine_report_start(self.0.as_ptr()) };
    }

    fn open(&self) -> Operation<()> {
        finished(unsafe { crustacean_redwood_engine_open_tree(self.0.as_ptr()) })
    }

    fn adopt(&self) {
        unsafe { crustacean_redwood_engine_adopt(self.0.as_ptr()) };
    }
}

impl Retirement for FlowEngine {
    fn begin(&self) {
        unsafe { crustacean_redwood_engine_begin(self.0.as_ptr()) };
    }

    fn inspection(&self) -> Inspection {
        let is_due = unsafe { crustacean_redwood_engine_is_inspection_due(self.0.as_ptr()) };
        flagged(is_due, Inspection::Due, Inspection::Waived)
    }

    fn last_commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_redwood_engine_last_commit(self.0.as_ptr()) })
    }

    fn forget_commit(&self) {
        unsafe { crustacean_redwood_engine_forget_commit(self.0.as_ptr()) };
    }

    fn health(&self) -> Health {
        let has_failed = unsafe { crustacean_redwood_engine_has_failed(self.0.as_ptr()) };
        flagged(has_failed, Health::Failed, Health::Sound)
    }

    fn clear_and_audit(&self) -> Operation<()> {
        finished(unsafe { crustacean_redwood_engine_clear_and_audit(self.0.as_ptr()) })
    }

    fn dismiss_users(&self) {
        unsafe { crustacean_redwood_engine_dismiss_users(self.0.as_ptr()) };
    }

    fn close_tree(&self) -> Operation<()> {
        finished(unsafe { crustacean_redwood_engine_close_tree(self.0.as_ptr()) })
    }

    fn finish(&self) {
        unsafe { crustacean_redwood_engine_finish(self.0.as_ptr()) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_redwood_engine_open(
    engine: NonNull<RawEngine>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(open_engine(FlowEngine(engine)))
}

#[exported]
pub extern "C-unwind" fn crustacean_redwood_engine_retire(engine: NonNull<RawEngine>) {
    let retired = retire_engine(FlowEngine(engine)).map(|_| ());
    FlowHost { id: [0, 0] }.spawn(retired.boxed_local());
}
