use std::{ffi::c_void, ptr::NonNull};

use crustacean_exported::exported;
use crustacean_log::{
    generation::SpillType,
    identity::LogId,
    restoration::{Heir, Remnant, Restoration},
};
use crustacean_runtime::host::Operation;

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    log::Log,
    memory::Items,
    queue::shared,
};

#[repr(C)]
struct RawLogId([u64; 2]);

#[repr(C)]
struct RawRemnant {
    id: RawLogId,
    protocol: u64,
    router_tags: i32,
    state_tags: i32,
    spill_type: SpillType,
}

impl From<&Remnant> for RawRemnant {
    fn from(remnant: &Remnant) -> Self {
        Self {
            id: RawLogId(remnant.id.0),
            protocol: remnant.protocol,
            router_tags: remnant.router_tags,
            state_tags: remnant.state_tags,
            spill_type: remnant.spill_type,
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_heir_adopt_encryption(heir: *mut c_void, mode: Items<u8>);
    fn crustacean_heir_quit_simulation(heir: *mut c_void);
    fn crustacean_heir_pass_on(heir: *mut c_void) -> *mut RawOperation;
    fn crustacean_heir_revive(heir: *mut c_void, remnant: RawRemnant);
    fn crustacean_heir_rejoin(heir: *mut c_void, id: RawLogId);
    fn crustacean_heir_abandoned(heir: *mut c_void) -> *mut RawOperation;
    fn crustacean_heir_resume(heir: *mut c_void, id: RawLogId);
    fn crustacean_heir_register(heir: *mut c_void);
    fn crustacean_heir_destroy(heir: *mut c_void);
}

struct FlowHeir(NonNull<c_void>);

impl Drop for FlowHeir {
    fn drop(&mut self) {
        unsafe { crustacean_heir_destroy(self.0.as_ptr()) };
    }
}

impl Heir for FlowHeir {
    fn adopt_encryption(&self, mode: &[u8]) {
        unsafe { crustacean_heir_adopt_encryption(self.0.as_ptr(), Items::from(mode)) };
    }

    fn quit_simulation(&self) {
        unsafe { crustacean_heir_quit_simulation(self.0.as_ptr()) };
    }

    fn pass_on(&self) -> Operation<()> {
        finished(unsafe { crustacean_heir_pass_on(self.0.as_ptr()) })
    }

    fn revive(&self, remnant: &Remnant) {
        unsafe { crustacean_heir_revive(self.0.as_ptr(), RawRemnant::from(remnant)) };
    }

    fn rejoin(&self, id: LogId) {
        unsafe { crustacean_heir_rejoin(self.0.as_ptr(), RawLogId(id.0)) };
    }

    fn abandoned(&self) -> Operation<()> {
        finished(unsafe { crustacean_heir_abandoned(self.0.as_ptr()) })
    }

    fn resume(&self, id: LogId) {
        unsafe { crustacean_heir_resume(self.0.as_ptr(), RawLogId(id.0)) };
    }

    fn register(&self) {
        unsafe { crustacean_heir_register(self.0.as_ptr()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_log_restore(
    log: *const Log,
    heir: NonNull<c_void>,
    completion: RawCompletion,
) -> u64 {
    let restoration = Restoration {
        shared: unsafe { shared(log) },
        heir: Box::new(FlowHeir(heir)),
    };
    completion.run(restoration.run())
}
