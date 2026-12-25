use std::ffi::c_void;

use crustacean_cluster_controller::{
    incumbents::Stage,
    log_recovery::{Census, Finality, LogKeeper, LogRecovery, Survey},
};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    memory::completed,
};

#[repr(C)]
pub struct RawCensus {
    log_sets: usize,
    expected_log_sets: usize,
    old_generations: usize,
}

#[repr(C)]
pub struct RawSurvey {
    code: i32,
    census: RawCensus,
    change: *mut RawOperation,
}

#[repr(C)]
pub struct RawLogKeeper {
    context: *mut c_void,
    survey: extern "C-unwind" fn(*mut c_void) -> RawSurvey,
    write: extern "C-unwind" fn(*mut c_void, i32) -> *mut RawOperation,
    declare_durable: extern "C-unwind" fn(*mut c_void),
    minimum_duration: extern "C-unwind" fn(*mut c_void) -> *mut RawOperation,
    release_old_logs: extern "C-unwind" fn(*mut c_void) -> i32,
    stage: extern "C-unwind" fn(*mut c_void) -> i32,
    advance: extern "C-unwind" fn(*mut c_void, i32),
    register: extern "C-unwind" fn(*mut c_void),
    retire: extern "C-unwind" fn(*mut c_void),
    release: extern "C-unwind" fn(*mut c_void),
}

impl From<RawCensus> for Census {
    fn from(raw: RawCensus) -> Self {
        Self {
            log_sets: raw.log_sets,
            expected_log_sets: raw.expected_log_sets,
            old_generations: raw.old_generations,
        }
    }
}

impl LogKeeper for RawLogKeeper {
    fn survey(&self) -> Result<Survey, Fault> {
        let raw = (self.survey)(self.context);
        completed(raw.code).map(|()| Survey {
            census: raw.census.into(),
            change: finished(raw.change),
        })
    }

    fn write(&self, finality: Finality) -> Operation<()> {
        let code = match finality {
            Finality::Interim => 0,
            Finality::Final => 1,
        };
        finished((self.write)(self.context, code))
    }

    fn declare_durable(&self) {
        (self.declare_durable)(self.context);
    }

    fn minimum_duration(&self) -> Operation<()> {
        finished((self.minimum_duration)(self.context))
    }

    fn release_old_logs(&self) -> Result<(), Fault> {
        completed((self.release_old_logs)(self.context))
    }

    fn stage(&self) -> Stage {
        Stage::from((self.stage)(self.context))
    }

    fn advance(&self, stage: Stage) {
        (self.advance)(self.context, stage as i32);
    }

    fn register(&self) {
        (self.register)(self.context);
    }

    fn retire(&self) {
        (self.retire)(self.context);
    }
}

impl Drop for RawLogKeeper {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_track_log_recovery(
    keeper: RawLogKeeper,
    completion: RawCompletion,
) -> u64 {
    completion.run(LogRecovery { keeper }.track())
}
