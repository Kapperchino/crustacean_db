use std::ffi::c_void;

use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_log_system::{
    durability::Durable,
    ending::Recovery,
    epoch_end::{Archive, Delivery, Heritage, Resolve, end_epoch},
    history::Uid,
};
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    log_system::{durability::RawReply, history::UNKNOWN, recovery::RawRecovery},
    memory::{Collector, collected, flagged},
};

type RawEpoch = c_void;

unsafe extern "C-unwind" {
    fn crustacean_epoch_end_close(epoch: *mut RawEpoch);
    fn crustacean_epoch_end_inherits(epoch: *mut RawEpoch) -> i32;
    fn crustacean_epoch_end_found(epoch: *mut RawEpoch);
    fn crustacean_epoch_end_is_forced(epoch: *mut RawEpoch) -> i32;
    fn crustacean_epoch_end_survive(epoch: *mut RawEpoch);
    fn crustacean_epoch_end_open(epoch: *mut RawEpoch);
    fn crustacean_epoch_end_lock_older(epoch: *mut RawEpoch) -> Outcome;
    fn crustacean_epoch_end_durable(epoch: *mut RawEpoch, generation: usize) -> RawReply;
    fn crustacean_epoch_end_durable_change(
        epoch: *mut RawEpoch,
        generation: usize,
    ) -> *mut RawOperation;
    fn crustacean_epoch_end_fall_back(epoch: *mut RawEpoch, generation: usize) -> Outcome;
    fn crustacean_epoch_end_survey(epoch: *mut RawEpoch, end: i64, durable: Collector<RawReply>);
    fn crustacean_epoch_end_news(epoch: *mut RawEpoch) -> *mut RawOperation;
    fn crustacean_epoch_end_is_unicast() -> i32;
    fn crustacean_epoch_end_compose(epoch: *mut RawEpoch, recovery: RawRecovery);
    fn crustacean_epoch_end_settle(epoch: *mut RawEpoch, recovery: RawRecovery) -> Outcome;
    fn crustacean_epoch_end_informed(epoch: *mut RawEpoch) -> usize;
    fn crustacean_epoch_end_inform(epoch: *mut RawEpoch, log: usize) -> *mut RawOperation;
    fn crustacean_epoch_end_publish(epoch: *mut RawEpoch);
}

struct FlowArchive {
    host: FlowHost,
    raw: *mut RawEpoch,
}

impl Drop for FlowArchive {
    fn drop(&mut self) {
        unsafe { crustacean_epoch_end_close(self.raw) };
    }
}

impl Archive for FlowArchive {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn heritage(&self) -> Heritage {
        let inherits = unsafe { crustacean_epoch_end_inherits(self.raw) };
        flagged(inherits, Heritage::Logs, Heritage::Nothing)
    }

    fn found(&self) {
        unsafe { crustacean_epoch_end_found(self.raw) };
    }

    fn resolve(&self) -> Resolve {
        let forced = unsafe { crustacean_epoch_end_is_forced(self.raw) };
        flagged(forced, Resolve::Forced, Resolve::Ordinary)
    }

    fn survive(&self) {
        unsafe { crustacean_epoch_end_survive(self.raw) };
    }

    fn open(&self) {
        unsafe { crustacean_epoch_end_open(self.raw) };
    }

    fn lock_older_generations(&self) -> Result<usize, Fault> {
        unsafe { crustacean_epoch_end_lock_older(self.raw) }
            .result()
            .map(|generations| generations as usize)
    }

    fn durable(&self, generation: usize) -> Option<Durable> {
        unsafe { crustacean_epoch_end_durable(self.raw, generation) }.into()
    }

    fn durable_change(&self, generation: usize) -> Operation<()> {
        finished(unsafe { crustacean_epoch_end_durable_change(self.raw, generation) })
    }

    fn fall_back(&self, generation: usize) -> Result<(), Fault> {
        unsafe { crustacean_epoch_end_fall_back(self.raw, generation) }.finished()
    }

    fn survey(&self, end: Option<Version>) -> Vec<Durable> {
        let end = end.map_or(UNKNOWN, |end| end.0);
        collected(|durable| unsafe { crustacean_epoch_end_survey(self.raw, end, durable) })
    }

    fn news(&self) -> Operation<()> {
        finished(unsafe { crustacean_epoch_end_news(self.raw) })
    }

    fn delivery(&self) -> Delivery {
        let unicast = unsafe { crustacean_epoch_end_is_unicast() };
        flagged(unicast, Delivery::ToConcernedLogs, Delivery::ToEveryLog)
    }

    fn compose(&self, recovery: Recovery) {
        unsafe { crustacean_epoch_end_compose(self.raw, recovery.into()) };
    }

    fn settle_recovery_version(&self, recovery: Recovery) -> Result<Version, Fault> {
        unsafe { crustacean_epoch_end_settle(self.raw, recovery.into()) }
            .result()
            .map(|version| Version(version as i64))
    }

    fn informed_logs(&self) -> usize {
        unsafe { crustacean_epoch_end_informed(self.raw) }
    }

    fn inform(&self, log: usize) -> Operation<()> {
        finished(unsafe { crustacean_epoch_end_inform(self.raw, log) })
    }

    fn publish(&self) {
        unsafe { crustacean_epoch_end_publish(self.raw) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_epoch_end(
    epoch: *mut RawEpoch,
    id: Uid,
    completion: RawCompletion,
) -> u64 {
    completion.run(end_epoch(FlowArchive {
        host: FlowHost { id: id.0 },
        raw: epoch,
    }))
}
