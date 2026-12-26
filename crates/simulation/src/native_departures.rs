use crustacean_exported::exported;
use crustacean_native_client::departure::{Afterlife, Committing, Watches, commit};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};

use crate::{
    desk::{RawDesk, Seat},
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::flagged,
};

unsafe extern "C-unwind" {
    fn crustacean_departure_committing_drop(desk: *mut RawDesk);
    fn crustacean_departure_committing_commit(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_departure_committing_sample(desk: *mut RawDesk);
    fn crustacean_departure_committing_watches(desk: *mut RawDesk) -> i32;
    fn crustacean_departure_committing_set_up_watches(desk: *mut RawDesk);
    fn crustacean_departure_committing_cancel_watches(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_departure_committing_spoil_stamp(desk: *mut RawDesk);
    fn crustacean_departure_committing_afterlife(desk: *mut RawDesk) -> i32;
    fn crustacean_departure_committing_reset(desk: *mut RawDesk);
}

#[derive(Clone)]
struct FlowCommitting(Seat);

impl Hosted for FlowCommitting {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Committing for FlowCommitting {
    fn commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_departure_committing_commit(self.0.raw()) })
    }

    fn sample(&self) {
        unsafe { crustacean_departure_committing_sample(self.0.raw()) };
    }

    fn watches(&self) -> Watches {
        flagged(
            unsafe { crustacean_departure_committing_watches(self.0.raw()) },
            Watches::Waiting,
            Watches::None,
        )
    }

    fn set_up_watches(&self) {
        unsafe { crustacean_departure_committing_set_up_watches(self.0.raw()) };
    }

    fn cancel_watches(&self, fault: Fault) {
        unsafe { crustacean_departure_committing_cancel_watches(self.0.raw(), fault.into()) };
    }

    fn spoil_stamp(&self) {
        unsafe { crustacean_departure_committing_spoil_stamp(self.0.raw()) };
    }

    fn afterlife(&self) -> Afterlife {
        flagged(
            unsafe { crustacean_departure_committing_afterlife(self.0.raw()) },
            Afterlife::Reset,
            Afterlife::Kept,
        )
    }

    fn reset(&self) {
        unsafe { crustacean_departure_committing_reset(self.0.raw()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_departure_committing_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(commit(FlowCommitting(Seat::taken(
        desk,
        crustacean_departure_committing_drop,
    ))))
}
