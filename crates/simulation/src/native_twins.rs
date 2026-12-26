use crustacean_exported::exported;
use crustacean_native_client::twin::{Agreement, Comparing, compare};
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
    fn crustacean_twin_comparing_drop(desk: *mut RawDesk);
    fn crustacean_twin_comparing_hear_primary(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_twin_comparing_hear_twin(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_twin_comparing_blame_primary(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_twin_comparing_blame_twin(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_twin_comparing_count_timeout(desk: *mut RawDesk);
    fn crustacean_twin_comparing_count_comparison(desk: *mut RawDesk);
    fn crustacean_twin_comparing_compare(desk: *mut RawDesk) -> i32;
    fn crustacean_twin_comparing_finish(desk: *mut RawDesk);
}

#[derive(Clone)]
struct FlowComparing(Seat);

impl Hosted for FlowComparing {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Comparing for FlowComparing {
    fn hear_primary(&self) -> Operation<()> {
        finished(unsafe { crustacean_twin_comparing_hear_primary(self.0.raw()) })
    }

    fn hear_twin(&self) -> Operation<()> {
        finished(unsafe { crustacean_twin_comparing_hear_twin(self.0.raw()) })
    }

    fn blame_primary(&self, fault: Fault) {
        unsafe { crustacean_twin_comparing_blame_primary(self.0.raw(), fault.into()) };
    }

    fn blame_twin(&self, fault: Fault) {
        unsafe { crustacean_twin_comparing_blame_twin(self.0.raw(), fault.into()) };
    }

    fn count_timeout(&self) {
        unsafe { crustacean_twin_comparing_count_timeout(self.0.raw()) };
    }

    fn count_comparison(&self) {
        unsafe { crustacean_twin_comparing_count_comparison(self.0.raw()) };
    }

    fn compare(&self) -> Agreement {
        flagged(
            unsafe { crustacean_twin_comparing_compare(self.0.raw()) },
            Agreement::Same,
            Agreement::Different,
        )
    }

    fn finish(&self) {
        unsafe { crustacean_twin_comparing_finish(self.0.raw()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_twin_comparing_run(
    desk: *mut RawDesk,
    timeout: f64,
    completion: RawCompletion,
) -> u64 {
    completion.run(compare(
        FlowComparing(Seat::taken(desk, crustacean_twin_comparing_drop)),
        timeout,
    ))
}
