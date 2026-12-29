use crustacean_exported::exported;
use crustacean_native_client::write_check::{Judgment, WriteCheck, check_writes};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};

use crate::{
    desk::{RawDesk, Seat},
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
};

unsafe extern "C-unwind" {
    fn crustacean_write_check_drop(desk: *mut RawDesk);
    fn crustacean_write_check_committed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_write_check_succeed(desk: *mut RawDesk);
    fn crustacean_write_check_fail(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_write_check_expect(desk: *mut RawDesk) -> Outcome;
    fn crustacean_write_check_read(desk: *mut RawDesk, position: usize) -> *mut RawOperation;
    fn crustacean_write_check_judge(desk: *mut RawDesk, position: usize) -> Judgment;
    fn crustacean_write_check_praise(desk: *mut RawDesk);
    fn crustacean_write_check_lament(desk: *mut RawDesk, fault: Outcome);
}

#[derive(Clone)]
struct FlowWriteCheck(Seat);

impl Hosted for FlowWriteCheck {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl WriteCheck for FlowWriteCheck {
    fn committed(&self) -> Operation<()> {
        finished(unsafe { crustacean_write_check_committed(self.0.raw()) })
    }

    fn tell(&self, outcome: Result<(), Fault>) {
        match outcome {
            Ok(()) => unsafe { crustacean_write_check_succeed(self.0.raw()) },
            Err(fault) => unsafe { crustacean_write_check_fail(self.0.raw(), fault.into()) },
        }
    }

    fn expect(&self) -> Result<usize, Fault> {
        unsafe { crustacean_write_check_expect(self.0.raw()) }
            .result()
            .map(|count| count as usize)
    }

    fn read(&self, position: usize) -> Operation<()> {
        finished(unsafe { crustacean_write_check_read(self.0.raw(), position) })
    }

    fn judge(&self, position: usize) -> Judgment {
        unsafe { crustacean_write_check_judge(self.0.raw(), position) }
    }

    fn praise(&self) {
        unsafe { crustacean_write_check_praise(self.0.raw()) };
    }

    fn lament(&self, fault: Fault) {
        unsafe { crustacean_write_check_lament(self.0.raw(), fault.into()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_write_check_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(check_writes(FlowWriteCheck(Seat::taken(
        desk,
        crustacean_write_check_drop,
    ))))
}
