use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_log::office::{Activity, Beginning, Call, Fate, SharedLogOffice, hold_office};
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::flagged,
};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_shared_log_drop(office: *mut RawOffice);
    fn crustacean_shared_log_open_storage(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_shared_log_is_restored(office: *mut RawOffice) -> i32;
    fn crustacean_shared_log_restore(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_shared_log_found(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_shared_log_announce_recovery(office: *mut RawOffice);
    fn crustacean_shared_log_begin_work(office: *mut RawOffice);
    fn crustacean_shared_log_listen(office: *mut RawOffice, call: Call) -> *mut RawOperation;
    fn crustacean_shared_log_recruit(office: *mut RawOffice) -> Outcome;
    fn crustacean_shared_log_is_active(office: *mut RawOffice) -> i32;
    fn crustacean_shared_log_take_over(office: *mut RawOffice);
    fn crustacean_shared_log_step_back(office: *mut RawOffice);
    fn crustacean_shared_log_follow_activity(office: *mut RawOffice);
    fn crustacean_shared_log_terminate(office: *mut RawOffice, fault: Outcome);
    fn crustacean_shared_log_refuse_recruits(office: *mut RawOffice);
    fn crustacean_shared_log_abandon_recoveries(office: *mut RawOffice);
    fn crustacean_shared_log_close_storage(office: *mut RawOffice, fate: Fate);
    fn crustacean_shared_log_report_end(office: *mut RawOffice, fault: Outcome);

}

struct FlowOffice {
    office: NonNull<RawOffice>,
    host: FlowHost,
}

impl FlowOffice {
    fn raw(&self) -> *mut RawOffice {
        self.office.as_ptr()
    }
}

impl Drop for FlowOffice {
    fn drop(&mut self) {
        unsafe { crustacean_shared_log_drop(self.raw()) };
    }
}

impl SharedLogOffice for FlowOffice {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn open_storage(&self) -> Operation<()> {
        finished(unsafe { crustacean_shared_log_open_storage(self.raw()) })
    }

    fn beginning(&self) -> Beginning {
        let answer = unsafe { crustacean_shared_log_is_restored(self.raw()) };
        flagged(answer, Beginning::Restored, Beginning::Fresh)
    }

    fn restore(&self) -> Operation<()> {
        finished(unsafe { crustacean_shared_log_restore(self.raw()) })
    }

    fn found(&self) -> Operation<()> {
        finished(unsafe { crustacean_shared_log_found(self.raw()) })
    }

    fn announce_recovery(&self) {
        unsafe { crustacean_shared_log_announce_recovery(self.raw()) };
    }

    fn begin_work(&self) {
        unsafe { crustacean_shared_log_begin_work(self.raw()) };
    }

    fn listen(&self, call: Call) -> Operation<()> {
        finished(unsafe { crustacean_shared_log_listen(self.raw(), call) })
    }

    fn recruit(&self) -> Result<(), Fault> {
        unsafe { crustacean_shared_log_recruit(self.raw()) }.finished()
    }

    fn activity(&self) -> Activity {
        let answer = unsafe { crustacean_shared_log_is_active(self.raw()) };
        flagged(answer, Activity::Active, Activity::Superseded)
    }

    fn take_over(&self) {
        unsafe { crustacean_shared_log_take_over(self.raw()) };
    }

    fn step_back(&self) {
        unsafe { crustacean_shared_log_step_back(self.raw()) };
    }

    fn follow_activity(&self) {
        unsafe { crustacean_shared_log_follow_activity(self.raw()) };
    }

    fn terminate(&self, fault: &Fault) {
        unsafe { crustacean_shared_log_terminate(self.raw(), Outcome::from(*fault)) };
    }

    fn refuse_recruits(&self) {
        unsafe { crustacean_shared_log_refuse_recruits(self.raw()) };
    }

    fn abandon_recoveries(&self) {
        unsafe { crustacean_shared_log_abandon_recoveries(self.raw()) };
    }

    fn close_storage(&self, fate: Fate) {
        unsafe { crustacean_shared_log_close_storage(self.raw(), fate) };
    }

    fn report_end(&self, fault: &Fault) {
        unsafe { crustacean_shared_log_report_end(self.raw(), Outcome::from(*fault)) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_shared_log_hold(
    office: NonNull<RawOffice>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    completion.run::<()>(hold_office(FlowOffice { office, host }))
}
