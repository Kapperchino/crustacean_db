use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_sequencer::office::{Call, Controller, Deadline, MasterOffice, Tenure, hold_office};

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
    fn crustacean_master_office_drop(office: *mut RawOffice);
    fn crustacean_master_office_agrees(office: *mut RawOffice) -> i32;
    fn crustacean_master_office_controller_news(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_master_office_is_overdue(office: *mut RawOffice) -> i32;
    fn crustacean_master_office_report_overdue(office: *mut RawOffice);
    fn crustacean_master_office_enter(office: *mut RawOffice);
    fn crustacean_master_office_listen(office: *mut RawOffice, call: Call) -> *mut RawOperation;
    fn crustacean_master_office_follow_news(office: *mut RawOffice);
    fn crustacean_master_office_is_current(office: *mut RawOffice) -> i32;
    fn crustacean_master_office_report_replaced(office: *mut RawOffice);
    fn crustacean_master_office_forget_queued(office: *mut RawOffice);
    fn crustacean_master_office_report_end(office: *mut RawOffice, fault: Outcome);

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
        unsafe { crustacean_master_office_drop(self.raw()) };
    }
}

impl MasterOffice for FlowOffice {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn controller(&self) -> Controller {
        let answer = unsafe { crustacean_master_office_agrees(self.raw()) };
        flagged(answer, Controller::Agreed, Controller::Unknown)
    }

    fn controller_news(&self) -> Operation<()> {
        finished(unsafe { crustacean_master_office_controller_news(self.raw()) })
    }

    fn deadline(&self) -> Deadline {
        let answer = unsafe { crustacean_master_office_is_overdue(self.raw()) };
        flagged(answer, Deadline::Passed, Deadline::Ahead)
    }

    fn report_overdue(&self) {
        unsafe { crustacean_master_office_report_overdue(self.raw()) };
    }

    fn enter(&self) {
        unsafe { crustacean_master_office_enter(self.raw()) };
    }

    fn listen(&self, call: Call) -> Operation<()> {
        finished(unsafe { crustacean_master_office_listen(self.raw(), call) })
    }

    fn follow_news(&self) {
        unsafe { crustacean_master_office_follow_news(self.raw()) };
    }

    fn tenure(&self) -> Tenure {
        let answer = unsafe { crustacean_master_office_is_current(self.raw()) };
        flagged(answer, Tenure::Current, Tenure::Replaced)
    }

    fn report_replaced(&self) {
        unsafe { crustacean_master_office_report_replaced(self.raw()) };
    }

    fn forget_queued(&self) {
        unsafe { crustacean_master_office_forget_queued(self.raw()) };
    }

    fn report_end(&self, fault: &Fault) {
        unsafe { crustacean_master_office_report_end(self.raw(), Outcome::from(*fault)) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_master_office_hold(
    office: NonNull<RawOffice>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    completion.run::<()>(hold_office(FlowOffice { office, host }))
}
