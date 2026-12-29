use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_log::{
    reception::{Answer, Call, Reception, receive},
    recruit::Commission,
    rejoining::{Listing, Primacy},
};
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    memory::flagged,
};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_log_reception_drop(office: *mut RawOffice);
    fn crustacean_log_reception_listen(office: *mut RawOffice, call: Call) -> *mut RawOperation;
    fn crustacean_log_reception_is_primary(office: *mut RawOffice) -> i32;
    fn crustacean_log_reception_is_stopped(office: *mut RawOffice) -> i32;
    fn crustacean_log_reception_follow_news(office: *mut RawOffice);
    fn crustacean_log_reception_is_enrolled(office: *mut RawOffice) -> i32;
    fn crustacean_log_reception_join_log_system(office: *mut RawOffice) -> Outcome;
    fn crustacean_log_reception_leave_log_system(office: *mut RawOffice);
    fn crustacean_log_reception_pop_routers(office: *mut RawOffice);
    fn crustacean_log_reception_end_epoch(office: *mut RawOffice);
    fn crustacean_log_reception_stream(office: *mut RawOffice);
    fn crustacean_log_reception_peek(office: *mut RawOffice);
    fn crustacean_log_reception_pop(office: *mut RawOffice);
    fn crustacean_log_reception_commit(office: *mut RawOffice);
    fn crustacean_log_reception_refuse_commit(office: *mut RawOffice);
    fn crustacean_log_reception_lock(office: *mut RawOffice);
    fn crustacean_log_reception_measure_queue(office: *mut RawOffice);
    fn crustacean_log_reception_confirm(office: *mut RawOffice, answer: Answer);
    fn crustacean_log_reception_disable_pops(office: *mut RawOffice);
    fn crustacean_log_reception_enable_pops(office: *mut RawOffice);
    fn crustacean_log_reception_set_recovery_version(office: *mut RawOffice);

}

struct FlowOffice {
    office: NonNull<RawOffice>,
}

impl FlowOffice {
    fn raw(&self) -> *mut RawOffice {
        self.office.as_ptr()
    }
}

impl Drop for FlowOffice {
    fn drop(&mut self) {
        unsafe { crustacean_log_reception_drop(self.raw()) };
    }
}

impl Reception for FlowOffice {
    fn listen(&self, call: Call) -> Operation<()> {
        finished(unsafe { crustacean_log_reception_listen(self.raw(), call) })
    }

    fn primacy(&self) -> Primacy {
        let answer = unsafe { crustacean_log_reception_is_primary(self.raw()) };
        flagged(answer, Primacy::Primary, Primacy::Remote)
    }

    fn commission(&self) -> Commission {
        let answer = unsafe { crustacean_log_reception_is_stopped(self.raw()) };
        flagged(answer, Commission::Stopped, Commission::Open)
    }

    fn follow_news(&self) {
        unsafe { crustacean_log_reception_follow_news(self.raw()) };
    }

    fn enrolment(&self) -> Listing {
        let answer = unsafe { crustacean_log_reception_is_enrolled(self.raw()) };
        flagged(answer, Listing::Listed, Listing::Missing)
    }

    fn join_log_system(&self) -> Result<(), Fault> {
        unsafe { crustacean_log_reception_join_log_system(self.raw()) }.finished()
    }

    fn leave_log_system(&self) {
        unsafe { crustacean_log_reception_leave_log_system(self.raw()) };
    }

    fn pop_routers(&self) {
        unsafe { crustacean_log_reception_pop_routers(self.raw()) };
    }

    fn end_epoch(&self) {
        unsafe { crustacean_log_reception_end_epoch(self.raw()) };
    }

    fn stream(&self) {
        unsafe { crustacean_log_reception_stream(self.raw()) };
    }

    fn peek(&self) {
        unsafe { crustacean_log_reception_peek(self.raw()) };
    }

    fn pop(&self) {
        unsafe { crustacean_log_reception_pop(self.raw()) };
    }

    fn commit(&self) {
        unsafe { crustacean_log_reception_commit(self.raw()) };
    }

    fn refuse_commit(&self) {
        unsafe { crustacean_log_reception_refuse_commit(self.raw()) };
    }

    fn lock(&self) {
        unsafe { crustacean_log_reception_lock(self.raw()) };
    }

    fn measure_queue(&self) {
        unsafe { crustacean_log_reception_measure_queue(self.raw()) };
    }

    fn confirm(&self, answer: Answer) {
        unsafe { crustacean_log_reception_confirm(self.raw(), answer) };
    }

    fn disable_pops(&self) {
        unsafe { crustacean_log_reception_disable_pops(self.raw()) };
    }

    fn enable_pops(&self) {
        unsafe { crustacean_log_reception_enable_pops(self.raw()) };
    }

    fn set_recovery_version(&self) {
        unsafe { crustacean_log_reception_set_recovery_version(self.raw()) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_log_reception_hold(
    office: NonNull<RawOffice>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(receive(FlowOffice { office }))
}
