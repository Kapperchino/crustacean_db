use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_log::service::{Ending, Publication, RecoveryDesk, answer_recovered};
use crustacean_runtime::host::Operation;
use futures::TryFutureExt;

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::flagged,
};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_log_recovery_drop(office: *mut RawOffice);
    fn crustacean_log_recovery_recovered(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_log_recovery_is_withheld(office: *mut RawOffice) -> i32;
    fn crustacean_log_recovery_report_withheld(office: *mut RawOffice);
    fn crustacean_log_recovery_report(office: *mut RawOffice, ending: Ending);
    fn crustacean_log_recovery_completion_request(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_log_recovery_answer_completion(office: *mut RawOffice, ending: Ending);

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
        unsafe { crustacean_log_recovery_drop(self.raw()) };
    }
}

impl RecoveryDesk for FlowOffice {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn recovered(&self) -> Operation<()> {
        finished(unsafe { crustacean_log_recovery_recovered(self.raw()) })
    }

    fn publication(&self) -> Publication {
        let answer = unsafe { crustacean_log_recovery_is_withheld(self.raw()) };
        flagged(answer, Publication::Withheld, Publication::Allowed)
    }

    fn report_withheld(&self) {
        unsafe { crustacean_log_recovery_report_withheld(self.raw()) };
    }

    fn report(&self, ending: Ending) {
        unsafe { crustacean_log_recovery_report(self.raw(), ending) };
    }

    fn completion_request(&self) -> Operation<()> {
        finished(unsafe { crustacean_log_recovery_completion_request(self.raw()) })
    }

    fn answer_completion(&self, ending: Ending) {
        unsafe { crustacean_log_recovery_answer_completion(self.raw(), ending) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_log_recovery_hold(
    office: NonNull<RawOffice>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    completion
        .run::<()>(answer_recovered(FlowOffice { office, host }).map_ok(|never| match never {}))
}
