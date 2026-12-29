use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_log::office::{Activity, IdleLog, spill_when_idle};

use crate::{flow::RawCompletion, host::FlowHost, memory::flagged};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_idle_log_drop(office: *mut RawOffice);
    fn crustacean_idle_log_is_active(office: *mut RawOffice) -> i32;
    fn crustacean_idle_log_spill(office: *mut RawOffice);
    fn crustacean_idle_log_report_active(office: *mut RawOffice);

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
        unsafe { crustacean_idle_log_drop(self.raw()) };
    }
}

impl IdleLog for FlowOffice {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn activity(&self) -> Activity {
        let answer = unsafe { crustacean_idle_log_is_active(self.raw()) };
        flagged(answer, Activity::Active, Activity::Superseded)
    }

    fn spill(&self) {
        unsafe { crustacean_idle_log_spill(self.raw()) };
    }

    fn report_active(&self) {
        unsafe { crustacean_idle_log_report_active(self.raw()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_idle_log_hold(
    office: NonNull<RawOffice>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    completion.run::<()>(spill_when_idle(FlowOffice { office, host }))
}
