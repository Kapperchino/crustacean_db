use std::ptr::NonNull;

use crustacean_cluster_controller::status_desk::{Queue, StatusDesk, StatusPace, serve_status};
use crustacean_exported::exported;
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
    fn crustacean_status_server_drop(office: *mut RawOffice);
    fn crustacean_status_server_request(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_status_server_count_first(office: *mut RawOffice);
    fn crustacean_status_server_accept(office: *mut RawOffice);
    fn crustacean_status_server_is_waiting(office: *mut RawOffice) -> i32;
    fn crustacean_status_server_take(office: *mut RawOffice);
    fn crustacean_status_server_refuse(office: *mut RawOffice);
    fn crustacean_status_server_survey(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_status_server_answer_last(office: *mut RawOffice);
    fn crustacean_status_server_report_failure(office: *mut RawOffice, fault: Outcome);
    fn crustacean_status_server_pace(office: *mut RawOffice) -> StatusPace;
    fn crustacean_status_server_accepted(office: *mut RawOffice) -> usize;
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
        unsafe { crustacean_status_server_drop(self.raw()) };
    }
}

impl StatusDesk for FlowOffice {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn request(&self) -> Operation<()> {
        finished(unsafe { crustacean_status_server_request(self.raw()) })
    }

    fn count_first(&self) {
        unsafe { crustacean_status_server_count_first(self.raw()) };
    }

    fn accept(&self) {
        unsafe { crustacean_status_server_accept(self.raw()) };
    }

    fn queue(&self) -> Queue {
        let answer = unsafe { crustacean_status_server_is_waiting(self.raw()) };
        flagged(answer, Queue::Waiting, Queue::Empty)
    }

    fn take(&self) {
        unsafe { crustacean_status_server_take(self.raw()) };
    }

    fn refuse(&self) {
        unsafe { crustacean_status_server_refuse(self.raw()) };
    }

    fn survey(&self) -> Operation<()> {
        finished(unsafe { crustacean_status_server_survey(self.raw()) })
    }

    fn answer_last(&self) {
        unsafe { crustacean_status_server_answer_last(self.raw()) };
    }

    fn report_failure(&self, fault: &Fault) {
        unsafe { crustacean_status_server_report_failure(self.raw(), Outcome::from(*fault)) };
    }

    fn pace(&self) -> StatusPace {
        unsafe { crustacean_status_server_pace(self.raw()) }
    }

    fn accepted(&self) -> usize {
        unsafe { crustacean_status_server_accepted(self.raw()) }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_status_server_hold(
    office: NonNull<RawOffice>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    completion.run::<()>(serve_status(FlowOffice { office, host }))
}
