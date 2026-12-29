use std::ptr::NonNull;

use crustacean_cluster_controller::headquarters::{
    Call, End, Headquarters, Need, Supply, Vacancy, command,
};
use crustacean_exported::exported;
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
    fn crustacean_headquarters_drop(office: *mut RawOffice);
    fn crustacean_headquarters_open(office: *mut RawOffice);
    fn crustacean_headquarters_listen(office: *mut RawOffice, call: Call) -> *mut RawOperation;
    fn crustacean_headquarters_end(office: *mut RawOffice, end: End);
    fn crustacean_headquarters_end_failed(office: *mut RawOffice, fault: Outcome);
    fn crustacean_headquarters_open_database(office: *mut RawOffice);
    fn crustacean_headquarters_register_worker(office: *mut RawOffice);
    fn crustacean_headquarters_list_workers(office: *mut RawOffice);
    fn crustacean_headquarters_list_client_workers(office: *mut RawOffice);
    fn crustacean_headquarters_ping_workers(office: *mut RawOffice);
    fn crustacean_headquarters_register_master(office: *mut RawOffice);
    fn crustacean_headquarters_record_health(office: *mut RawOffice);
    fn crustacean_headquarters_send_server_info(office: *mut RawOffice);
    fn crustacean_headquarters_greet(office: *mut RawOffice);
    fn crustacean_headquarters_knows_classes(office: *mut RawOffice) -> i32;
    fn crustacean_headquarters_failure(office: *mut RawOffice) -> Outcome;
    fn crustacean_headquarters_is_critical(office: *mut RawOffice, vacancy: Vacancy) -> i32;
    fn crustacean_headquarters_fill(office: *mut RawOffice, vacancy: Vacancy) -> Outcome;
    fn crustacean_headquarters_postpone(office: *mut RawOffice, vacancy: Vacancy, fault: Outcome);
    fn crustacean_headquarters_report_unfilled(
        office: *mut RawOffice,
        vacancy: Vacancy,
        fault: Outcome,
    );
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
        unsafe { crustacean_headquarters_drop(self.raw()) };
    }
}

impl Headquarters for FlowOffice {
    fn open(&self) {
        unsafe { crustacean_headquarters_open(self.raw()) };
    }

    fn listen(&self, call: Call) -> Operation<()> {
        finished(unsafe { crustacean_headquarters_listen(self.raw(), call) })
    }

    fn end(&self, end: End) {
        unsafe { crustacean_headquarters_end(self.raw(), end) };
    }

    fn end_failed(&self, fault: &Fault) {
        unsafe { crustacean_headquarters_end_failed(self.raw(), Outcome::from(*fault)) };
    }

    fn open_database(&self) {
        unsafe { crustacean_headquarters_open_database(self.raw()) };
    }

    fn register_worker(&self) {
        unsafe { crustacean_headquarters_register_worker(self.raw()) };
    }

    fn list_workers(&self) {
        unsafe { crustacean_headquarters_list_workers(self.raw()) };
    }

    fn list_client_workers(&self) {
        unsafe { crustacean_headquarters_list_client_workers(self.raw()) };
    }

    fn ping_workers(&self) {
        unsafe { crustacean_headquarters_ping_workers(self.raw()) };
    }

    fn register_master(&self) {
        unsafe { crustacean_headquarters_register_master(self.raw()) };
    }

    fn record_health(&self) {
        unsafe { crustacean_headquarters_record_health(self.raw()) };
    }

    fn send_server_info(&self) {
        unsafe { crustacean_headquarters_send_server_info(self.raw()) };
    }

    fn greet(&self) {
        unsafe { crustacean_headquarters_greet(self.raw()) };
    }

    fn supply(&self) -> Supply {
        let answer = unsafe { crustacean_headquarters_knows_classes(self.raw()) };
        flagged(answer, Supply::Known, Supply::Unknown)
    }

    fn failure(&self) -> Option<Fault> {
        unsafe { crustacean_headquarters_failure(self.raw()) }
            .finished()
            .err()
    }

    fn need(&self, vacancy: Vacancy) -> Need {
        let is_critical = unsafe { crustacean_headquarters_is_critical(self.raw(), vacancy) };
        flagged(is_critical, Need::Critical, Need::Ordinary)
    }

    fn fill(&self, vacancy: Vacancy) -> Result<(), Fault> {
        unsafe { crustacean_headquarters_fill(self.raw(), vacancy) }.finished()
    }

    fn postpone(&self, vacancy: Vacancy, fault: &Fault) {
        let fault = Outcome::from(*fault);
        unsafe { crustacean_headquarters_postpone(self.raw(), vacancy, fault) };
    }

    fn report_unfilled(&self, vacancy: Vacancy, fault: &Fault) {
        let fault = Outcome::from(*fault);
        unsafe { crustacean_headquarters_report_unfilled(self.raw(), vacancy, fault) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_headquarters_hold(
    office: NonNull<RawOffice>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(command(FlowOffice { office }))
}
