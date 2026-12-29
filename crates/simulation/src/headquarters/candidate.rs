use std::ptr::NonNull;

use crustacean_cluster_controller::candidacy::{
    Candidate, Connection, Persistence, Throne, seek_office,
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
    fn crustacean_candidate_drop(office: *mut RawOffice);
    fn crustacean_candidate_stand(office: *mut RawOffice, connection: Connection);
    fn crustacean_candidate_is_elected(office: *mut RawOffice) -> i32;
    fn crustacean_candidate_throne_change(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_candidate_defeat(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_candidate_replacement(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_candidate_is_replaced(office: *mut RawOffice) -> i32;
    fn crustacean_candidate_take_office(office: *mut RawOffice);
    fn crustacean_candidate_rule(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_candidate_report_reign_end(office: *mut RawOffice, fault: Outcome);
    fn crustacean_candidate_report_candidacy_end(office: *mut RawOffice, fault: Outcome);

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
        unsafe { crustacean_candidate_drop(self.raw()) };
    }
}

impl Candidate for FlowOffice {
    fn stand(&self, connection: Connection) {
        unsafe { crustacean_candidate_stand(self.raw(), connection) };
    }

    fn throne(&self) -> Throne {
        let answer = unsafe { crustacean_candidate_is_elected(self.raw()) };
        flagged(answer, Throne::Ours, Throne::Another)
    }

    fn throne_change(&self) -> Operation<()> {
        finished(unsafe { crustacean_candidate_throne_change(self.raw()) })
    }

    fn defeat(&self) -> Operation<()> {
        finished(unsafe { crustacean_candidate_defeat(self.raw()) })
    }

    fn replacement(&self) -> Operation<()> {
        finished(unsafe { crustacean_candidate_replacement(self.raw()) })
    }

    fn persistence(&self) -> Persistence {
        let answer = unsafe { crustacean_candidate_is_replaced(self.raw()) };
        flagged(answer, Persistence::Replaced, Persistence::Standing)
    }

    fn take_office(&self) {
        unsafe { crustacean_candidate_take_office(self.raw()) };
    }

    fn rule(&self) -> Operation<()> {
        finished(unsafe { crustacean_candidate_rule(self.raw()) })
    }

    fn report_reign_end(&self, fault: &Fault) {
        unsafe { crustacean_candidate_report_reign_end(self.raw(), Outcome::from(*fault)) };
    }

    fn report_candidacy_end(&self, fault: &Fault) {
        unsafe { crustacean_candidate_report_candidacy_end(self.raw(), Outcome::from(*fault)) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_candidate_hold(
    office: NonNull<RawOffice>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(seek_office(FlowOffice { office }))
}
