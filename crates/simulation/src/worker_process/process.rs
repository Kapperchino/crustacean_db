use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_worker::process::{Ambition, Process, run_process};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    front::unless_null,
};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_process_drop(office: *mut RawOffice);
    fn crustacean_process_prepare(office: *mut RawOffice) -> Outcome;
    fn crustacean_process_begin(office: *mut RawOffice) -> Outcome;
    fn crustacean_process_lock_folder(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_process_check_software(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_process_introduce(office: *mut RawOffice) -> Outcome;
    fn crustacean_process_watch_leader(office: *mut RawOffice, ambition: Ambition);
    fn crustacean_process_serve(office: *mut RawOffice) -> Outcome;
    fn crustacean_process_work(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_process_dismiss(office: *mut RawOffice);
    fn crustacean_process_report_zombie(office: *mut RawOffice, fault: Outcome);
    fn crustacean_process_configuration(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_process_ambition(office: *mut RawOffice) -> Ambition;
    fn crustacean_process_explained(office: *mut RawOffice, fault: Outcome) -> Outcome;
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
        unsafe { crustacean_process_drop(self.raw()) };
    }
}

impl Process for FlowOffice {
    fn prepare(&self) -> Result<(), Fault> {
        unsafe { crustacean_process_prepare(self.raw()) }.finished()
    }

    fn begin(&self) -> Result<(), Fault> {
        unsafe { crustacean_process_begin(self.raw()) }.finished()
    }

    fn lock_folder(&self) -> Operation<()> {
        finished(unsafe { crustacean_process_lock_folder(self.raw()) })
    }

    fn check_software(&self) -> Operation<()> {
        finished(unsafe { crustacean_process_check_software(self.raw()) })
    }

    fn introduce(&self) -> Result<(), Fault> {
        unsafe { crustacean_process_introduce(self.raw()) }.finished()
    }

    fn watch_leader(&self, ambition: Ambition) {
        unsafe { crustacean_process_watch_leader(self.raw(), ambition) };
    }

    fn serve(&self) -> Result<(), Fault> {
        unsafe { crustacean_process_serve(self.raw()) }.finished()
    }

    fn work(&self) -> Operation<()> {
        finished(unsafe { crustacean_process_work(self.raw()) })
    }

    fn dismiss(&self) {
        unsafe { crustacean_process_dismiss(self.raw()) };
    }

    fn report_zombie(&self, fault: &Fault) {
        unsafe { crustacean_process_report_zombie(self.raw(), Outcome::from(*fault)) };
    }

    fn configuration(&self) -> Option<Operation<()>> {
        unless_null(unsafe { crustacean_process_configuration(self.raw()) }).map(finished)
    }

    fn ambition(&self) -> Ambition {
        unsafe { crustacean_process_ambition(self.raw()) }
    }

    fn explained(&self, fault: Fault) -> Fault {
        unsafe { crustacean_process_explained(self.raw(), Outcome::from(fault)) }
            .finished()
            .err()
            .unwrap_or(fault)
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_process_hold(
    office: NonNull<RawOffice>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(run_process(FlowOffice { office }))
}
