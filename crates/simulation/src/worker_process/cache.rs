use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_worker::errands::{Cache, keep_cache};

use crate::flow::{Outcome, RawCompletion, RawOperation, finished};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_cache_keeper_drop(office: *mut RawOffice);
    fn crustacean_cache_keeper_work(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_cache_keeper_report_end(office: *mut RawOffice);
    fn crustacean_cache_keeper_report_failure(office: *mut RawOffice, fault: Outcome);
    fn crustacean_cache_keeper_restart(office: *mut RawOffice);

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
        unsafe { crustacean_cache_keeper_drop(self.raw()) };
    }
}

impl Cache for FlowOffice {
    fn work(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_keeper_work(self.raw()) })
    }

    fn report_end(&self) {
        unsafe { crustacean_cache_keeper_report_end(self.raw()) };
    }

    fn report_failure(&self, fault: &Fault) {
        unsafe { crustacean_cache_keeper_report_failure(self.raw(), Outcome::from(*fault)) };
    }

    fn restart(&self) {
        unsafe { crustacean_cache_keeper_restart(self.raw()) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_cache_keeper_hold(
    office: NonNull<RawOffice>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(keep_cache(FlowOffice { office }))
}
