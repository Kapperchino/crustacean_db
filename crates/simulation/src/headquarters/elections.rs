use std::ptr::NonNull;

use crustacean_cluster_controller::candidacy::{Elections, keep_seeking};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::flow::{Outcome, RawCompletion, RawOperation, finished};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_elections_drop(office: *mut RawOffice);

    fn crustacean_elections_election(office: *mut RawOffice) -> Outcome;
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
        unsafe { crustacean_elections_drop(self.raw()) };
    }
}

impl Elections for FlowOffice {
    fn hold(&self) -> Result<Operation<()>, Fault> {
        let election = unsafe { crustacean_elections_election(self.raw()) }.result()?;
        Ok(finished(election as *mut RawOperation))
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_elections_hold(
    office: NonNull<RawOffice>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(keep_seeking(FlowOffice { office }))
}
