use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_log::service::{LogService, Reach, Removal, serve_generation};
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_log_service_drop(office: *mut RawOffice);
    fn crustacean_log_service_open(office: *mut RawOffice, reach: Reach);
    fn crustacean_log_service_work(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_log_service_remove(office: *mut RawOffice) -> Outcome;
    fn crustacean_log_service_is_removed(office: *mut RawOffice) -> i32;
    fn crustacean_log_service_removal(office: *mut RawOffice) -> Outcome;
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
        unsafe { crustacean_log_service_drop(self.raw()) };
    }
}

impl LogService for FlowOffice {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn open(&self, reach: Reach) {
        unsafe { crustacean_log_service_open(self.raw(), reach) };
    }

    fn work(&self) -> Operation<()> {
        finished(unsafe { crustacean_log_service_work(self.raw()) })
    }

    fn remove(&self) -> Result<(), Fault> {
        unsafe { crustacean_log_service_remove(self.raw()) }.finished()
    }

    fn removal(&self) -> Removal {
        match unsafe { crustacean_log_service_is_removed(self.raw()) } {
            0 => Removal::Awaited,
            _ => Removal::Due(
                unsafe { crustacean_log_service_removal(self.raw()) }
                    .finished()
                    .err()
                    .unwrap_or(Fault::INTERNAL),
            ),
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_log_service_hold(
    office: NonNull<RawOffice>,
    server: *const [u64; 2],
    completion: RawCompletion,
    reach: Reach,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    completion.run::<()>(serve_generation(FlowOffice { office, host }, reach))
}
