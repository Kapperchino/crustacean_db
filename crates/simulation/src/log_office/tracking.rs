use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_log::service::{TrackingDesk, answer_trackers};
use crustacean_runtime::host::Operation;
use futures::TryFutureExt;

use crate::flow::{RawCompletion, RawOperation, finished};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_log_tracking_drop(office: *mut RawOffice);
    fn crustacean_log_tracking_tracking_request(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_log_tracking_track(office: *mut RawOffice);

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
        unsafe { crustacean_log_tracking_drop(self.raw()) };
    }
}

impl TrackingDesk for FlowOffice {
    fn tracking_request(&self) -> Operation<()> {
        finished(unsafe { crustacean_log_tracking_tracking_request(self.raw()) })
    }

    fn track(&self) {
        unsafe { crustacean_log_tracking_track(self.raw()) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_log_tracking_hold(
    office: NonNull<RawOffice>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(answer_trackers(FlowOffice { office }).map_ok(|never| match never {}))
}
