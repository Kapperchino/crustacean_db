use crustacean_core::error::ErrorCode;
use crustacean_runtime::{event::Event, fault::Fault, host::Host};

const fn genuine(code: i32) -> Fault {
    Fault::genuine(ErrorCode(code))
}

pub const UNSUPPORTED_FORMAT: Fault = genuine(1058);
pub const WRONG_PAGE: Fault = genuine(1068);
pub const DAMAGED_HEADER: Fault = genuine(1069);
pub const UNSUPPORTED_HEADER: Fault = genuine(1070);
pub const UNSUPPORTED_ENCODING: Fault = genuine(1071);
pub const DAMAGED_PAYLOAD: Fault = genuine(1072);
pub const UNEXPECTED_ENCODING: Fault = genuine(1073);
pub const NOT_INITIALIZED: Fault = genuine(1081);
pub const BROKEN_PROMISE: Fault = genuine(1100);

pub fn report_failure(host: &impl Host, fault: Fault, event: Event) {
    if fault.code != Fault::CANCELLED.code {
        host.report(event.because(fault));
    }
}
