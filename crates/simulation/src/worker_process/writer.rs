use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_runtime::host::Operation;
use crustacean_worker::errands::{Response, TraceWriter, watch_trace_writer};

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_trace_writer_drop(office: *mut RawOffice);
    fn crustacean_trace_writer_interval(office: *mut RawOffice) -> f64;
    fn crustacean_trace_writer_ping(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_trace_writer_publish(office: *mut RawOffice, response: Response);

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
        unsafe { crustacean_trace_writer_drop(self.raw()) };
    }
}

impl TraceWriter for FlowOffice {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn interval(&self) -> f64 {
        unsafe { crustacean_trace_writer_interval(self.raw()) }
    }

    fn ping(&self) -> Operation<()> {
        finished(unsafe { crustacean_trace_writer_ping(self.raw()) })
    }

    fn publish(&self, response: Response) {
        unsafe { crustacean_trace_writer_publish(self.raw(), response) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_trace_writer_hold(
    office: NonNull<RawOffice>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    completion.run::<()>(watch_trace_writer(FlowOffice { office, host }))
}
