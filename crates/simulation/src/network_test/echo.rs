use std::ptr::NonNull;

use super::{clock, print, style};
use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
};
use crustacean_exported::exported;
use crustacean_launch::network_test::{Call, EchoServer, Stream, Style, echo};
use crustacean_runtime::host::Operation;

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_echo_server_drop(office: *mut RawOffice);
    fn crustacean_echo_server_listen(office: *mut RawOffice, call: Call) -> *mut RawOperation;
    fn crustacean_echo_server_reply(office: *mut RawOffice);
    fn crustacean_echo_server_report_in(office: *mut RawOffice, seconds: f64);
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
        unsafe { crustacean_echo_server_drop(self.raw()) };
    }
}

impl EchoServer for FlowOffice {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn listen(&self, call: Call) -> Operation<()> {
        finished(unsafe { crustacean_echo_server_listen(self.raw(), call) })
    }

    fn reply(&self) {
        unsafe { crustacean_echo_server_reply(self.raw()) };
    }

    fn style(&self) -> Style {
        style()
    }

    fn report_in(&self, seconds: f64) {
        unsafe { crustacean_echo_server_report_in(self.raw(), seconds) };
    }

    fn clock(&self) -> f64 {
        clock()
    }

    fn print(&self, stream: Stream, line: &str) {
        print(stream, line);
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_echo_server_hold(
    office: NonNull<RawOffice>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    completion.run::<()>(echo(FlowOffice { office, host }))
}
