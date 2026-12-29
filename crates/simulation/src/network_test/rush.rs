use std::ptr::NonNull;

use super::{clock, print, style};
use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
};
use crustacean_exported::exported;
use crustacean_launch::network_test::{EchoClient, Load, Stream, rush};
use crustacean_runtime::host::Operation;

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_echo_client_drop(office: *mut RawOffice);
    fn crustacean_echo_client_ask(office: *mut RawOffice, server: usize) -> *mut RawOperation;
    fn crustacean_echo_client_load(office: *mut RawOffice) -> RawLoad;
}

#[repr(C)]
struct RawLoad {
    clients: usize,
    servers: usize,
    requests: u32,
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
        unsafe { crustacean_echo_client_drop(self.raw()) };
    }
}

impl EchoClient for FlowOffice {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn ask(&self, server: usize) -> Operation<()> {
        finished(unsafe { crustacean_echo_client_ask(self.raw(), server) })
    }

    fn load(&self) -> Load {
        let raw = unsafe { crustacean_echo_client_load(self.raw()) };
        Load {
            style: style(),
            clients: raw.clients,
            servers: raw.servers,
            requests: Some(raw.requests).filter(|requests| *requests != 0),
        }
    }

    fn clock(&self) -> f64 {
        clock()
    }

    fn print(&self, stream: Stream, line: &str) {
        print(stream, line);
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_echo_client_hold(
    office: NonNull<RawOffice>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    completion.run::<()>(rush(FlowOffice { office, host }))
}
