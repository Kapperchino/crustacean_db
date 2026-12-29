use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_runtime::fault::Fault;
use crustacean_worker::errands::{Position, Profiler, Profiling, profile};

use crate::{
    flow::{Outcome, RawCompletion},
    host::FlowHost,
};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_profiler_drop(office: *mut RawOffice);
    fn crustacean_profiler_seconds(office: *mut RawOffice) -> f64;
    fn crustacean_profiler_dump_heap(office: *mut RawOffice);
    fn crustacean_profiler_kind(office: *mut RawOffice) -> i32;
    fn crustacean_profiler_switch(office: *mut RawOffice, position: Position) -> Outcome;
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
        unsafe { crustacean_profiler_drop(self.raw()) };
    }
}

impl Profiler for FlowOffice {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn seconds(&self) -> f64 {
        unsafe { crustacean_profiler_seconds(self.raw()) }
    }

    fn dump_heap(&self) {
        unsafe { crustacean_profiler_dump_heap(self.raw()) };
    }

    fn profiling(&self) -> Profiling {
        match unsafe { crustacean_profiler_kind(self.raw()) } {
            0 => Profiling::HeapDump,
            1 => Profiling::Switch,
            _ => Profiling::Run,
        }
    }

    fn switch(&self, position: Position) -> Result<(), Fault> {
        unsafe { crustacean_profiler_switch(self.raw(), position) }.finished()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_profiler_hold(
    office: NonNull<RawOffice>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    completion.run::<()>(profile(FlowOffice { office, host }))
}
