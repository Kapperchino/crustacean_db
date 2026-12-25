use std::ffi::c_void;

use crustacean_cluster_controller::docket::{Case, Docket, Kind, clear};
use crustacean_exported::exported;
use crustacean_runtime::fault::Fault;

use crate::{host::FlowHost, memory::completed};

type Act = extern "C-unwind" fn(*mut c_void, usize);
type Ask = extern "C-unwind" fn(*mut c_void, usize) -> i32;

#[repr(C)]
pub struct RawDocket {
    context: *mut c_void,
    id: [u64; 2],
    kind: i32,
    pending: extern "C-unwind" fn(*mut c_void) -> usize,
    case: Ask,
    expire: Act,
    grant: Ask,
    postpone: extern "C-unwind" fn(*mut c_void, usize, i32),
    strike: Act,
}

struct FlowDocket {
    host: FlowHost,
    raw: RawDocket,
}

impl Docket for FlowDocket {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn kind(&self) -> Kind {
        match self.raw.kind {
            0 => Kind::Primary,
            1 => Kind::Remote,
            2 => Kind::Storage,
            _ => Kind::BlobWorker,
        }
    }

    fn pending(&self) -> usize {
        (self.raw.pending)(self.raw.context)
    }

    fn case(&self, index: usize) -> Case {
        match (self.raw.case)(self.raw.context, index) {
            0 => Case::Expired,
            1 => Case::Premature,
            _ => Case::Open,
        }
    }

    fn expire(&self, index: usize) {
        (self.raw.expire)(self.raw.context, index);
    }

    fn grant(&self, index: usize) -> Result<(), Fault> {
        completed((self.raw.grant)(self.raw.context, index))
    }

    fn postpone(&self, index: usize, fault: Fault) {
        (self.raw.postpone)(self.raw.context, index, fault.code.0);
    }

    fn strike(&self, index: usize) {
        (self.raw.strike)(self.raw.context, index);
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_clear_docket(raw: RawDocket) -> i32 {
    let docket = FlowDocket {
        host: FlowHost { id: raw.id },
        raw,
    };
    clear(&docket).map_or_else(|fault| fault.code.0, |()| 0)
}
