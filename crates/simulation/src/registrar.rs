use std::ffi::c_void;

use crustacean_cluster_controller::registrar::{Proxies, Registry, Standing, keep_registered};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::completed,
};

type Act = extern "C-unwind" fn(*mut c_void);

#[repr(C)]
pub struct RawRegistry {
    context: *mut c_void,
    listen: Act,
    summons: extern "C-unwind" fn(*mut c_void) -> *mut RawOperation,
    announce: extern "C-unwind" fn(*mut c_void) -> i32,
    standing: extern "C-unwind" fn(*mut c_void) -> i32,
    publish_logs: Act,
    register: extern "C-unwind" fn(*mut c_void, i32) -> *mut RawOperation,
    release: Act,
}

struct FlowRegistry {
    host: FlowHost,
    raw: RawRegistry,
}

impl Registry for FlowRegistry {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn listen(&self) {
        (self.raw.listen)(self.raw.context);
    }

    fn summons(&self) -> Operation<()> {
        finished((self.raw.summons)(self.raw.context))
    }

    fn announce(&self) -> Result<(), Fault> {
        completed((self.raw.announce)(self.raw.context))
    }

    fn standing(&self) -> Standing {
        match (self.raw.standing)(self.raw.context) {
            0 => Standing::Unrecorded,
            1 => Standing::Recorded,
            _ => Standing::Serving,
        }
    }

    fn publish_logs(&self) {
        (self.raw.publish_logs)(self.raw.context);
    }

    fn register(&self, proxies: Proxies) -> Operation<()> {
        let permanent = match proxies {
            Proxies::Provisional => 0,
            Proxies::Permanent => 1,
        };
        finished((self.raw.register)(self.raw.context, permanent))
    }
}

impl Drop for FlowRegistry {
    fn drop(&mut self) {
        (self.raw.release)(self.raw.context);
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_keep_registered(
    raw: RawRegistry,
    completion: RawCompletion,
) -> u64 {
    completion.run(keep_registered(FlowRegistry {
        host: FlowHost { id: [0, 0] },
        raw,
    }))
}
