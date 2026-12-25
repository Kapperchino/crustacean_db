use std::ffi::c_void;

use crustacean_cluster_controller::rebuild::{Amendment, Forbearance, Rebuild, Workshop};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{RawAnswer, completed},
};

type Act = extern "C-unwind" fn(*mut c_void);
type Ask = extern "C-unwind" fn(*mut c_void) -> i32;
type Begin = extern "C-unwind" fn(*mut c_void) -> *mut RawOperation;

#[repr(C)]
pub struct RawWorkshop {
    context: *mut c_void,
    begin: Ask,
    popped: Begin,
    read_system: Begin,
    adopt: Ask,
    recruit: Ask,
    recruits: Begin,
    emergency: extern "C-unwind" fn(*mut c_void, f64) -> *mut RawOperation,
    amend: extern "C-unwind" fn(*mut c_void) -> RawAnswer,
    conclude: Ask,
    release: Act,
    seconds: f64,
    growth: f64,
    ceiling: f64,
}

impl From<&RawWorkshop> for Forbearance {
    fn from(raw: &RawWorkshop) -> Self {
        Self {
            seconds: raw.seconds,
            growth: raw.growth,
            ceiling: raw.ceiling,
        }
    }
}

struct FlowWorkshop {
    host: FlowHost,
    raw: RawWorkshop,
}

impl Workshop for FlowWorkshop {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn begin(&self) -> Result<(), Fault> {
        completed((self.raw.begin)(self.raw.context))
    }

    fn popped(&self) -> Operation<()> {
        finished((self.raw.popped)(self.raw.context))
    }

    fn read_system(&self) -> Operation<()> {
        finished((self.raw.read_system)(self.raw.context))
    }

    fn adopt(&self) -> Result<(), Fault> {
        completed((self.raw.adopt)(self.raw.context))
    }

    fn recruit(&self) -> Result<(), Fault> {
        completed((self.raw.recruit)(self.raw.context))
    }

    fn recruits(&self) -> Operation<()> {
        finished((self.raw.recruits)(self.raw.context))
    }

    fn emergency(&self, seconds: f64) -> Operation<()> {
        finished((self.raw.emergency)(self.raw.context, seconds))
    }

    fn amend(&self) -> Result<Amendment, Fault> {
        let material = (self.raw.amend)(self.raw.context);
        material.decide(Amendment::Material, Amendment::Immaterial)
    }

    fn conclude(&self) -> Result<(), Fault> {
        completed((self.raw.conclude)(self.raw.context))
    }
}

impl Drop for FlowWorkshop {
    fn drop(&mut self) {
        (self.raw.release)(self.raw.context);
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_rebuild(raw: RawWorkshop, completion: RawCompletion) -> u64 {
    let rebuild = Rebuild {
        forbearance: Forbearance::from(&raw),
        workshop: FlowWorkshop {
            host: FlowHost { id: [0, 0] },
            raw,
        },
    };
    completion.run(rebuild.run())
}
