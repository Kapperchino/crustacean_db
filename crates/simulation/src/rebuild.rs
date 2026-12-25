use std::ffi::c_void;

use crustacean_cluster_controller::{
    muster::Muster,
    rebuild::{Amendment, Forbearance, Rebuild, Workshop},
    recollection::Recollection,
};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{RawAnswer, completed},
    muster::{FlowYard, RawMuster},
    recollection::{FlowAnnals, RawAnnals, recollection},
    regent::{FlowThrone, RawThrone},
};

type Act = extern "C-unwind" fn(*mut c_void);
type Ask = extern "C-unwind" fn(*mut c_void) -> i32;
type Begin = extern "C-unwind" fn(*mut c_void) -> *mut RawOperation;

#[repr(C)]
pub struct RawWorkshop {
    context: *mut c_void,
    begin: Ask,
    popped: Begin,
    annals: extern "C-unwind" fn(*mut c_void) -> *mut RawAnnals,
    adopt: Ask,
    muster: extern "C-unwind" fn(*mut c_void) -> RawMuster,
    throne: extern "C-unwind" fn(*mut c_void, f64) -> *mut RawThrone,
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
    type Yard = FlowYard;
    type Throne = FlowThrone;
    type Annals = FlowAnnals;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn begin(&self) -> Result<(), Fault> {
        completed((self.raw.begin)(self.raw.context))
    }

    fn popped(&self) -> Operation<()> {
        finished((self.raw.popped)(self.raw.context))
    }

    fn recollection(&self) -> Recollection<FlowAnnals> {
        recollection((self.raw.annals)(self.raw.context))
    }

    fn adopt(&self) -> Result<(), Fault> {
        completed((self.raw.adopt)(self.raw.context))
    }

    fn muster(&self) -> Muster<FlowYard> {
        Muster::from((self.raw.muster)(self.raw.context))
    }

    fn throne(&self, seconds: f64) -> FlowThrone {
        FlowThrone::from((self.raw.throne)(self.raw.context, seconds))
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
