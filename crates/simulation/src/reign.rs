use std::ffi::c_void;

use crustacean_cluster_controller::reign::{
    Acquaintance, Dynasty, Palace, Suspicion, Tenure, Vigilance,
};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{completed, flagged},
};

type Act = extern "C-unwind" fn(*mut c_void);
type Ask = extern "C-unwind" fn(*mut c_void) -> i32;
type Begin = extern "C-unwind" fn(*mut c_void) -> *mut RawOperation;

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawVigilance {
    reaction: f64,
    slope_during_recovery: f64,
    seconds_until_certain: f64,
    interlude: f64,
}

#[repr(C)]
pub struct RawPalace {
    context: *mut c_void,
    id: [u64; 2],
    recruit: Begin,
    enthrone: Ask,
    note_recovery: Act,
    recovery: Begin,
    registered: Ask,
    downfall: extern "C-unwind" fn(*mut c_void, f64, f64) -> *mut RawOperation,
    news: Begin,
    dispatch: Begin,
    acknowledge: Ask,
    desertion: Begin,
    resigning: Ask,
    note_loss: Act,
    note_failure: extern "C-unwind" fn(*mut c_void, i32),
    abandon: Act,
    settle_actors: Begin,
    clear_actors: Act,
    rest: Begin,
    dismiss_requests: Act,
    release: Act,
    vigilance: RawVigilance,
}

struct FlowPalace {
    host: FlowHost,
    raw: RawPalace,
}

impl FlowPalace {
    fn begin(&self, begin: Begin) -> Operation<()> {
        finished(begin(self.raw.context))
    }
}

impl Palace for FlowPalace {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn recruit(&self) -> Operation<()> {
        self.begin(self.raw.recruit)
    }

    fn enthrone(&self) -> Result<(), Fault> {
        completed((self.raw.enthrone)(self.raw.context))
    }

    fn note_recovery(&self) {
        (self.raw.note_recovery)(self.raw.context);
    }

    fn recovery(&self) -> Operation<()> {
        self.begin(self.raw.recovery)
    }

    fn acquaintance(&self) -> Acquaintance {
        let registered = (self.raw.registered)(self.raw.context);
        flagged(
            registered,
            Acquaintance::Registered,
            Acquaintance::Unregistered,
        )
    }

    fn downfall(&self, suspicion: Suspicion) -> Operation<()> {
        let Suspicion { reaction, slope } = suspicion;
        finished((self.raw.downfall)(self.raw.context, reaction, slope))
    }

    fn news(&self) -> Operation<()> {
        self.begin(self.raw.news)
    }

    fn dispatch(&self) -> Operation<()> {
        self.begin(self.raw.dispatch)
    }

    fn acknowledge(&self) -> Result<(), Fault> {
        completed((self.raw.acknowledge)(self.raw.context))
    }

    fn desertion(&self) -> Operation<()> {
        self.begin(self.raw.desertion)
    }

    fn tenure(&self) -> Tenure {
        let resigning = (self.raw.resigning)(self.raw.context);
        flagged(resigning, Tenure::Resigning, Tenure::Continuing)
    }

    fn note_loss(&self) {
        (self.raw.note_loss)(self.raw.context);
    }

    fn note_failure(&self, fault: Fault) {
        (self.raw.note_failure)(self.raw.context, fault.code.0);
    }

    fn abandon(&self) {
        (self.raw.abandon)(self.raw.context);
    }

    fn settle_actors(&self) -> Operation<()> {
        self.begin(self.raw.settle_actors)
    }

    fn clear_actors(&self) {
        (self.raw.clear_actors)(self.raw.context);
    }

    fn rest(&self) -> Operation<()> {
        self.begin(self.raw.rest)
    }

    fn dismiss_requests(&self) {
        (self.raw.dismiss_requests)(self.raw.context);
    }
}

impl Drop for FlowPalace {
    fn drop(&mut self) {
        (self.raw.release)(self.raw.context);
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_endure(raw: RawPalace, completion: RawCompletion) -> u64 {
    let RawVigilance {
        reaction,
        slope_during_recovery,
        seconds_until_certain,
        interlude,
    } = raw.vigilance;
    let dynasty = Dynasty {
        vigilance: Vigilance {
            reaction,
            slope_during_recovery,
            seconds_until_certain,
        },
        interlude,
        palace: FlowPalace {
            host: FlowHost { id: raw.id },
            raw,
        },
    };
    completion.run(dynasty.endure())
}
