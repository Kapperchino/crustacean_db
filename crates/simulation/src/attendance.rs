use std::ffi::c_void;

use crustacean_cluster_controller::attendance::{
    Post, Presence, Reboots, Register, attend, track_reboot,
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

#[repr(C)]
pub struct RawPost {
    context: *mut c_void,
    failure: Begin,
    enter: Act,
    available: Ask,
    presence_change: Begin,
    welcome_back: Act,
    strike_off: Act,
    release: Act,
}

struct FlowPost {
    host: FlowHost,
    raw: RawPost,
}

impl Post for FlowPost {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn failure(&self) -> Operation<()> {
        finished((self.raw.failure)(self.raw.context))
    }

    fn enter(&self) {
        (self.raw.enter)(self.raw.context);
    }

    fn presence(&self) -> Presence {
        let available = (self.raw.available)(self.raw.context);
        flagged(available, Presence::Available, Presence::Unavailable)
    }

    fn presence_change(&self) -> Operation<()> {
        finished((self.raw.presence_change)(self.raw.context))
    }

    fn welcome_back(&self) {
        (self.raw.welcome_back)(self.raw.context);
    }

    fn strike_off(&self) {
        (self.raw.strike_off)(self.raw.context);
    }
}

impl Drop for FlowPost {
    fn drop(&mut self) {
        (self.raw.release)(self.raw.context);
    }
}

#[repr(C)]
pub struct RawReboots {
    known: i32,
    count: i32,
}

#[repr(C)]
pub struct RawRegister {
    context: *mut c_void,
    note_reboot: extern "C-unwind" fn(*mut c_void) -> i32,
    forget_reboot: extern "C-unwind" fn(*mut c_void) -> RawReboots,
    reconsider: Act,
    release: Act,
    memory: f64,
}

struct FlowRegister {
    host: FlowHost,
    raw: RawRegister,
}

impl Register for FlowRegister {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn note_reboot(&self) -> Result<(), Fault> {
        completed((self.raw.note_reboot)(self.raw.context))
    }

    fn forget_reboot(&self) -> Option<Reboots> {
        let RawReboots { known, count } = (self.raw.forget_reboot)(self.raw.context);
        flagged(known, Some(Reboots(count)), None)
    }

    fn reconsider(&self) {
        (self.raw.reconsider)(self.raw.context);
    }
}

impl Drop for FlowRegister {
    fn drop(&mut self) {
        (self.raw.release)(self.raw.context);
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_attend(raw: RawPost, completion: RawCompletion) -> u64 {
    completion.run(attend(FlowPost {
        host: FlowHost { id: [0, 0] },
        raw,
    }))
}

#[exported]
pub extern "C-unwind" fn crustacean_track_reboot(
    raw: RawRegister,
    completion: RawCompletion,
) -> u64 {
    let memory = raw.memory;
    let register = FlowRegister {
        host: FlowHost { id: [0, 0] },
        raw,
    };
    completion.run(track_reboot(register, memory))
}
