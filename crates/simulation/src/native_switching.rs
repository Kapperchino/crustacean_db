use crustacean_exported::exported;
use crustacean_native_client::{
    multi_version::{Initialization, Origin, Protocol},
    switching::{Change, Held, Naming, Opening, SharedState, Situation, share},
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};

use crate::{
    desk::{RawDesk, Seat},
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::flagged,
};

#[repr(C)]
pub struct RawSituation {
    initialization: Initialization,
    is_known: i32,
    known: u64,
    next: u64,
    has_client: i32,
    is_loaded: i32,
    opens_at_once: i32,
}

#[exported]
pub extern "C-unwind" fn crustacean_protocol_change(raw: RawSituation) -> Change {
    let origin = flagged(raw.is_loaded, Origin::Loaded, Origin::BuiltIn);
    let situation = Situation {
        initialization: raw.initialization,
        known: flagged(raw.is_known, Some(Protocol(raw.known)), None),
        next: Protocol(raw.next),
        client: flagged(raw.has_client, Some(origin), None),
        libraries_open: flagged(raw.opens_at_once, Opening::AtOnce, Opening::WhenReady),
    };
    situation.change()
}

unsafe extern "C-unwind" {
    fn crustacean_shared_state_drop(desk: *mut RawDesk);
    fn crustacean_shared_state_naming(desk: *mut RawDesk) -> Naming;
    fn crustacean_shared_state_read_name(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_shared_state_recover(desk: *mut RawDesk, fault: Outcome) -> *mut RawOperation;
    fn crustacean_shared_state_held(desk: *mut RawDesk) -> Held;
    fn crustacean_shared_state_create(desk: *mut RawDesk);
    fn crustacean_shared_state_refuse(desk: *mut RawDesk);
    fn crustacean_shared_state_join(desk: *mut RawDesk) -> *mut RawOperation;
}

#[derive(Clone)]
struct FlowSharedState(Seat);

impl Hosted for FlowSharedState {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl SharedState for FlowSharedState {
    fn naming(&self) -> Naming {
        unsafe { crustacean_shared_state_naming(self.0.raw()) }
    }

    fn read_name(&self) -> Operation<()> {
        finished(unsafe { crustacean_shared_state_read_name(self.0.raw()) })
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_shared_state_recover(self.0.raw(), fault.into()) })
    }

    fn held(&self) -> Held {
        unsafe { crustacean_shared_state_held(self.0.raw()) }
    }

    fn create(&self) {
        unsafe { crustacean_shared_state_create(self.0.raw()) };
    }

    fn refuse(&self) {
        unsafe { crustacean_shared_state_refuse(self.0.raw()) };
    }

    fn join(&self) -> Operation<()> {
        finished(unsafe { crustacean_shared_state_join(self.0.raw()) })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_shared_state_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(share(FlowSharedState(Seat::taken(
        desk,
        crustacean_shared_state_drop,
    ))))
}
