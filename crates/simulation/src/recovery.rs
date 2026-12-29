use std::ffi::c_void;

use crustacean_cluster_controller::{
    incumbents::Stage,
    office::Reply,
    recovery::{Heritage, Predecessor, Realm, Recovery, Rehearsal},
};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::{RawAnswer, completed, flagged},
};

type Act = extern "C-unwind" fn(*mut c_void);
type Ask = extern "C-unwind" fn(*mut c_void) -> i32;
type Begin = extern "C-unwind" fn(*mut c_void) -> *mut RawOperation;

#[repr(C)]
pub struct RawRealm {
    context: *mut c_void,
    enter: extern "C-unwind" fn(*mut c_void, i32) -> i32,
    read_state: Begin,
    inherit: Ask,
    settle_backlog: Begin,
    lock_state: Begin,
    predecessor_known: Ask,
    predecessor_change: Begin,
    follow_predecessor: Ask,
    start_minimum_duration: Ask,
    announce: Ask,
    rebuild: Begin,
    announcement: Begin,
    epoch_end: Begin,
    settle: extern "C-unwind" fn(*mut c_void) -> RawAnswer,
    commit: Ask,
    rehearse: Begin,
    rehearsed: Ask,
    acknowledge: Ask,
    confirmation: Begin,
    track_logs: Ask,
    durable: Begin,
    serve: extern "C-unwind" fn(*mut c_void, f64) -> i32,
    release: Act,
}

struct FlowRealm {
    host: FlowHost,
    raw: RawRealm,
}

impl FlowRealm {
    fn begin(&self, begin: Begin) -> Operation<()> {
        finished(begin(self.raw.context))
    }
}

impl Realm for FlowRealm {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn enter(&self, stage: Stage) -> Result<(), Fault> {
        completed((self.raw.enter)(self.raw.context, stage as i32))
    }

    fn read_state(&self) -> Operation<()> {
        self.begin(self.raw.read_state)
    }

    fn inherit(&self) -> Result<(), Fault> {
        completed((self.raw.inherit)(self.raw.context))
    }

    fn settle_backlog(&self) -> Operation<()> {
        self.begin(self.raw.settle_backlog)
    }

    fn lock_state(&self) -> Operation<()> {
        self.begin(self.raw.lock_state)
    }

    fn predecessor(&self) -> Predecessor {
        let known = (self.raw.predecessor_known)(self.raw.context);
        flagged(known, Predecessor::Known, Predecessor::Unknown)
    }

    fn predecessor_change(&self) -> Operation<()> {
        self.begin(self.raw.predecessor_change)
    }

    fn follow_predecessor(&self) -> Result<(), Fault> {
        completed((self.raw.follow_predecessor)(self.raw.context))
    }

    fn start_minimum_duration(&self) -> Result<(), Fault> {
        completed((self.raw.start_minimum_duration)(self.raw.context))
    }

    fn announce(&self) -> Result<(), Fault> {
        completed((self.raw.announce)(self.raw.context))
    }

    fn rebuild(&self) -> Operation<()> {
        self.begin(self.raw.rebuild)
    }

    fn announcement(&self) -> Operation<()> {
        self.begin(self.raw.announcement)
    }

    fn epoch_end(&self) -> Operation<()> {
        self.begin(self.raw.epoch_end)
    }

    fn settle(&self) -> Result<Heritage, Fault> {
        let created = (self.raw.settle)(self.raw.context);
        created.decide(Heritage::Created, Heritage::Inherited)
    }

    fn commit(&self) -> Result<(), Fault> {
        completed((self.raw.commit)(self.raw.context))
    }

    fn rehearse(&self) -> Operation<()> {
        self.begin(self.raw.rehearse)
    }

    fn rehearsal(&self) -> Rehearsal {
        let rehearsed = (self.raw.rehearsed)(self.raw.context);
        flagged(rehearsed, Rehearsal::Over, Rehearsal::Underway)
    }

    fn acknowledge(&self) -> Rehearsal {
        let over = (self.raw.acknowledge)(self.raw.context);
        flagged(over, Rehearsal::Over, Rehearsal::Underway)
    }

    fn confirmation(&self) -> Operation<Reply> {
        started((self.raw.confirmation)(self.raw.context))
            .map_ok(|accepted| match accepted {
                0 => Reply::Declined,
                _ => Reply::Accepted,
            })
            .boxed_local()
    }

    fn track_logs(&self) -> Result<(), Fault> {
        completed((self.raw.track_logs)(self.raw.context))
    }

    fn durable(&self) -> Operation<()> {
        self.begin(self.raw.durable)
    }

    fn serve(&self, duration: f64) -> Result<(), Fault> {
        completed((self.raw.serve)(self.raw.context, duration))
    }
}

impl Drop for FlowRealm {
    fn drop(&mut self) {
        (self.raw.release)(self.raw.context);
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_recover(raw: RawRealm, completion: RawCompletion) -> u64 {
    let realm = FlowRealm {
        host: FlowHost { id: [0, 0] },
        raw,
    };
    completion.run(Recovery { realm }.run())
}
