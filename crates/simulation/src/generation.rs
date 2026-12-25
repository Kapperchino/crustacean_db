use std::ffi::c_void;

use crustacean_cluster_controller::{
    generation::{Agreement, Archive, Chronicle, Completion, Sentry, stand_guard},
    log_recovery::Finality,
};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::{completed, flagged},
};

type Act = extern "C-unwind" fn(*mut c_void);
type Ask = extern "C-unwind" fn(*mut c_void) -> i32;
type Begin = extern "C-unwind" fn(*mut c_void) -> *mut RawOperation;

#[repr(C)]
pub struct RawArchive {
    context: *mut c_void,
    id: [u64; 2],
    load: Begin,
    enlist: Ask,
    restore: Ask,
    closed: Ask,
    close: Act,
    store: Begin,
    adopt: Act,
    reopen: Act,
    reread: Begin,
    reenlist: Act,
    complete: Act,
    release: Act,
}

struct FlowArchive {
    host: FlowHost,
    raw: RawArchive,
}

impl From<RawArchive> for FlowArchive {
    fn from(raw: RawArchive) -> Self {
        Self {
            host: FlowHost { id: raw.id },
            raw,
        }
    }
}

impl Archive for FlowArchive {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn load(&self) -> Operation<()> {
        finished((self.raw.load)(self.raw.context))
    }

    fn enlist(&self) -> Result<(), Fault> {
        completed((self.raw.enlist)(self.raw.context))
    }

    fn restore(&self) -> Result<(), Fault> {
        completed((self.raw.restore)(self.raw.context))
    }

    fn latest(&self) -> Finality {
        let closed = (self.raw.closed)(self.raw.context);
        flagged(closed, Finality::Final, Finality::Interim)
    }

    fn close(&self) {
        (self.raw.close)(self.raw.context);
    }

    fn store(&self) -> Operation<()> {
        finished((self.raw.store)(self.raw.context))
    }

    fn adopt(&self) {
        (self.raw.adopt)(self.raw.context);
    }

    fn reopen(&self) {
        (self.raw.reopen)(self.raw.context);
    }

    fn reread(&self) -> Operation<Agreement> {
        started((self.raw.reread)(self.raw.context))
            .map_ok(|changed| match changed {
                0 => Agreement::Unchanged,
                _ => Agreement::Changed,
            })
            .boxed_local()
    }

    fn reenlist(&self) {
        (self.raw.reenlist)(self.raw.context);
    }

    fn complete(&self) {
        (self.raw.complete)(self.raw.context);
    }
}

impl Drop for FlowArchive {
    fn drop(&mut self) {
        (self.raw.release)(self.raw.context);
    }
}

#[repr(C)]
pub struct RawSentry {
    context: *mut c_void,
    id: [u64; 2],
    conflict: Begin,
    switched: Begin,
    completed: Ask,
    release: Act,
}

struct FlowSentry {
    host: FlowHost,
    raw: RawSentry,
}

impl Sentry for FlowSentry {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn conflict(&self) -> Operation<()> {
        finished((self.raw.conflict)(self.raw.context))
    }

    fn switched(&self) -> Operation<()> {
        finished((self.raw.switched)(self.raw.context))
    }

    fn completion(&self) -> Completion {
        let completed = (self.raw.completed)(self.raw.context);
        flagged(completed, Completion::Reached, Completion::Pending)
    }
}

impl Drop for FlowSentry {
    fn drop(&mut self) {
        (self.raw.release)(self.raw.context);
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_read_generation(
    raw: RawArchive,
    completion: RawCompletion,
) -> u64 {
    let archive = FlowArchive::from(raw);
    completion.run(Chronicle { archive }.read())
}

#[exported]
pub extern "C-unwind" fn crustacean_write_generation(
    raw: RawArchive,
    last: i32,
    completion: RawCompletion,
) -> u64 {
    let archive = FlowArchive::from(raw);
    let finality = flagged(last, Finality::Final, Finality::Interim);
    completion.run(Chronicle { archive }.write(finality))
}

#[exported]
pub extern "C-unwind" fn crustacean_guard_generation(
    raw: RawSentry,
    completion: RawCompletion,
) -> u64 {
    completion.run(stand_guard(FlowSentry {
        host: FlowHost { id: raw.id },
        raw,
    }))
}
