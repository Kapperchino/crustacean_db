use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_exported::exported;
use crustacean_log_system::{
    history::Uid,
    pops::{Goal, Kind, Log, Pops},
};
use crustacean_runtime::host::Operation;

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    log_system::{history::RawHistory, placement::RawTag},
    memory::Items,
    queue::shared,
};

unsafe extern "C-unwind" {
    fn crustacean_tlog_retain(log: *mut c_void);
    fn crustacean_tlog_release(log: *mut c_void);
    fn crustacean_tlog_id(log: *mut c_void) -> Uid;
    fn crustacean_tlog_pop(
        log: *mut c_void,
        tag: RawTag,
        up_to: i64,
        known_committed: i64,
    ) -> *mut RawOperation;
}

struct FlowLog(NonNull<c_void>);

impl FlowLog {
    unsafe fn retained(log: NonNull<c_void>) -> Self {
        unsafe { crustacean_tlog_retain(log.as_ptr()) };
        Self(log)
    }
}

impl Drop for FlowLog {
    fn drop(&mut self) {
        unsafe { crustacean_tlog_release(self.0.as_ptr()) };
    }
}

impl Log for FlowLog {
    fn id(&self) -> Uid {
        unsafe { crustacean_tlog_id(self.0.as_ptr()) }
    }

    fn pop(&self, tag: Tag, goal: Goal) -> Option<Operation<()>> {
        let operation = unsafe {
            crustacean_tlog_pop(
                self.0.as_ptr(),
                tag.into(),
                goal.up_to.0,
                goal.known_committed.0,
            )
        };
        (!operation.is_null()).then(|| finished(operation))
    }
}

#[repr(C)]
pub struct RawDrain {
    generation: i32,
    set: i32,
    worker: i32,
    router: i32,
}

#[exported]
pub extern "C-unwind" fn crustacean_pops_create() -> *const Pops {
    Rc::into_raw(Rc::default())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pops_destroy(pops: *const Pops) {
    drop(unsafe { Rc::from_raw(pops) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pops_request(
    pops: &Pops,
    history: &RawHistory,
    tag: RawTag,
    up_to: i64,
    known_committed: i64,
    region: i8,
    context: *mut c_void,
    start: extern "C-unwind" fn(*mut c_void, RawDrain),
) {
    let goal = Goal {
        up_to: Version(up_to),
        known_committed: Version(known_committed),
    };
    let history = unsafe { history.view() };
    pops.request(&history, tag.into(), goal, Locality(region))
        .into_iter()
        .for_each(|drain| {
            let raw = RawDrain {
                generation: drain.generation as i32,
                set: drain.set as i32,
                worker: drain.worker as i32,
                router: i32::from(drain.kind == Kind::Router),
            };
            start(context, raw);
        });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pops_drain(
    pops: *const Pops,
    id: Uid,
    log: NonNull<c_void>,
    tag: RawTag,
    router: i32,
    delay: f64,
    completion: RawCompletion,
) -> u64 {
    let (pops, log) = unsafe { (shared(pops), FlowLog::retained(log)) };
    let kind = match router {
        0 => Kind::Server,
        _ => Kind::Router,
    };
    completion.run(pops.drain(FlowHost { id: id.0 }, log, tag.into(), kind, delay))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pops_share(
    pops: &Pops,
    tag: RawTag,
    up_to: i64,
    sharing: Items<i8>,
) -> i64 {
    let sharing = unsafe { sharing.as_slice() }.iter().copied().map(Locality);
    pops.share(tag.into(), Version(up_to), sharing).0
}
