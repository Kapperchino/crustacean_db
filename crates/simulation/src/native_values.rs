use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_exported::exported;
use crustacean_native_client::{
    chart::Direction,
    fallback::{Bound, Extent, Fallback, Finding, Reach, read_resolved},
    reaching::{Reaching, reach},
    reading::{Reading, Recourse, Rest, Step, read},
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
    priority::Priority,
};

use crate::{
    desk::{RawDesk, Seat},
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::flagged,
};

fn rest(seconds: f64, priority: i32) -> Rest {
    Rest {
        seconds,
        priority: Priority(priority),
    }
}

unsafe extern "C-unwind" {
    fn crustacean_read_drop(desk: *mut RawDesk);
    fn crustacean_read_start(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_read_open(desk: *mut RawDesk, step: &mut Step) -> Outcome;
    fn crustacean_read_locate(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_read_prepare(desk: *mut RawDesk) -> Outcome;
    fn crustacean_read_stumble(desk: *mut RawDesk) -> Outcome;
    fn crustacean_read_replaced(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_read_ask(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_read_count_answer(desk: *mut RawDesk);
    fn crustacean_read_accept(desk: *mut RawDesk, step: &mut Step) -> Outcome;
    fn crustacean_read_fall_back(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_read_mourn(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_read_recourse(desk: *mut RawDesk, fault: Outcome) -> Recourse;
    fn crustacean_read_log_failure(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_read_forget(desk: *mut RawDesk);
    fn crustacean_read_abandon(desk: *mut RawDesk);
    fn crustacean_fallback_drop(desk: *mut RawDesk);
    fn crustacean_fallback_resolve(desk: *mut RawDesk, bound: Bound) -> *mut RawOperation;
    fn crustacean_fallback_extent(desk: *mut RawDesk) -> Extent;
    fn crustacean_fallback_read(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_fallback_finding(desk: *mut RawDesk) -> RawFinding;
    fn crustacean_fallback_finish(desk: *mut RawDesk, from_start: i32, to_end: i32);
    fn crustacean_value_reaching_drop(desk: *mut RawDesk);
    fn crustacean_value_reaching_proxies_changed(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_value_reaching_ask(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_value_reaching_accept(desk: *mut RawDesk) -> i64;
    fn crustacean_value_reaching_complain(desk: *mut RawDesk, fault: Outcome);
}

#[derive(Clone)]
struct FlowRead(Seat);

impl Hosted for FlowRead {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Reading for FlowRead {
    fn start(&self) -> Operation<()> {
        finished(unsafe { crustacean_read_start(self.0.raw()) })
    }

    fn open(&self) -> Result<Step, Fault> {
        let mut step = Step::Locate;
        unsafe { crustacean_read_open(self.0.raw(), &mut step) }.finished()?;
        Ok(step)
    }

    fn locate(&self) -> Operation<()> {
        finished(unsafe { crustacean_read_locate(self.0.raw()) })
    }

    fn prepare(&self) -> Result<(), Fault> {
        unsafe { crustacean_read_prepare(self.0.raw()) }.finished()
    }

    fn stumble(&self) -> Option<Fault> {
        unsafe { crustacean_read_stumble(self.0.raw()) }
            .finished()
            .err()
    }

    fn replaced(&self) -> Operation<()> {
        finished(unsafe { crustacean_read_replaced(self.0.raw()) })
    }

    fn ask(&self) -> Operation<()> {
        finished(unsafe { crustacean_read_ask(self.0.raw()) })
    }

    fn count_answer(&self) {
        unsafe { crustacean_read_count_answer(self.0.raw()) };
    }

    fn accept(&self) -> Result<Step, Fault> {
        let mut step = Step::Done;
        unsafe { crustacean_read_accept(self.0.raw(), &mut step) }.finished()?;
        Ok(step)
    }

    fn fall_back(&self) -> Operation<()> {
        finished(unsafe { crustacean_read_fall_back(self.0.raw()) })
    }

    fn mourn(&self, fault: Fault) {
        unsafe { crustacean_read_mourn(self.0.raw(), fault.into()) };
    }

    fn recourse(&self, fault: Fault) -> Recourse {
        unsafe { crustacean_read_recourse(self.0.raw(), fault.into()) }
    }

    fn log_failure(&self, fault: Fault) {
        unsafe { crustacean_read_log_failure(self.0.raw(), fault.into()) };
    }

    fn forget(&self) {
        unsafe { crustacean_read_forget(self.0.raw()) };
    }

    fn abandon(&self) {
        unsafe { crustacean_read_abandon(self.0.raw()) };
    }
}

#[repr(C)]
pub struct RawFinding {
    is_backward: i32,
    more: i32,
    from_first_key: i32,
    to_last_key: i32,
}

impl From<RawFinding> for Finding {
    fn from(raw: RawFinding) -> Self {
        Self {
            direction: flagged(raw.is_backward, Direction::Backward, Direction::Forward),
            more: flagged(raw.more, true, false),
            from_first_key: flagged(raw.from_first_key, true, false),
            to_last_key: flagged(raw.to_last_key, true, false),
        }
    }
}

#[derive(Clone)]
struct FlowFallback(Seat);

impl Hosted for FlowFallback {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Fallback for FlowFallback {
    fn resolve(&self, bound: Bound) -> Operation<()> {
        finished(unsafe { crustacean_fallback_resolve(self.0.raw(), bound) })
    }

    fn extent(&self) -> Extent {
        unsafe { crustacean_fallback_extent(self.0.raw()) }
    }

    fn read(&self) -> Operation<()> {
        finished(unsafe { crustacean_fallback_read(self.0.raw()) })
    }

    fn finding(&self) -> Finding {
        unsafe { crustacean_fallback_finding(self.0.raw()) }.into()
    }

    fn finish(&self, reach: Reach) {
        let (from_start, to_end) = (i32::from(reach.from_start), i32::from(reach.to_end));
        unsafe { crustacean_fallback_finish(self.0.raw(), from_start, to_end) };
    }
}

#[derive(Clone)]
struct FlowReaching(Seat);

impl Hosted for FlowReaching {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Reaching for FlowReaching {
    fn proxies_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_value_reaching_proxies_changed(self.0.raw()) })
    }

    fn ask(&self) -> Operation<()> {
        finished(unsafe { crustacean_value_reaching_ask(self.0.raw()) })
    }

    fn accept(&self) -> Version {
        Version(unsafe { crustacean_value_reaching_accept(self.0.raw()) })
    }

    fn complain(&self, fault: Fault) {
        unsafe { crustacean_value_reaching_complain(self.0.raw(), fault.into()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_read_run(
    desk: *mut RawDesk,
    seconds: f64,
    priority: i32,
    completion: RawCompletion,
) -> u64 {
    completion.run(read(
        FlowRead(Seat::taken(desk, crustacean_read_drop)),
        rest(seconds, priority),
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_value_reaching_run(
    desk: *mut RawDesk,
    wanted: i64,
    seconds: f64,
    priority: i32,
    jittered: f64,
    completion: RawCompletion,
) -> u64 {
    completion.run(reach(
        FlowReaching(Seat::taken(desk, crustacean_value_reaching_drop)),
        Version(wanted),
        rest(seconds, priority),
        jittered,
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_fallback_run(
    desk: *mut RawDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(read_resolved(FlowFallback(Seat::taken(
        desk,
        crustacean_fallback_drop,
    ))))
}

#[exported]
pub extern "C-unwind" fn crustacean_usual_recourse(code: i32) -> Recourse {
    Recourse::from(ErrorCode(code))
}
