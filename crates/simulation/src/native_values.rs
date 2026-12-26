use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_native_client::{
    reaching::{Reaching, reach},
    value::{Rest, ValueRead as Read, read_value},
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
};

fn rest(seconds: f64, priority: i32) -> Rest {
    Rest {
        seconds,
        priority: Priority(priority),
    }
}

unsafe extern "C-unwind" {
    fn crustacean_value_read_drop(desk: *mut RawDesk);
    fn crustacean_value_read_start(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_value_read_open(desk: *mut RawDesk) -> Outcome;
    fn crustacean_value_read_locate(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_value_read_prepare(desk: *mut RawDesk);
    fn crustacean_value_read_stumble(desk: *mut RawDesk) -> Outcome;
    fn crustacean_value_read_replaced(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_value_read_ask(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_value_read_count_answer(desk: *mut RawDesk);
    fn crustacean_value_read_accept(desk: *mut RawDesk);
    fn crustacean_value_read_mourn(desk: *mut RawDesk);
    fn crustacean_value_read_log_failure(desk: *mut RawDesk, fault: Outcome);
    fn crustacean_value_read_forget(desk: *mut RawDesk);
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

impl Read for FlowRead {
    fn start(&self) -> Operation<()> {
        finished(unsafe { crustacean_value_read_start(self.0.raw()) })
    }

    fn open(&self) -> Result<(), Fault> {
        unsafe { crustacean_value_read_open(self.0.raw()) }.finished()
    }

    fn locate(&self) -> Operation<()> {
        finished(unsafe { crustacean_value_read_locate(self.0.raw()) })
    }

    fn prepare(&self) {
        unsafe { crustacean_value_read_prepare(self.0.raw()) };
    }

    fn stumble(&self) -> Option<Fault> {
        unsafe { crustacean_value_read_stumble(self.0.raw()) }
            .finished()
            .err()
    }

    fn replaced(&self) -> Operation<()> {
        finished(unsafe { crustacean_value_read_replaced(self.0.raw()) })
    }

    fn ask(&self) -> Operation<()> {
        finished(unsafe { crustacean_value_read_ask(self.0.raw()) })
    }

    fn count_answer(&self) {
        unsafe { crustacean_value_read_count_answer(self.0.raw()) };
    }

    fn accept(&self) {
        unsafe { crustacean_value_read_accept(self.0.raw()) };
    }

    fn mourn(&self) {
        unsafe { crustacean_value_read_mourn(self.0.raw()) };
    }

    fn log_failure(&self, fault: Fault) {
        unsafe { crustacean_value_read_log_failure(self.0.raw(), fault.into()) };
    }

    fn forget(&self) {
        unsafe { crustacean_value_read_forget(self.0.raw()) };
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
pub unsafe extern "C-unwind" fn crustacean_value_read_run(
    desk: *mut RawDesk,
    seconds: f64,
    priority: i32,
    completion: RawCompletion,
) -> u64 {
    completion.run(read_value(
        FlowRead(Seat::taken(desk, crustacean_value_read_drop)),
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
