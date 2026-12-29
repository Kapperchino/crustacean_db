use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_worker::remote_store::{
    Call, ClosureDesk, CommitRelay, LaunchDesk, Patience, ProcessDesk, Reach, Relay, StoreDesk,
    Watchman, await_closure, conclude_commit, forward, launch_store, run_process, serve_store,
    watch_store,
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::flagged,
};

#[repr(C)]
pub struct RawStore {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawRelay {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawCommit {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawProcess {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawLaunch {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawWatch {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawClosure {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_remote_store_drop(desk: *mut RawStore);
    fn crustacean_remote_store_open(desk: *mut RawStore) -> *mut RawOperation;
    fn crustacean_remote_store_introduce(desk: *mut RawStore);
    fn crustacean_remote_store_listen(desk: *mut RawStore, call: Call) -> *mut RawOperation;
    fn crustacean_remote_store_answer(desk: *mut RawStore, call: Call) -> Outcome;
    fn crustacean_remote_store_announce_closure(desk: *mut RawStore);
    fn crustacean_remote_store_report_cancellation(desk: *mut RawStore);
    fn crustacean_remote_store_report_failure(desk: *mut RawStore, fault: Outcome);
    fn crustacean_remote_relay_drop(desk: *mut RawRelay);
    fn crustacean_remote_relay_result(desk: *mut RawRelay) -> *mut RawOperation;
    fn crustacean_remote_relay_deliver(desk: *mut RawRelay);
    fn crustacean_remote_relay_refuse(desk: *mut RawRelay, fault: Outcome);
    fn crustacean_remote_commit_drop(desk: *mut RawCommit);
    fn crustacean_remote_commit_closure(desk: *mut RawCommit) -> *mut RawOperation;
    fn crustacean_remote_commit_write(desk: *mut RawCommit) -> *mut RawOperation;
    fn crustacean_remote_commit_deliver(desk: *mut RawCommit);
    fn crustacean_remote_commit_withdraw(desk: *mut RawCommit);
    fn crustacean_remote_commit_refuse(desk: *mut RawCommit, fault: Outcome);
    fn crustacean_remote_process_drop(desk: *mut RawProcess);
    fn crustacean_remote_process_start(desk: *mut RawProcess);
    fn crustacean_remote_process_registration(desk: *mut RawProcess) -> *mut RawOperation;
    fn crustacean_remote_process_exit(desk: *mut RawProcess) -> *mut RawOperation;
    fn crustacean_remote_process_adopt(desk: *mut RawProcess);
    fn crustacean_remote_launch_drop(desk: *mut RawLaunch);
    fn crustacean_remote_launch_begin(desk: *mut RawLaunch);
    fn crustacean_remote_launch_readiness(desk: *mut RawLaunch) -> *mut RawOperation;
    fn crustacean_remote_launch_open(desk: *mut RawLaunch) -> *mut RawOperation;
    fn crustacean_remote_launch_adopt(desk: *mut RawLaunch);
    fn crustacean_remote_watch_drop(desk: *mut RawWatch);
    fn crustacean_remote_watch_launched(desk: *mut RawWatch) -> *mut RawOperation;
    fn crustacean_remote_watch_ask(desk: *mut RawWatch);
    fn crustacean_remote_watch_error(desk: *mut RawWatch) -> *mut RawOperation;
    fn crustacean_remote_watch_answer(desk: *mut RawWatch) -> Outcome;
    fn crustacean_remote_watch_exit(desk: *mut RawWatch) -> *mut RawOperation;
    fn crustacean_remote_watch_is_failed(desk: *mut RawWatch) -> i32;
    fn crustacean_remote_watch_report_slow(desk: *mut RawWatch);
    fn crustacean_remote_watch_report_exit(desk: *mut RawWatch, code: i32);
    fn crustacean_remote_watch_report_stuck(desk: *mut RawWatch);
    fn crustacean_remote_closure_drop(desk: *mut RawClosure);
    fn crustacean_remote_closure_launched(desk: *mut RawClosure) -> *mut RawOperation;
    fn crustacean_remote_closure_closed(desk: *mut RawClosure) -> *mut RawOperation;
    fn crustacean_remote_closure_report_closed(desk: *mut RawClosure);
    fn crustacean_remote_closure_report_failure(desk: *mut RawClosure, fault: Outcome);
}

struct FlowStore(NonNull<RawStore>);

impl Drop for FlowStore {
    fn drop(&mut self) {
        unsafe { crustacean_remote_store_drop(self.0.as_ptr()) };
    }
}

struct FlowRelay(NonNull<RawRelay>);

impl Drop for FlowRelay {
    fn drop(&mut self) {
        unsafe { crustacean_remote_relay_drop(self.0.as_ptr()) };
    }
}

struct FlowCommit(NonNull<RawCommit>);

impl Drop for FlowCommit {
    fn drop(&mut self) {
        unsafe { crustacean_remote_commit_drop(self.0.as_ptr()) };
    }
}

struct FlowProcess(NonNull<RawProcess>);

impl Drop for FlowProcess {
    fn drop(&mut self) {
        unsafe { crustacean_remote_process_drop(self.0.as_ptr()) };
    }
}

struct FlowLaunch(NonNull<RawLaunch>);

impl Drop for FlowLaunch {
    fn drop(&mut self) {
        unsafe { crustacean_remote_launch_drop(self.0.as_ptr()) };
    }
}

struct FlowWatch {
    host: FlowHost,
    patience: Patience,
    raw: NonNull<RawWatch>,
}

impl Drop for FlowWatch {
    fn drop(&mut self) {
        unsafe { crustacean_remote_watch_drop(self.raw.as_ptr()) };
    }
}

struct FlowClosure(NonNull<RawClosure>);

impl Drop for FlowClosure {
    fn drop(&mut self) {
        unsafe { crustacean_remote_closure_drop(self.0.as_ptr()) };
    }
}

impl StoreDesk for FlowStore {
    fn open(&self) -> Operation<()> {
        finished(unsafe { crustacean_remote_store_open(self.0.as_ptr()) })
    }

    fn introduce(&self) {
        unsafe { crustacean_remote_store_introduce(self.0.as_ptr()) };
    }

    fn listen(&self, call: Call) -> Operation<()> {
        finished(unsafe { crustacean_remote_store_listen(self.0.as_ptr(), call) })
    }

    fn answer(&self, call: Call) -> Result<(), Fault> {
        unsafe { crustacean_remote_store_answer(self.0.as_ptr(), call) }.finished()
    }

    fn announce_closure(&self) {
        unsafe { crustacean_remote_store_announce_closure(self.0.as_ptr()) };
    }

    fn report_cancellation(&self) {
        unsafe { crustacean_remote_store_report_cancellation(self.0.as_ptr()) };
    }

    fn report_failure(&self, fault: Fault) {
        unsafe { crustacean_remote_store_report_failure(self.0.as_ptr(), Outcome::from(fault)) };
    }
}

impl Relay for FlowRelay {
    fn result(&self) -> Operation<()> {
        finished(unsafe { crustacean_remote_relay_result(self.0.as_ptr()) })
    }

    fn deliver(&self) {
        unsafe { crustacean_remote_relay_deliver(self.0.as_ptr()) };
    }

    fn refuse(&self, fault: Fault) {
        unsafe { crustacean_remote_relay_refuse(self.0.as_ptr(), Outcome::from(fault)) };
    }
}

impl CommitRelay for FlowCommit {
    fn closure(&self) -> Operation<()> {
        finished(unsafe { crustacean_remote_commit_closure(self.0.as_ptr()) })
    }

    fn commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_remote_commit_write(self.0.as_ptr()) })
    }

    fn deliver(&self) {
        unsafe { crustacean_remote_commit_deliver(self.0.as_ptr()) };
    }

    fn withdraw(&self) {
        unsafe { crustacean_remote_commit_withdraw(self.0.as_ptr()) };
    }

    fn refuse(&self, fault: Fault) {
        unsafe { crustacean_remote_commit_refuse(self.0.as_ptr(), Outcome::from(fault)) };
    }
}

impl ProcessDesk for FlowProcess {
    fn start(&self) {
        unsafe { crustacean_remote_process_start(self.0.as_ptr()) };
    }

    fn registration(&self) -> Operation<()> {
        finished(unsafe { crustacean_remote_process_registration(self.0.as_ptr()) })
    }

    fn exit(&self) -> Operation<i32> {
        started(unsafe { crustacean_remote_process_exit(self.0.as_ptr()) })
            .map_ok(|code| code as i32)
            .boxed_local()
    }

    fn adopt(&self) {
        unsafe { crustacean_remote_process_adopt(self.0.as_ptr()) };
    }
}

impl LaunchDesk for FlowLaunch {
    fn begin(&self) {
        unsafe { crustacean_remote_launch_begin(self.0.as_ptr()) };
    }

    fn readiness(&self) -> Operation<()> {
        finished(unsafe { crustacean_remote_launch_readiness(self.0.as_ptr()) })
    }

    fn open(&self) -> Operation<()> {
        finished(unsafe { crustacean_remote_launch_open(self.0.as_ptr()) })
    }

    fn adopt(&self) {
        unsafe { crustacean_remote_launch_adopt(self.0.as_ptr()) };
    }
}

impl Watchman for FlowWatch {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn patience(&self) -> Patience {
        self.patience
    }

    fn launched(&self) -> Operation<()> {
        finished(unsafe { crustacean_remote_watch_launched(self.raw.as_ptr()) })
    }

    fn ask_for_errors(&self) {
        unsafe { crustacean_remote_watch_ask(self.raw.as_ptr()) };
    }

    fn answered(&self) -> Operation<()> {
        finished(unsafe { crustacean_remote_watch_error(self.raw.as_ptr()) })
    }

    fn judge_answer(&self) -> Result<(), Fault> {
        unsafe { crustacean_remote_watch_answer(self.raw.as_ptr()) }.finished()
    }

    fn exit(&self) -> Operation<i32> {
        started(unsafe { crustacean_remote_watch_exit(self.raw.as_ptr()) })
            .map_ok(|code| code as i32)
            .boxed_local()
    }

    fn reach(&self) -> Reach {
        let is_failed = unsafe { crustacean_remote_watch_is_failed(self.raw.as_ptr()) };
        flagged(is_failed, Reach::Failed, Reach::Reachable)
    }

    fn report_slow_launch(&self) {
        unsafe { crustacean_remote_watch_report_slow(self.raw.as_ptr()) };
    }

    fn report_exit(&self, code: i32) {
        unsafe { crustacean_remote_watch_report_exit(self.raw.as_ptr(), code) };
    }

    fn report_stuck(&self) {
        unsafe { crustacean_remote_watch_report_stuck(self.raw.as_ptr()) };
    }
}

impl ClosureDesk for FlowClosure {
    fn launched(&self) -> Operation<()> {
        finished(unsafe { crustacean_remote_closure_launched(self.0.as_ptr()) })
    }

    fn closed(&self) -> Operation<()> {
        finished(unsafe { crustacean_remote_closure_closed(self.0.as_ptr()) })
    }

    fn report_closed(&self) {
        unsafe { crustacean_remote_closure_report_closed(self.0.as_ptr()) };
    }

    fn report_failure(&self, fault: Fault) {
        unsafe { crustacean_remote_closure_report_failure(self.0.as_ptr(), Outcome::from(fault)) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_remote_store_hold(
    desk: NonNull<RawStore>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(serve_store(FlowStore(desk)))
}

#[exported]
pub extern "C-unwind" fn crustacean_remote_relay_hold(
    desk: NonNull<RawRelay>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(forward(FlowRelay(desk)))
}

#[exported]
pub extern "C-unwind" fn crustacean_remote_launch_hold(
    desk: NonNull<RawLaunch>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(launch_store(FlowLaunch(desk)))
}

#[exported]
pub extern "C-unwind" fn crustacean_remote_closure_hold(
    desk: NonNull<RawClosure>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(await_closure(FlowClosure(desk)))
}

#[exported]
pub extern "C-unwind" fn crustacean_remote_process_hold(
    desk: NonNull<RawProcess>,
    completion: RawCompletion,
) -> u64 {
    completion.run(run_process(FlowProcess(desk)).map_ok(|code| code as u64))
}

#[exported]
pub extern "C-unwind" fn crustacean_remote_commit_conclude(commit: NonNull<RawCommit>) {
    let concluded = conclude_commit(FlowCommit(commit)).map(|_| ());
    FlowHost { id: [0, 0] }.spawn(concluded.boxed_local());
}

#[exported]
pub extern "C-unwind" fn crustacean_remote_watch_hold(
    desk: NonNull<RawWatch>,
    patience: Patience,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(watch_store(FlowWatch {
        host: FlowHost { id: [0, 0] },
        patience,
        raw: desk,
    }))
}
