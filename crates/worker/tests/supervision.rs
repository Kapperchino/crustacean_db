mod bench;

use bench::{Bench, ready};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::{Fault, Origin},
    host::{Operation, Setting},
    promise::Promise,
};
use crustacean_wire::uid::Uid;
use crustacean_worker::{
    role::{Departure, Role},
    supervision::{
        Aftermath, Charge, Disk, End, Grace, Settling, Standing, StorageTimeout, Verdict,
        supervised,
    },
};
use futures::FutureExt;
use std::{cell::RefCell, rc::Rc};

const LONGEST_DELAY: f64 = 0.25;

const fn failed(code: ErrorCode) -> Fault {
    Fault::genuine(code)
}

fn never() -> Operation<()> {
    futures::future::pending().boxed_local()
}

fn charge(work: Operation<()>, store: Operation<()>, closed: Operation<()>) -> Charge {
    Charge {
        id: Uid::default(),
        work,
        store,
        closed,
        longest_delay: LONGEST_DELAY,
    }
}

#[test]
fn each_end_settles_like_upstream() {
    let work = |code| End::Work(Err(failed(code)));
    let store = |code| End::Store(failed(code));
    let error = |code| Err(failed(code));
    use {Grace::*, Settling::*, Standing::*};
    let rows = [
        (End::Work(Ok(())), Silent, OnceClosed, Unneeded, Ok(())),
        (End::Work(Ok(())), Ended, OnceClosed, Unneeded, Ok(())),
        (
            work(ErrorCode::PLEASE_REBOOT),
            Silent,
            Immediately,
            Unneeded,
            error(ErrorCode::PLEASE_REBOOT),
        ),
        (
            work(ErrorCode::BROKEN_PROMISE),
            Silent,
            OnceClosed,
            Granted,
            error(ErrorCode::BROKEN_PROMISE),
        ),
        (
            work(ErrorCode::BROKEN_PROMISE),
            Ended,
            OnceClosed,
            Unneeded,
            error(ErrorCode::BROKEN_PROMISE),
        ),
        (
            work(ErrorCode::WORKER_REMOVED),
            Ended,
            OnceClosed,
            Unneeded,
            error(ErrorCode::WORKER_REMOVED),
        ),
        (
            store(ErrorCode::FILE_NOT_FOUND),
            Ended,
            Immediately,
            Unneeded,
            Ok(()),
        ),
        (
            store(ErrorCode::LOCK_FILE_FAILURE),
            Ended,
            Immediately,
            Unneeded,
            error(ErrorCode::PLEASE_REBOOT_KV_STORE),
        ),
        (
            store(ErrorCode::IO_ERROR),
            Ended,
            Immediately,
            Unneeded,
            error(ErrorCode::IO_ERROR),
        ),
    ];
    rows.into_iter()
        .for_each(|(end, standing, settling, grace, outcome)| {
            assert_eq!(end.settling(), settling, "{end:?}");
            assert_eq!(end.grace(standing), grace, "{end:?} {standing:?}");
            assert_eq!(end.outcome(), outcome, "{end:?}");
        });
}

#[test]
fn each_reported_error_is_judged_like_upstream() {
    use {
        Aftermath::*,
        Departure::*,
        Disk::*,
        StorageTimeout::{RebootsWorker, Tolerated},
    };
    let rows = [
        (
            Role::Master,
            ErrorCode::SUCCESS,
            TimedOut,
            Tolerated,
            ErrorCode::SUCCESS,
            Expected,
            KeepRunning,
        ),
        (
            Role::Master,
            ErrorCode::PLEASE_REBOOT,
            TimedOut,
            Tolerated,
            ErrorCode::PLEASE_REBOOT,
            Expected,
            StopWorker,
        ),
        (
            Role::Master,
            ErrorCode::OPERATION_CANCELLED,
            Responsive,
            Tolerated,
            ErrorCode::OPERATION_CANCELLED,
            Expected,
            KeepRunning,
        ),
        (
            Role::StorageServer,
            ErrorCode::REMOTE_KVS_CANCELLED,
            Responsive,
            Tolerated,
            ErrorCode::REMOTE_KVS_CANCELLED,
            Expected,
            KeepRunning,
        ),
        (
            Role::Master,
            ErrorCode::COORDINATORS_CHANGED,
            Responsive,
            Tolerated,
            ErrorCode::COORDINATORS_CHANGED,
            Expected,
            KeepRunning,
        ),
        (
            Role::Master,
            ErrorCode::SHUTDOWN_IN_PROGRESS,
            Responsive,
            Tolerated,
            ErrorCode::SHUTDOWN_IN_PROGRESS,
            Expected,
            KeepRunning,
        ),
        (
            Role::Master,
            ErrorCode::IO_ERROR,
            Responsive,
            Tolerated,
            ErrorCode::IO_ERROR,
            Unexpected,
            KeepRunning,
        ),
        (
            Role::Master,
            ErrorCode::WORKER_REMOVED,
            TimedOut,
            Tolerated,
            ErrorCode::IO_TIMEOUT,
            Unexpected,
            KeepRunning,
        ),
        (
            Role::SharedTransactionLog,
            ErrorCode::IO_ERROR,
            Responsive,
            Tolerated,
            ErrorCode::IO_ERROR,
            Unexpected,
            StopWorker,
        ),
        (
            Role::SharedTransactionLog,
            ErrorCode::IO_TIMEOUT,
            Responsive,
            Tolerated,
            ErrorCode::IO_TIMEOUT,
            Unexpected,
            StopWorker,
        ),
        (
            Role::SharedTransactionLog,
            ErrorCode::FILE_NOT_FOUND,
            TimedOut,
            Tolerated,
            ErrorCode::IO_TIMEOUT,
            Unexpected,
            StopWorker,
        ),
        (
            Role::SharedTransactionLog,
            ErrorCode::FILE_NOT_FOUND,
            Responsive,
            Tolerated,
            ErrorCode::FILE_NOT_FOUND,
            Unexpected,
            KeepRunning,
        ),
        (
            Role::StorageServer,
            ErrorCode::IO_TIMEOUT,
            Responsive,
            RebootsWorker,
            ErrorCode::IO_TIMEOUT,
            Unexpected,
            StopWorker,
        ),
        (
            Role::StorageServer,
            ErrorCode::IO_TIMEOUT,
            Responsive,
            Tolerated,
            ErrorCode::IO_TIMEOUT,
            Unexpected,
            KeepRunning,
        ),
        (
            Role::StorageServer,
            ErrorCode::IO_ERROR,
            Responsive,
            RebootsWorker,
            ErrorCode::IO_ERROR,
            Unexpected,
            KeepRunning,
        ),
        (
            Role::TestingStorageServer,
            ErrorCode::IO_TIMEOUT,
            Responsive,
            RebootsWorker,
            ErrorCode::IO_TIMEOUT,
            Unexpected,
            KeepRunning,
        ),
    ];
    rows.into_iter().for_each(
        |(role, reported, disk, storage, code, departure, aftermath)| {
            let verdict = Verdict::on(role, failed(reported), || disk, storage);
            let expected = Verdict {
                fault: failed(code),
                departure,
                aftermath,
            };
            assert_eq!(verdict, expected, "{role:?} {reported:?}");
        },
    );
}

#[test]
fn a_timeout_keeps_the_origin_of_the_error() {
    let injected = Fault {
        origin: Origin::Injected,
        ..Fault::IO
    };
    let verdict = Verdict::on(
        Role::Master,
        injected,
        || Disk::TimedOut,
        StorageTimeout::Tolerated,
    );
    assert_eq!(verdict.fault.origin, Origin::Injected);
}

#[test]
fn an_expected_end_never_asks_about_the_disk() {
    let verdict = Verdict::on(
        Role::Master,
        failed(ErrorCode::SHUTDOWN_IN_PROGRESS),
        || unreachable!("the disk was asked"),
        StorageTimeout::Tolerated,
    );
    assert_eq!(verdict.departure, Departure::Expected);
}

#[test]
fn finished_work_waits_until_the_store_has_closed() {
    let closing = Promise::<()>::default();
    let closed = closing.promised().boxed_local();
    let bench = Bench::new(Setting::Simulated);
    let mut supervision = supervised(bench, charge(ready(Ok(())), never(), closed)).boxed_local();
    assert!(supervision.as_mut().now_or_never().is_none());
    closing.settle(Ok(()));
    assert_eq!(supervision.now_or_never(), Some(Ok(())));
}

#[test]
fn a_requested_reboot_does_not_wait_for_the_store() {
    let bench = Bench::new(Setting::Simulated);
    let reboot = Err(failed(ErrorCode::PLEASE_REBOOT));
    let outcome = supervised(bench, charge(ready(reboot), never(), never())).now_or_never();
    assert_eq!(outcome, Some(reboot));
}

#[test]
fn an_error_of_the_store_after_the_work_ended_is_forgotten() {
    let bench = Bench::new(Setting::Simulated);
    let broken = Err(failed(ErrorCode::BROKEN_PROMISE));
    let charge = charge(ready(broken), ready(Err(Fault::IO)), ready(Ok(())));
    assert_eq!(
        supervised(bench.clone(), charge).now_or_never(),
        Some(broken)
    );
    assert!(bench.pauses.borrow().is_empty());
}

#[test]
fn a_broken_promise_gives_a_silent_store_time_to_speak() {
    let bench = Bench::new(Setting::Simulated);
    let broken = Err(failed(ErrorCode::BROKEN_PROMISE));
    let charge = charge(ready(broken), never(), ready(Ok(())));
    assert_eq!(
        supervised(bench.clone(), charge).now_or_never(),
        Some(broken)
    );
    assert_eq!(*bench.pauses.borrow(), [0.00001 + LONGEST_DELAY]);
}

#[test]
fn a_broken_store_ends_running_work_and_is_reported() {
    let bench = Bench::new(Setting::Simulated);
    let charge = charge(never(), ready(Err(Fault::IO)), never());
    assert_eq!(
        supervised(bench.clone(), charge).now_or_never(),
        Some(Err(Fault::IO))
    );
    assert_eq!(bench.kinds(), ["WorkerTerminatingByIOError"]);
    assert_eq!(bench.reports.borrow()[0].fault, Some(Fault::IO));
}

struct Witness {
    name: &'static str,
    log: Rc<RefCell<Vec<&'static str>>>,
}

impl Drop for Witness {
    fn drop(&mut self) {
        self.log.borrow_mut().push(self.name);
    }
}

#[test]
fn a_cancelled_charge_releases_its_store_before_its_work() {
    let log = Rc::default();
    let pending = |name| {
        let witness = Witness {
            name,
            log: Rc::clone(&log),
        };
        async move {
            let _witness = witness;
            futures::future::pending().await
        }
        .boxed_local()
    };
    let charge = charge(pending("work"), pending("store"), pending("closed"));
    let mut supervising = supervised(Bench::new(Setting::Simulated), charge).boxed_local();
    assert!((&mut supervising).now_or_never().is_none());
    drop(supervising);
    assert_eq!(*log.borrow(), ["store", "closed", "work"]);
}
