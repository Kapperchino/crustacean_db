use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    assertion::{asserting, guarded},
    fault::Fault,
    promise::Promise,
    tasks::TaskId,
};
use futures::{FutureExt, executor::block_on, future::ready};

struct Lowered(Rc<Cell<u32>>);

impl Drop for Lowered {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

struct Noted(&'static str, Rc<RefCell<Vec<&'static str>>>);

impl Drop for Noted {
    fn drop(&mut self) {
        self.1.borrow_mut().push(self.0);
    }
}

#[test]
fn a_failed_assertion_becomes_an_internal_error() {
    let outcome: Result<u8, Fault> = block_on(asserting(async {
        panic!("expected two logs, found {}", 3)
    }));
    assert_eq!(outcome, Err(Fault::INTERNAL));
}

#[test]
fn a_failed_assertion_after_waiting_releases_what_the_work_held() {
    let dropped = Rc::new(Cell::new(0));
    let held = Lowered(dropped.clone());
    let outcome: Result<(), Fault> = block_on(asserting(async move {
        let _held = held;
        ready(()).await;
        panic!("broken")
    }));
    assert_eq!(outcome, Err(Fault::INTERNAL));
    assert_eq!(dropped.get(), 1);
}

#[test]
fn ordinary_outcomes_pass_through() {
    assert_eq!(block_on(asserting(ready(Ok(7)))), Ok(7));
    let refused: Result<u8, Fault> = Err(Fault::genuine(ErrorCode::IO_ERROR));
    assert_eq!(block_on(asserting(ready(refused))), refused);
}

#[test]
fn a_failed_assertion_in_a_direct_call_is_reported_after_cleaning_up() {
    let dropped = Rc::new(Cell::new(0));
    let held = Lowered(dropped.clone());
    let outcome: Result<(), Fault> = guarded(move || {
        let _held = held;
        panic!("expected one owner")
    });
    assert_eq!((outcome, dropped.get()), (Err(Fault::INTERNAL), 1));
    assert_eq!(guarded(|| 7), Ok(7));
}

#[test]
fn whoever_waits_for_a_task_hears_that_its_assertion_failed() {
    let (gate, finished) = (Promise::<()>::default(), Promise::<()>::default());
    let (opened, waiting) = (gate.promised(), finished.promised());
    TaskId::spawn(
        async move {
            opened.await?;
            assert_eq!(1 + 1, 3);
            Ok(())
        },
        move |outcome| finished.settle(outcome),
    );
    assert_eq!(waiting.outcome(), None);
    gate.settle(Ok(()));
    assert_eq!(waiting.outcome(), Some(Err(Fault::INTERNAL)));
}

#[test]
fn a_cancelled_task_releases_its_work_before_whoever_waits() {
    let released = Rc::new(RefCell::new(Vec::new()));
    let (work, listener) = (
        Noted("work", released.clone()),
        Noted("listener", released.clone()),
    );
    let gate = Promise::<()>::default();
    let opened = gate.promised();
    let task = TaskId::spawn(
        async move {
            let _work = work;
            opened.await
        },
        move |_| drop(listener),
    );
    task.cancel();
    assert_eq!(*released.borrow(), ["work", "listener"]);
    assert!(gate.promised().now_or_never().is_none());
}
