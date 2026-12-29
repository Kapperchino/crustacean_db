use std::{cell::RefCell, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_native_client::race::choose;
use crustacean_runtime::{fault::Fault, host::Operation, promise::Promise, tasks::TaskId};
use futures::{FutureExt, TryFutureExt, future::pending};

const LOST: Fault = Fault::genuine(ErrorCode::CONNECTION_FAILED);

type Told = Rc<RefCell<Vec<&'static str>>>;

struct Loser(Told);

impl Drop for Loser {
    fn drop(&mut self) {
        self.0.borrow_mut().push("dropped");
    }
}

fn waiting(told: &Told) -> Operation<()> {
    let loser = Loser(told.clone());
    async move {
        let _loser = loser;
        pending().await
    }
    .boxed_local()
}

fn failing() -> Operation<()> {
    async { Err(LOST) }.boxed_local()
}

fn conclude(told: &Told, work: impl Future<Output = Result<(), Fault>> + 'static) {
    let concluded = told.clone();
    TaskId::spawn(work, move |_| concluded.borrow_mut().push("concluded"));
}

#[test]
fn a_loser_outlasts_the_conclusion_if_its_rival_was_ready_at_once() {
    let told = Told::default();
    conclude(&told, choose(waiting(&told), failing));
    assert_eq!(*told.borrow(), ["concluded", "dropped"]);
}

#[test]
fn a_loser_of_a_real_wait_is_dropped_first() {
    let told = Told::default();
    let rival = Promise::default();
    let promised = rival.promised();
    let other = move || promised.and_then(async |()| Err(LOST)).boxed_local();
    conclude(&told, choose(waiting(&told), other));
    assert!(told.borrow().is_empty());
    rival.settle(Ok(()));
    assert_eq!(*told.borrow(), ["dropped", "concluded"]);
}

#[test]
fn the_rival_is_not_even_started_if_the_preferred_work_is_ready() {
    let told = Told::default();
    let started = told.clone();
    let other = move || {
        started.borrow_mut().push("started");
        failing()
    };
    conclude(&told, choose(async { Ok(()) }.boxed_local(), other));
    assert_eq!(*told.borrow(), ["concluded"]);
}
