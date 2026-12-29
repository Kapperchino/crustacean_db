use std::{
    cell::RefCell,
    rc::Rc,
    sync::{Arc, Mutex},
    task::{Context, Wake, Waker},
};

use crustacean_runtime::{
    fault::Fault,
    promise::{Promise, Promised},
};
use futures::FutureExt;

type Calls = Arc<Mutex<Vec<&'static str>>>;

struct Caller {
    name: &'static str,
    calls: Calls,
}

impl Wake for Caller {
    fn wake(self: Arc<Self>) {
        self.calls.lock().expect("one thread").push(self.name);
    }
}

fn caller(name: &'static str, calls: &Calls) -> Waker {
    Waker::from(Arc::new(Caller {
        name,
        calls: calls.clone(),
    }))
}

fn look(promised: &mut Promised<()>, waker: &Waker) {
    let seen = promised.poll_unpin(&mut Context::from_waker(waker));
    assert!(seen.is_pending());
}

#[test]
fn a_waiter_keeps_its_place_when_it_looks_again() {
    let calls = Calls::default();
    let promise = Promise::default();
    let (mut early, mut late) = (promise.promised(), promise.promised());
    let (first, second) = (caller("early", &calls), caller("late", &calls));
    look(&mut early, &first);
    look(&mut late, &second);
    look(&mut early, &first);
    promise.settle(Ok(()));
    assert_eq!(*calls.lock().expect("one thread"), ["late", "early"]);
}

#[test]
fn a_waiter_that_left_is_not_called() {
    let calls = Calls::default();
    let promise = Promise::default();
    let (mut early, mut late) = (promise.promised(), promise.promised());
    look(&mut early, &caller("early", &calls));
    look(&mut late, &caller("late", &calls));
    drop(late);
    promise.settle(Ok(()));
    assert_eq!(*calls.lock().expect("one thread"), ["early"]);
}

#[test]
fn the_latest_caller_of_a_waiter_is_the_one_called() {
    let calls = Calls::default();
    let promise = Promise::default();
    let mut promised = promise.promised();
    look(&mut promised, &caller("before", &calls));
    look(&mut promised, &caller("after", &calls));
    promise.settle(Ok(()));
    assert_eq!(*calls.lock().expect("one thread"), ["after"]);
}

#[test]
fn an_outcome_is_told_to_everyone_and_only_once() {
    let promise = Promise::default();
    let told = Rc::new(RefCell::new(Vec::new()));
    let (one, other) = (promise.promised(), promise.promised());
    promise.settle(Err(Fault::CANCELLED));
    promise.settle(Ok(7));
    [one, other.clone()].into_iter().for_each(|promised| {
        told.borrow_mut().push(promised.now_or_never());
    });
    assert_eq!(told.take(), vec![Some(Err(Fault::CANCELLED)); 2]);
    assert_eq!(other.outcome(), Some(Err(Fault::CANCELLED)));
}
