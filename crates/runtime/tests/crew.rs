use std::{cell::RefCell, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    crew::Crew,
    fault::Fault,
    promise::{Promise, Promised},
    shared::Shared,
    trigger::Watched,
};
use futures::FutureExt;

struct Noted(Rc<RefCell<Vec<&'static str>>>);

impl Drop for Noted {
    fn drop(&mut self) {
        self.0.borrow_mut().push("the work ended");
    }
}

async fn failing_after(signal: Promised<()>) -> Result<(), Fault> {
    signal.await?;
    panic!("broken")
}

#[test]
fn a_failed_assertion_of_a_member_fails_the_crew() {
    let crew = Crew::default();
    let signal = Promise::default();
    crew.add(failing_after(signal.promised()));
    assert_eq!(crew.failure().outcome(), None);
    signal.settle(Ok(()));
    assert_eq!(crew.failure().outcome(), Some(Err(Fault::INTERNAL)));
}

#[test]
fn a_cancelled_member_leaves_the_crew_at_work() {
    let crew = Crew::default();
    crew.add(async { Err(Fault::CANCELLED) });
    assert_eq!(crew.failure().outcome(), None);
    crew.add(async { Err(Fault::IO) });
    assert_eq!(crew.failure().outcome(), Some(Err(Fault::IO)));
}

#[test]
fn a_failed_assertion_reaches_everyone_who_shares_the_work() {
    let signal = Promise::default();
    let shared = Shared::launch(failing_after(signal.promised()));
    let other = shared.clone();
    signal.settle(Ok(()));
    assert_eq!(shared.promised().outcome(), Some(Err(Fault::INTERNAL)));
    assert_eq!(other.promised().outcome(), Some(Err(Fault::INTERNAL)));
}

#[test]
fn shared_work_releases_what_it_held_before_it_reports() {
    let events: Rc<RefCell<Vec<&'static str>>> = Rc::default();
    let signal = Promise::<()>::default();
    let (held, waited) = (Noted(events.clone()), signal.promised());
    let shared: Shared<()> = Shared::launch(async move {
        let _held = held;
        waited.await
    });
    let (promised, log) = (shared.promised(), events.clone());
    let crew = Crew::default();
    crew.add(promised.inspect(move |_| log.borrow_mut().push("the waiter woke")));
    signal.settle(Err(Fault::genuine(ErrorCode::BROKEN_PROMISE)));
    assert_eq!(*events.borrow(), ["the work ended", "the waiter woke"]);
}

#[test]
fn shared_work_ends_with_its_last_holder() {
    let events: Rc<RefCell<Vec<&'static str>>> = Rc::default();
    let held = Noted(events.clone());
    let first: Shared<()> = Shared::launch(async move {
        let _held = held;
        Promised::never().await
    });
    let second = first.clone();
    drop(first);
    assert!(events.borrow().is_empty());
    drop(second);
    assert_eq!(*events.borrow(), ["the work ended"]);
}

type Log = Rc<RefCell<Vec<usize>>>;

struct Farewell {
    member: usize,
    log: Log,
}

impl Drop for Farewell {
    fn drop(&mut self) {
        self.log.borrow_mut().push(self.member);
    }
}

async fn attending(member: usize, log: Log, signal: Promised<()>) -> Result<(), Fault> {
    let _farewell = Farewell { member, log };
    signal.await
}

fn staffed(log: &Log, signals: &[Promise<()>]) -> Crew {
    let crew = Crew::default();
    signals.iter().enumerate().for_each(|(member, signal)| {
        crew.add(attending(member, log.clone(), signal.promised()));
    });
    crew
}

#[test]
fn members_leave_when_they_finish_and_the_rest_are_dismissed_in_the_order_they_joined() {
    let log = Log::default();
    let signals = std::array::from_fn::<_, 5, _>(|_| Promise::default());
    let crew = staffed(&log, &signals);
    signals[3].settle(Ok(()));
    assert_eq!(log.take(), [3]);
    drop(crew);
    assert_eq!(log.take(), [0, 1, 2, 4]);
}

#[test]
fn a_dismissed_crew_can_be_staffed_again() {
    let log = Log::default();
    let crew = staffed(&log, &[Promise::default()]);
    crew.dismiss();
    assert_eq!(log.take(), [0]);
    assert_eq!(crew.launch(async { Ok(7) }).outcome(), Some(Ok(7)));
    assert_eq!(crew.failure().outcome(), None);
}

#[test]
fn a_launched_member_keeps_working_when_nobody_waits_for_it() {
    let crew = Crew::default();
    let (signal, finished) = (Promise::default(), Promise::default());
    let (wait, done) = (signal.promised(), finished.clone());
    drop(crew.launch(async move {
        let outcome: Result<(), Fault> = wait.await;
        done.settle(outcome);
        outcome
    }));
    signal.settle(Ok(()));
    assert_eq!(finished.promised().outcome(), Some(Ok(())));
}

#[test]
fn a_failing_member_leaves_the_rest_at_work() {
    let log = Log::default();
    let signals = std::array::from_fn::<_, 3, _>(|_| Promise::default());
    let crew = staffed(&log, &signals);
    signals[1].settle(Err(Fault::IO));
    assert_eq!(log.take(), [1]);
    assert_eq!(crew.failure().outcome(), Some(Err(Fault::IO)));
    drop(crew);
    assert_eq!(log.take(), [0, 2]);
}

#[test]
fn a_member_that_is_relied_on_takes_the_rest_with_it_before_it_is_reported() {
    let log = Log::default();
    let crew = Crew::default();
    let news = Watched::new(0);
    (0..5).for_each(|member| {
        crew.rely_on(attending(member, log.clone(), news.next_change()));
    });
    let observer = Crew::default();
    let (failure, noted) = (crew.failure(), log.clone());
    observer.add(failure.inspect(move |_| noted.borrow_mut().push(5)));
    news.abandon(Fault::ABANDONED);
    assert_eq!(log.take(), [4, 0, 1, 2, 3, 5]);
}

#[test]
fn a_cancelled_member_that_is_relied_on_leaves_the_rest_at_work() {
    let log = Log::default();
    let signals = [Promise::default()];
    let crew = staffed(&log, &signals);
    crew.rely_on(async { Err(Fault::CANCELLED) });
    assert!(log.borrow().is_empty());
    assert_eq!(crew.failure().outcome(), None);
}

#[test]
fn a_member_whose_check_fails_still_answers() {
    let crew = Crew::default();
    let signal = Promise::default();
    let launched = crew.launch(failing_after(signal.promised()));
    let waiting = crew.launch(Promised::<()>::never());
    signal.settle(Ok(()));
    assert_eq!(launched.outcome(), Some(Err(Fault::INTERNAL)));
    assert_eq!(waiting.outcome(), None);
}
