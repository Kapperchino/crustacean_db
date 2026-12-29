use std::{
    cell::{Cell, RefCell},
    future::poll_fn,
    rc::Rc,
    task::{Poll, Waker},
};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    eventual::{Eventual, Settler},
    fault::Fault,
    host::Operation,
    term::{Farewell, attend, serve_alone, serve_term},
};
use futures::FutureExt;

type Journal = Rc<RefCell<Vec<String>>>;

struct Office(Journal);

impl Farewell for Office {
    fn part(&self, outcome: Result<(), Fault>) -> Result<(), Fault> {
        let end = outcome.err().map_or(0, |fault| fault.code.0);
        self.0.borrow_mut().push(format!("part {end}"));
        Ok(())
    }
}

struct Held(Journal, &'static str);

impl Drop for Held {
    fn drop(&mut self) {
        self.0.borrow_mut().push(format!("release {}", self.1));
    }
}

fn waiting(journal: &Journal, name: &'static str, settler: &Settler<()>) -> Operation<()> {
    let (held, signal) = (Held(journal.clone(), name), settler.eventual());
    async move {
        let _held = held;
        signal.await
    }
    .boxed_local()
}

#[test]
fn work_is_released_before_whoever_attends_it_parts() {
    let (journal, settler) = (Journal::default(), Settler::default());
    let work = waiting(&journal, "work", &settler);
    let mut visit = attend(Rc::new(Office(journal.clone())), work).boxed_local();
    assert!((&mut visit).now_or_never().is_none());
    drop(visit);
    assert_eq!(journal.take(), ["release work", "part 1101"]);
}

#[test]
fn whoever_serves_alone_parts_before_the_work_is_released() {
    let (journal, settler) = (Journal::default(), Settler::default());
    let work = waiting(&journal, "work", &settler);
    let mut term = serve_alone(Rc::new(Office(journal.clone())), work).boxed_local();
    assert!((&mut term).now_or_never().is_none());
    drop(term);
    assert_eq!(journal.take(), ["part 1101", "release work"]);
}

#[test]
fn work_that_breaks_down_is_reported_with_its_own_fault() {
    let journal = Journal::default();
    let breakdown = || async { panic!("the work breaks down") }.boxed_local();
    let office = || Rc::new(Office(journal.clone()));
    assert_eq!(attend(office(), breakdown()).now_or_never(), Some(Ok(())));
    assert_eq!(
        serve_alone(office(), breakdown()).now_or_never(),
        Some(Ok(()))
    );
    let internal = format!("part {}", Fault::INTERNAL.code.0);
    assert_eq!(journal.take(), [internal.clone(), internal]);
}

#[test]
fn a_term_parts_before_its_work_is_released() {
    let (journal, settler) = (Journal::default(), Settler::default());
    let work = waiting(&journal, "work", &settler);
    let watched = (journal.clone(), Settler::default());
    let watch = waiting(&watched.0, "watch", &watched.1);
    let mut term = serve_term(Rc::new(Office(journal.clone())), work, watch).boxed_local();
    assert!((&mut term).now_or_never().is_none());
    drop(term);
    let expected = ["release watch", "part 1101", "release work"];
    assert_eq!(journal.take(), expected);
}

#[test]
fn a_watch_ends_a_term_whose_work_goes_on() {
    let (journal, settler) = (Journal::default(), Settler::default());
    let work = waiting(&journal, "work", &settler);
    let removed = Fault::genuine(ErrorCode::WORKER_REMOVED);
    let watch = async move { Err(removed) };
    let term = serve_term(Rc::new(Office(journal.clone())), work, watch);
    assert_eq!(term.now_or_never(), Some(Ok(())));
    assert_eq!(journal.take(), ["part 1202", "release work"]);
}

#[derive(Default)]
struct Round {
    rung: Cell<bool>,
    listeners: RefCell<Vec<Waker>>,
}

#[derive(Clone, Default)]
struct Bell(Rc<RefCell<Rc<Round>>>);

impl Bell {
    async fn next(&self) {
        let round = self.0.borrow().clone();
        poll_fn(|context| match round.rung.get() {
            true => Poll::Ready(()),
            false => {
                round.listeners.borrow_mut().push(context.waker().clone());
                Poll::Pending
            }
        })
        .await;
    }

    fn ring(&self) {
        let round = self.0.replace(Rc::default());
        round.rung.set(true);
        let listeners = round.listeners.take();
        listeners.into_iter().rev().for_each(Waker::wake);
    }
}

async fn attentive(name: &'static str, bell: Bell, journal: Journal) -> Result<(), Fault> {
    loop {
        bell.next().await;
        journal.borrow_mut().push(name.into());
    }
}

#[test]
fn a_term_and_its_watch_hear_news_in_their_own_places() {
    let (bell, journal) = (Bell::default(), Journal::default());
    let work = {
        let (bell, journal) = (bell.clone(), journal.clone());
        async move {
            bell.next().await;
            journal.borrow_mut().push("work".into());
            let neighbour = attentive("neighbour", bell.clone(), journal.clone());
            let _neighbour = Eventual::launch(neighbour);
            attentive("work", bell, journal).await
        }
    };
    let watch = attentive("watch", bell.clone(), journal.clone());
    let office = Rc::new(Office(Journal::default()));
    let _term = Eventual::launch(serve_term(office, work, watch));
    let heard = || {
        bell.ring();
        journal.take()
    };
    assert_eq!(heard(), ["watch", "work"]);
    assert_eq!(heard(), ["work", "neighbour", "watch"]);
    assert_eq!(heard(), ["watch", "neighbour", "work"]);
}
