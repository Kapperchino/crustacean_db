mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bench::Bench;
use crustacean_cluster_controller::{
    pacing::Interlude,
    refusal::Refusal,
    scene::Patience,
    vacancy::{Attempt, Persistence, Vacancy},
};
use crustacean_runtime::{
    fault::Fault,
    host::{Operation, Setting},
};
use futures::{FutureExt, future::ready};

#[derive(Clone)]
struct Post {
    host: Bench,
    attempts: Rc<RefCell<VecDeque<Result<Attempt, Fault>>>>,
    impatient_after: Rc<Cell<usize>>,
    queued: Rc<Cell<usize>>,
    retried: Rc<RefCell<Vec<Refusal>>>,
}

impl Post {
    fn new<const N: usize>(attempts: [Result<Attempt, Fault>; N], impatient_after: usize) -> Self {
        Self {
            host: Bench::seeded(1, Setting::Simulated).resting(1_000),
            attempts: Rc::new(RefCell::new(attempts.into())),
            impatient_after: Rc::new(Cell::new(impatient_after)),
            queued: Rc::default(),
            retried: Rc::default(),
        }
    }

    fn fill(&self) -> Option<Result<(), Fault>> {
        Persistence {
            vacancy: self.clone(),
            interlude: Interlude {
                seconds: 0.5,
                laps: 5,
            },
        }
        .fill()
        .now_or_never()
    }
}

impl Vacancy for Post {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }

    fn attempt(&self) -> Result<Attempt, Fault> {
        self.attempts.borrow_mut().pop_front().expect("too eager")
    }

    fn patience(&self) -> Patience {
        let left = self.impatient_after.get();
        self.impatient_after.set(left.saturating_sub(1));
        match left {
            0 => Patience::Exhausted,
            _ => Patience::Waiting,
        }
    }

    fn queue(&self) -> Operation<()> {
        self.queued.set(self.queued.get() + 1);
        ready(Ok(())).boxed_local()
    }

    fn note_retry(&self, refusal: Refusal) {
        self.retried.borrow_mut().push(refusal);
    }
}

#[test]
fn a_filled_post_ends_the_search() {
    let post = Post::new([Ok(Attempt::Filled)], 0);
    assert_eq!(post.fill(), Some(Ok(())));
    assert_eq!(post.queued.get(), 0);
}

#[test]
fn an_early_shortage_is_retried_and_a_late_one_is_queued() {
    let post = Post::new([Ok(Attempt::Unavailable), Ok(Attempt::Unavailable)], 4);
    assert_eq!(post.fill(), Some(Ok(())));
    assert_eq!(post.queued.get(), 1);
    assert_eq!(*post.retried.borrow(), [Refusal::NoMoreServers]);
    assert!(post.attempts.borrow().is_empty());
}

#[test]
fn an_inadequate_crew_is_always_retried() {
    let post = Post::new([Ok(Attempt::Inadequate), Ok(Attempt::Filled)], 0);
    assert_eq!(post.fill(), Some(Ok(())));
    assert_eq!(post.queued.get(), 0);
}

#[test]
fn other_faults_end_the_recovery() {
    let post = Post::new([Err(Fault::INTERNAL)], 0);
    assert_eq!(post.fill(), Some(Err(Fault::INTERNAL)));
}
