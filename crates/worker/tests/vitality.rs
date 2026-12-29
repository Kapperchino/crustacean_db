mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
};

use bench::{Bench, ready};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Operation, Setting},
    priority::Priority,
};
use crustacean_worker::vitality::{
    Condemned, Condition, Monitored, Patient, Pulse, Rounds, Ward, keep_waiting,
};
use futures::{FutureExt, future::pending};

const ROUNDS: Rounds = Rounds {
    interval: 1.0,
    priority: Priority::DEFAULT_ENDPOINT,
};

struct Bed {
    bench: Bench,
    pulses: RefCell<VecDeque<Result<Pulse, Fault>>>,
    conditions: RefCell<VecDeque<Condition>>,
    published: RefCell<Vec<Condition>>,
    mourned: Cell<usize>,
    respites: Cell<usize>,
}

impl Bed {
    fn with(pulses: &[Result<Pulse, Fault>], conditions: &[Condition]) -> Self {
        Self {
            bench: Bench::new(Setting::Simulated),
            pulses: RefCell::new(pulses.iter().copied().collect()),
            conditions: RefCell::new(conditions.iter().copied().collect()),
            published: RefCell::default(),
            mourned: Cell::new(0),
            respites: Cell::new(0),
        }
    }

    fn next_condition(&self) -> Condition {
        let next = self.conditions.borrow_mut().pop_front();
        next.expect("each look at the condition was foreseen")
    }
}

impl Patient for Bed {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }

    fn pulse(&self) -> Operation<Pulse> {
        let next = self.pulses.borrow_mut().pop_front();
        next.map_or_else(|| pending().boxed_local(), ready)
    }

    fn mourn(&self) {
        self.mourned.set(self.mourned.get() + 1);
    }
}

impl Monitored for Bed {
    fn condition(&self) -> Condition {
        self.next_condition()
    }

    fn condition_change(&self) -> Operation<()> {
        ready(Ok(()))
    }

    fn publish(&self, condition: Condition) {
        self.published.borrow_mut().push(condition);
    }
}

impl Condemned for Bed {
    fn condition(&self) -> Condition {
        self.next_condition()
    }

    fn respite(&self) -> Operation<()> {
        self.respites.set(self.respites.get() + 1);
        ready(Ok(()))
    }
}

const BEATING: Result<Pulse, Fault> = Ok(Pulse::Beating);
const LOST: Result<Pulse, Fault> = Ok(Pulse::Lost);

#[test]
fn a_silent_server_is_mourned_after_the_beats_before_it() {
    let bed = Bed::with(&[BEATING, BEATING, LOST], &[]);
    assert_eq!(ROUNDS.until_failure(&bed).now_or_never(), Some(Ok(())));
    assert_eq!(*bed.bench.pauses.borrow(), [1.0, 1.0]);
    assert_eq!(bed.mourned.get(), 1);
}

#[test]
fn a_beat_that_took_the_whole_interval_is_followed_at_once() {
    let bed = Bed::with(&[BEATING, LOST], &[]);
    let hasty = Rounds {
        interval: 0.0,
        ..ROUNDS
    };
    assert_eq!(hasty.until_failure(&bed).now_or_never(), Some(Ok(())));
    assert!(bed.bench.pauses.borrow().is_empty());
}

#[test]
fn a_watch_that_fails_itself_is_a_reported_contradiction() {
    let bed = Bed::with(&[Err(Fault::genuine(ErrorCode::BROKEN_PROMISE))], &[]);
    let outcome = ROUNDS.until_failure(&bed).now_or_never();
    assert_eq!(outcome, Some(Err(Fault::INTERNAL)));
    assert_eq!(bed.bench.kinds(), ["WaitFailureClientError"]);
    let cancelled = Bed::with(&[Err(Fault::CANCELLED)], &[]);
    let outcome = ROUNDS.until_failure(&cancelled).now_or_never();
    assert_eq!(outcome, Some(Err(Fault::CANCELLED)));
    assert!(cancelled.bench.kinds().is_empty());
}

#[test]
fn a_server_that_returns_in_time_is_not_condemned() {
    let bed = Bed::with(
        &[LOST, BEATING, LOST],
        &[Condition::Reachable, Condition::Failed],
    );
    assert_eq!(ROUNDS.until_condemned(&bed).now_or_never(), Some(Ok(())));
    assert_eq!(bed.respites.get(), 2);
}

#[test]
fn a_tracked_server_is_published_before_each_look() {
    let conditions = [
        Condition::Reachable,
        Condition::Failed,
        Condition::Reachable,
    ];
    let bed = Bed::with(&[BEATING], &conditions);
    assert_eq!(ROUNDS.track(&bed).now_or_never(), None);
    assert_eq!(*bed.published.borrow(), conditions);
    assert_eq!(bed.mourned.get(), 0);
}

struct Lobby {
    arrivals: Cell<usize>,
    waiting: Cell<usize>,
    longest: Cell<usize>,
}

impl Ward for &Lobby {
    fn arrival(&self) -> Operation<()> {
        match self.arrivals.get() {
            0 => pending().boxed_local(),
            left => {
                self.arrivals.set(left - 1);
                ready(Ok(()))
            }
        }
    }

    fn admit(&self) -> usize {
        self.waiting.set(self.waiting.get() + 1);
        self.waiting.get()
    }

    fn release_oldest(&self) {
        self.waiting.set(self.waiting.get() - 1);
        self.longest.set(self.longest.get().max(self.waiting.get()));
    }
}

#[test]
fn a_full_lobby_releases_its_oldest_visitor() {
    let lobby = Lobby {
        arrivals: Cell::new(5),
        waiting: Cell::new(0),
        longest: Cell::new(0),
    };
    assert_eq!(keep_waiting(&lobby, 3).now_or_never(), None);
    assert_eq!((lobby.waiting.get(), lobby.longest.get()), (3, 3));
}
