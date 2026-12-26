use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::error::ErrorCode;
use crustacean_native_client::lifetime::{
    End, Expectation, Manner, Passage, Reaction, Retries, Session, Written, commit, read_through,
    retry,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{
    FutureExt,
    executor::block_on,
    future::{pending, ready},
};

const CONFLICT: Fault = Fault::genuine(ErrorCode::NOT_COMMITTED);
const CANCELLED: Fault = Fault::genuine(ErrorCode::TRANSACTION_CANCELLED);

#[derive(Clone)]
struct Story {
    bench: Bench,
    api_version: i32,
    manner: Manner,
    retries: Retries,
    interrupted: Option<Fault>,
    outcome: Option<Result<(), Fault>>,
    loses: bool,
    told: Rc<RefCell<Vec<&'static str>>>,
}

impl Story {
    fn new(outcome: Result<(), Fault>) -> Self {
        Self {
            bench: Bench::new(Dice::seeded(1)),
            api_version: 730,
            manner: Manner::WithOwnWrites,
            retries: Retries { made: 0, most: -1 },
            interrupted: None,
            outcome: Some(outcome),
            loses: false,
            told: Rc::default(),
        }
    }

    fn tell(&self, step: &'static str) {
        self.told.borrow_mut().push(step);
    }

    fn finished(&self) -> Operation<()> {
        match self.outcome {
            Some(outcome) => ready(outcome).boxed_local(),
            None => pending().boxed_local(),
        }
    }

    fn told(&self) -> Vec<&'static str> {
        self.told.borrow().clone()
    }
}

impl Hosted for Story {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl Session for Story {
    fn api_version(&self) -> i32 {
        self.api_version
    }

    fn interruption(&self) -> Operation<()> {
        match self.interrupted {
            Some(fault) => ready(Err(fault)).boxed_local(),
            None => pending().boxed_local(),
        }
    }

    fn interrupted(&self) -> Option<Fault> {
        self.interrupted
    }

    fn interrupt(&self, fault: Fault) {
        assert_eq!(fault, CANCELLED);
        self.tell("interrupt");
    }

    fn renew(&self) {
        self.tell("renew");
    }

    fn begin_commit(&self) {
        self.tell("begin");
    }

    fn withdraw_commit(&self) {
        self.tell("withdraw");
    }

    fn commit_special_keys(&self) -> Option<Operation<()>> {
        None
    }

    fn reads_finished(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn manner(&self) -> Manner {
        self.manner
    }

    fn stash_ranges(&self) {
        self.tell("stash");
    }

    fn hand_over_writes(&self) -> Result<(), Fault> {
        self.tell("hand over");
        Ok(())
    }

    fn loses_commit(&self, _manner: Manner) -> bool {
        self.loses
    }

    fn lose_commit(&self) {
        self.tell("lose");
    }

    fn commit(&self) -> Operation<()> {
        self.tell("commit");
        self.finished()
    }

    fn log_success(&self) {
        self.tell("log success");
    }

    fn start_over(&self) {
        self.tell("start over");
    }

    fn discard(&self) {
        self.tell("discard");
    }

    fn complain(&self, _fault: Fault) {
        self.tell("complain");
    }

    fn retries(&self) -> Retries {
        self.retries
    }

    fn keep_retries(&self, _made: i32) {
        self.tell("count");
    }

    fn recover(&self, _fault: Fault) -> Operation<()> {
        self.tell("recover");
        self.finished()
    }

    fn log_retry(&self, _fault: Fault) {
        self.tell("log retry");
    }
}

#[test]
fn a_commit_hands_over_its_writes_first() {
    let story = Story::new(Ok(()));
    assert_eq!(block_on(commit(story.clone())), Ok(()));
    assert_eq!(
        story.told(),
        ["begin", "hand over", "commit", "log success"]
    );
}

#[test]
fn old_programs_start_over_after_a_commit() {
    let story = Story {
        api_version: 409,
        manner: Manner::Directly,
        ..Story::new(Ok(()))
    };
    assert_eq!(block_on(commit(story.clone())), Ok(()));
    assert_eq!(
        story.told(),
        ["begin", "stash", "commit", "log success", "start over"]
    );
}

#[test]
fn old_programs_forget_a_failed_commit() {
    let story = Story {
        api_version: 409,
        ..Story::new(Err(CONFLICT))
    };
    assert_eq!(block_on(commit(story.clone())), Err(CONFLICT));
    assert_eq!(
        story.told(),
        [
            "begin",
            "hand over",
            "commit",
            "withdraw",
            "discard",
            "renew"
        ]
    );
}

#[test]
fn old_programs_forget_an_abandoned_commit() {
    let story = Story {
        api_version: 409,
        outcome: None,
        ..Story::new(Ok(()))
    };
    let steps = ["begin", "hand over", "commit"];
    let mut work = commit(story.clone()).boxed_local();
    assert!(work.as_mut().now_or_never().is_none());
    assert_eq!(story.told(), steps);
    drop(work);
    assert_eq!(story.told()[3..], ["withdraw", "discard", "renew"]);
}

#[test]
fn a_lost_commit_times_out() {
    let story = Story {
        loses: true,
        ..Story::new(Ok(()))
    };
    let code = block_on(commit(story.clone())).map_err(|fault| fault.code);
    assert_eq!(code, Err(ErrorCode::TRANSACTION_TIMED_OUT));
    assert_eq!(story.told(), ["begin", "hand over", "lose"]);
}

#[test]
fn a_retry_renews_the_transaction() {
    let story = Story::new(Ok(()));
    assert_eq!(block_on(retry(story.clone(), CONFLICT)), Ok(()));
    assert_eq!(
        story.told(),
        ["complain", "count", "recover", "log retry", "renew"]
    );
}

#[test]
fn exhausted_retries_end_the_transaction() {
    let story = Story {
        retries: Retries { made: 2, most: 2 },
        ..Story::new(Ok(()))
    };
    assert_eq!(block_on(retry(story.clone(), CONFLICT)), Err(CONFLICT));
    assert_eq!(story.told(), ["complain", "count", "interrupt"]);
}

#[test]
fn old_programs_may_go_on_after_a_failure() {
    let story = Story {
        api_version: 609,
        ..Story::new(Err(CONFLICT))
    };
    assert_eq!(block_on(retry(story.clone(), CONFLICT)), Err(CONFLICT));
    assert_eq!(story.told(), ["complain", "count", "recover", "renew"]);
}

#[test]
fn a_broken_promise_means_cancelled() {
    let story = Story {
        interrupted: Some(Fault::genuine(ErrorCode::BROKEN_PROMISE)),
        ..Story::new(Ok(()))
    };
    assert_eq!(block_on(retry(story.clone(), CONFLICT)), Err(CANCELLED));
    assert_eq!(story.told(), ["complain"]);
}

#[test]
fn a_write_triggers_the_watches_that_expect_another_value() {
    let waiting = |read, written| Expectation::Waiting { read, written };
    let one = Some(b"1".as_slice());
    let known = Written::Known(one);
    assert_eq!(Expectation::Triggered.reaction(known), Reaction::Forget);
    assert_eq!(waiting(None, None).reaction(known), Reaction::Remember);
    assert_eq!(
        waiting(None, None).reaction(Written::Unknown),
        Reaction::Trigger
    );
    assert_eq!(
        waiting(Some(one), Some(one)).reaction(known),
        Reaction::Remember
    );
    assert_eq!(waiting(Some(None), None).reaction(known), Reaction::Trigger);
    assert_eq!(
        waiting(Some(one), Some(None)).reaction(known),
        Reaction::Trigger
    );
}

#[derive(Clone)]
struct Rows {
    bench: Bench,
    found: Bytes,
    keys: Vec<&'static [u8]>,
    end: Rc<RefCell<Option<Bytes>>>,
    kept: Rc<RefCell<Option<usize>>>,
}

impl Rows {
    fn new(found: &'static [u8], keys: &[&'static [u8]]) -> Self {
        Self {
            bench: Bench::new(Dice::seeded(1)),
            found: Bytes::from_static(found),
            keys: keys.to_vec(),
            end: Rc::default(),
            kept: Rc::default(),
        }
    }
}

impl Hosted for Rows {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl Passage for Rows {
    fn last_key(&self) -> Bytes {
        Bytes::from_static(b"\xff")
    }

    fn find_end(&self) -> Operation<Bytes> {
        ready(Ok(self.found.clone())).boxed_local()
    }

    fn move_end(&self, end: &Bytes) {
        *self.end.borrow_mut() = Some(end.clone());
    }

    fn read(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn rows(&self) -> usize {
        self.keys.len()
    }

    fn key(&self, row: usize) -> Bytes {
        Bytes::from_static(self.keys[row])
    }

    fn keep(&self, rows: usize) {
        *self.kept.borrow_mut() = Some(rows);
    }
}

#[test]
fn a_sought_end_stays_among_the_readable_keys() {
    let far = Rows::new(b"\xff\x02", &[]);
    let near = Rows::new(b"k", &[]);
    block_on(read_through(far.clone(), End::Sought)).unwrap();
    block_on(read_through(near.clone(), End::Sought)).unwrap();
    assert_eq!(far.end.borrow().as_deref(), Some(b"\xff".as_slice()));
    assert_eq!(near.end.borrow().as_deref(), Some(b"k".as_slice()));
}

#[test]
fn unreadable_rows_are_left_out() {
    let mixed = Rows::new(b"", &[b"a", b"b", b"\xff", b"\xff/x"]);
    let hidden = Rows::new(b"", &[b"\xff/x"]);
    let plain = Rows::new(b"", &[b"a"]);
    for rows in [&mixed, &hidden, &plain] {
        block_on(read_through(rows.clone(), End::Settled)).unwrap();
    }
    assert_eq!(*mixed.kept.borrow(), Some(2));
    assert_eq!(*hidden.kept.borrow(), Some(0));
    assert_eq!(*plain.kept.borrow(), None);
}
