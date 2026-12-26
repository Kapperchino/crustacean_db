use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    ops::Range,
    rc::Rc,
};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_storage_server::{
    load::Load,
    metrics_desk::{MetricsDesk, Question, serve_metrics},
    metrics_watch::{Bounds, LoadWatch, watch_load},
    shard_inquiry::{ShardInquiry, Standing, inquire},
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, pending, ready},
};

#[derive(Clone, Default)]
struct Machine {
    notes: Rc<RefCell<Vec<String>>>,
    roll: f64,
}

impl Machine {
    fn note(&self, entry: impl Into<String>) {
        self.notes.borrow_mut().push(entry.into());
    }
}

impl Host for Machine {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }
    fn spawn(&self, _: LocalBoxFuture<'static, ()>) {
        unreachable!()
    }
    fn now(&self) -> f64 {
        0.0
    }
    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }
    fn set_priority(&self, _: Priority) {}
    fn pause(&self, _: f64, _: Priority) -> Operation<()> {
        self.note("pause");
        ready(Ok(())).boxed_local()
    }
    fn pause_about(&self, _: f64, _: Priority) -> Operation<()> {
        unreachable!()
    }
    fn hand_over(&self, _: Priority) -> Operation<()> {
        unreachable!()
    }
    fn give_way(&self, _: Priority) -> Option<Operation<()>> {
        None
    }
    fn breathe(&self) -> Option<Operation<()>> {
        None
    }
    fn misbehaves(&self, _: Site, _: Odds) -> bool {
        false
    }
    fn uniform(&self) -> f64 {
        self.roll
    }
    fn between(&self, _: Range<i64>) -> i64 {
        unreachable!()
    }
    fn skewed(&self, _: Range<i64>) -> i64 {
        unreachable!()
    }
    fn report(&self, _: Event) {}
}

fn bytes(bytes: i64) -> Load {
    Load {
        bytes,
        ..Load::default()
    }
}

#[derive(Clone, Copy)]
enum Deadline {
    Passed,
    Far,
}

struct Gauge {
    host: Machine,
    load: i64,
    deadline: Deadline,
    changes: RefCell<VecDeque<Result<i64, Fault>>>,
    change: Cell<i64>,
}

impl LoadWatch for Gauge {
    type Host = Machine;

    fn host(&self) -> &Machine {
        &self.host
    }
    fn bounds(&self) -> Bounds {
        Bounds {
            least: bytes(10),
            most: bytes(20),
        }
    }
    fn load(&self) -> Load {
        bytes(self.load)
    }
    fn start(&self) {
        self.host.note("start");
    }
    fn changed(&self) -> Operation<()> {
        match self.changes.borrow_mut().pop_front() {
            None => pending().boxed_local(),
            Some(change) => ready(change.map(|change| self.change.set(change))).boxed_local(),
        }
    }
    fn change(&self) -> Load {
        bytes(self.change.get())
    }
    fn expired(&self) -> Operation<()> {
        match self.deadline {
            Deadline::Passed => ready(Ok(())).boxed_local(),
            Deadline::Far => pending().boxed_local(),
        }
    }
    fn denial_chance(&self) -> f64 {
        0.5
    }
    fn reply(&self, load: Load) {
        self.host.note(format!("reply {}", load.bytes));
    }
    fn deny(&self) {
        self.host.note("deny");
    }
    fn stop(&self) {
        self.host.note("stop");
    }
}

fn watch(
    load: i64,
    roll: f64,
    deadline: Deadline,
    changes: Vec<Result<i64, Fault>>,
) -> (Option<Result<(), Fault>>, Vec<String>) {
    let host = Machine {
        roll,
        ..Machine::default()
    };
    let outcome = watch_load(Gauge {
        host: host.clone(),
        load,
        deadline,
        changes: RefCell::new(changes.into()),
        change: Cell::new(0),
    })
    .now_or_never();
    let notes = host.notes.borrow().clone();
    (outcome, notes)
}

#[test]
fn a_load_outside_the_bounds_is_answered_at_once() {
    assert_eq!(
        watch(25, 0.0, Deadline::Far, vec![]),
        (Some(Ok(())), vec!["reply 25".into()])
    );
}

#[test]
fn a_load_that_leaves_the_bounds_is_answered() {
    let (outcome, notes) = watch(12, 0.0, Deadline::Far, vec![Ok(3), Ok(6), Ok(100)]);
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(notes, ["start", "reply 21", "pause", "stop"]);
}

#[test]
fn an_expired_watch_is_sometimes_denied() {
    let (_, notes) = watch(12, 0.4, Deadline::Passed, vec![Ok(3)]);
    assert_eq!(notes, ["start", "deny", "pause", "stop"]);
    let (_, notes) = watch(12, 0.6, Deadline::Passed, vec![Ok(3)]);
    assert_eq!(notes, ["start", "reply 15", "pause", "stop"]);
}

#[test]
fn a_moved_shard_is_denied_after_the_watch_has_stopped() {
    let moved = Fault::genuine(ErrorCode::WRONG_SHARD_SERVER);
    let (outcome, notes) = watch(12, 0.0, Deadline::Far, vec![Err(moved)]);
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(notes, ["start", "pause", "stop", "deny"]);
}

#[test]
fn other_failures_end_the_watch() {
    let (outcome, notes) = watch(12, 0.0, Deadline::Far, vec![Err(Fault::INTERNAL)]);
    assert_eq!(outcome, Some(Err(Fault::INTERNAL)));
    assert_eq!(notes, ["start", "pause", "stop"]);
    let (outcome, notes) = watch(12, 0.0, Deadline::Far, vec![Err(Fault::CANCELLED)]);
    assert_eq!(outcome, Some(Err(Fault::CANCELLED)));
    assert_eq!(notes, ["start"]);
}

struct Counter {
    host: Machine,
    asked: RefCell<VecDeque<Question>>,
}

impl MetricsDesk for Counter {
    fn prepared(&self) -> Option<Operation<()>> {
        None
    }
    fn open(&self) {
        self.host.note("open");
    }
    fn asked(&self, question: Question) -> Operation<()> {
        match self.asked.borrow().front() == Some(&question) {
            true => ready(Ok(())).boxed_local(),
            false => pending().boxed_local(),
        }
    }
    fn answer(&self, question: Question) {
        self.asked.borrow_mut().pop_front();
        self.host.note(format!("{question:?}"));
    }
    fn expire(&self) {
        self.host.note("expire");
    }
    fn next_expiry(&self) -> Operation<()> {
        pending().boxed_local()
    }
}

#[test]
fn questions_come_before_the_first_expiry() {
    let host = Machine::default();
    let served = serve_metrics(Counter {
        host: host.clone(),
        asked: RefCell::new([Question::SplitPoints, Question::Watch].into()),
    })
    .now_or_never();
    assert!(served.is_none());
    assert_eq!(
        *host.notes.borrow(),
        ["open", "SplitPoints", "Watch", "expire"]
    );
}

struct ShardDesk {
    host: Machine,
    surveys: RefCell<VecDeque<Vec<Standing>>>,
    settling: Deadline,
}

impl ShardInquiry for ShardDesk {
    type Host = Machine;

    fn host(&self) -> &Machine {
        &self.host
    }
    fn standings(&self) -> Vec<Standing> {
        self.surveys.borrow_mut().pop_front().unwrap()
    }
    fn await_shard(&self, index: usize) {
        self.host.note(format!("shard {index}"));
    }
    fn await_assignment(&self) {
        self.host.note("assignment");
    }
    fn settled(&self) -> Operation<()> {
        match self.settling {
            Deadline::Passed => ready(Ok(())).boxed_local(),
            Deadline::Far => pending().boxed_local(),
        }
    }
    fn answer(&self) {
        self.host.note("answer");
    }
    fn expire(&self) {
        self.host.note("expire");
    }
}

fn inquired(surveys: &[&[Standing]], settling: Deadline) -> Vec<String> {
    let host = Machine::default();
    let desk = ShardDesk {
        host: host.clone(),
        surveys: RefCell::new(surveys.iter().map(|survey| survey.to_vec()).collect()),
        settling,
    };
    assert_eq!(inquire(desk).now_or_never(), Some(Ok(())));
    host.notes.take()
}

#[test]
fn shard_states_are_answered_once_every_shard_is_ready() {
    use Standing::{Pending, Satisfied, Unassigned};
    assert_eq!(inquired(&[&[Satisfied]], Deadline::Far), ["answer"]);
    assert_eq!(
        inquired(
            &[&[Satisfied, Pending, Unassigned, Pending], &[Satisfied]],
            Deadline::Passed
        ),
        ["shard 1", "assignment", "pause", "answer"]
    );
    assert_eq!(
        inquired(&[&[Pending]], Deadline::Far),
        ["shard 0", "pause", "expire"]
    );
}
