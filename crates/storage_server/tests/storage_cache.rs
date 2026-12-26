use std::{
    cell::{Cell, RefCell},
    ops::Range,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{
    atomic::AtomicOp, error::ErrorCode, key::KeyRange, mutation::Mutation, version::Version,
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_storage::table::Extent;
use crustacean_storage_server::{
    cache::{
        queries::{Allowance, read},
        updating::{Epochs, Notice, Order, Turn, Updater},
        warming::{Contents, Phase, Reply, Warming, warm},
    },
    feed_copy::Custody,
    foresight::{Backing, Effect, Unbacked},
    window::Window,
};
use futures::{
    FutureExt,
    executor::block_on,
    future::{LocalBoxFuture, pending, ready},
};

const ROW: i32 = 24;

fn range(begin: &'static str, end: &'static str) -> KeyRange {
    KeyRange::new(begin.into(), end.into()).expect("the bounds are ordered")
}

fn window(rows: &[(&'static str, &'static str)], cleared: &[KeyRange]) -> Window {
    let mut window = Window::new(|| 7);
    window.advance(Version(5));
    for range in cleared {
        window.clear(range);
    }
    for (key, value) in rows {
        window.set((*key).into(), (*value).into());
    }
    window
}

fn forward(window: &Window, wanted: &KeyRange, allowance: Allowance) -> (Vec<Bytes>, Extent, i32) {
    let page = read(&window.at(Version(5)), wanted, allowance).expect("a forward read succeeds");
    (
        page.rows.into_iter().map(|row| row.key).collect(),
        page.extent,
        page.remaining,
    )
}

#[test]
fn a_page_ends_at_the_row_limit_or_the_byte_that_crosses_the_limit() {
    let window = window(&[("a", "1"), ("b", "2"), ("c", "3")], &[]);
    let all = range("a", "z");
    let read = |rows, bytes| forward(&window, &all, Allowance { rows, bytes });
    assert_eq!(
        read(10, 1000),
        (
            vec!["a".into(), "b".into(), "c".into()],
            Extent::Exhausted,
            1000 - 3 * (ROW + 2)
        )
    );
    assert_eq!(
        read(2, 1000),
        (
            vec!["a".into(), "b".into()],
            Extent::Limited,
            1000 - 2 * (ROW + 2)
        )
    );
    assert_eq!(
        read(10, ROW + 3),
        (vec!["a".into(), "b".into()], Extent::Limited, -ROW - 1)
    );
}

#[test]
fn a_page_skips_what_was_cleared() {
    let window = window(&[("a", "1"), ("d", "2")], &[range("b", "d")]);
    let (rows, extent, _) = forward(
        &window,
        &range("b", "z"),
        Allowance {
            rows: 10,
            bytes: 100,
        },
    );
    assert_eq!((rows, extent), (vec!["d".into()], Extent::Exhausted));
}

#[test]
fn a_backward_page_is_empty_or_a_violation() {
    let allowance = Allowance {
        rows: -5,
        bytes: 100,
    };
    let single = window(&[("a", "1")], &[]);
    let page = read(&single.at(Version(5)), &range("a", "z"), allowance)
        .expect("nothing precedes the first entry");
    assert!(page.rows.is_empty());
    let several = window(&[("a", "1"), ("b", "2")], &[]);
    assert!(read(&several.at(Version(5)), &range("a", "z"), allowance).is_err());
}

#[test]
fn a_clear_reaches_to_the_end_of_the_cached_range() {
    let backing = Unbacked { longest_value: 100 };
    let widened = |window: &Window| {
        backing.effect(Mutation::ClearRange(range("b", "c")), window, &"m".into())
    };
    let clear = |end| {
        Ok(Effect::Clear {
            requested: range("b", "c"),
            widened: range("b", end),
        })
    };
    assert_eq!(widened(&window(&[], &[])), clear("m"));
    assert_eq!(widened(&window(&[("f", "1")], &[])), clear("f"));
    assert_eq!(widened(&window(&[], &[range("f", "h")])), clear("h"));
    assert_eq!(widened(&window(&[("p", "1")], &[])), clear("m"));
}

#[test]
fn an_atomic_operation_sees_only_what_is_cached() {
    let backing = Unbacked { longest_value: 100 };
    let add = |window: &Window| {
        backing.effect(
            Mutation::Atomic {
                op: AtomicOp::Add,
                key: "k".into(),
                operand: Bytes::from_static(&[2]),
            },
            window,
            &"m".into(),
        )
    };
    let set = |value: &'static [u8]| {
        Ok(Effect::Set {
            key: "k".into(),
            value: Bytes::from_static(value),
        })
    };
    assert_eq!(add(&window(&[], &[])), set(&[2]));
    assert_eq!(add(&window(&[("k", "\u{3}")], &[])), set(&[5]));
    assert_eq!(add(&window(&[], &[range("a", "z")])), set(&[2]));
}

#[test]
fn two_boundaries_make_one_order_before_the_current_version() {
    let mut updater = Updater::new(Version(3));
    assert_eq!(updater.enter(Version(9)), Turn::New);
    assert_eq!(updater.enter(Version(9)), Turn::Same);
    assert_eq!(updater.enter(Version(12)), Turn::New);
    assert_eq!(
        updater.epochs(),
        Epochs {
            from: Version(9),
            to: Version(12)
        }
    );
    let cached = |key: &'static str, custody| Notice::Cached {
        key: key.into(),
        custody,
    };
    assert_eq!(updater.heed(Notice::Other), Ok(None));
    assert_eq!(updater.heed(cached("a", Custody::Kept)), Ok(None));
    assert_eq!(
        updater.heed(cached("c", Custody::Leaving)),
        Ok(Some(Order {
            range: range("a", "c"),
            custody: Custody::Kept,
            version: Version(11),
        }))
    );
    assert_eq!(updater.heed(cached("d", Custody::Leaving)), Ok(None));
    assert!(updater.heed(Notice::Other).is_err());
}

#[derive(Clone, Copy)]
struct Machine;

impl Host for Machine {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }
    fn spawn(&self, _task: LocalBoxFuture<'static, ()>) {}
    fn now(&self) -> f64 {
        0.0
    }
    fn priority(&self) -> Priority {
        Priority(0)
    }
    fn set_priority(&self, _priority: Priority) {}
    fn pause(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }
    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.pause(0.0, priority)
    }
    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        None
    }
    fn breathe(&self) -> Option<Operation<()>> {
        None
    }
    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        false
    }
    fn scrutinizes(&self) -> bool {
        false
    }
    fn uniform(&self) -> f64 {
        0.5
    }
    fn between(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn skewed(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn report(&self, _event: Event) {}
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Hang {
    Never,
    Slot,
    Read,
    Forgetting,
}

struct Cached {
    log: Rc<RefCell<Vec<String>>>,
    reads: RefCell<Vec<Result<Reply, ErrorCode>>>,
    reply: Cell<Reply>,
    contents: Cell<Contents>,
    progressed: Cell<bool>,
    hang: Hang,
}

impl Cached {
    fn new(reads: &[Result<Reply, ErrorCode>], hang: Hang) -> (Self, Rc<RefCell<Vec<String>>>) {
        let log = Rc::<RefCell<Vec<String>>>::default();
        let cached = Self {
            log: Rc::clone(&log),
            reads: RefCell::new(reads.iter().rev().copied().collect()),
            reply: Cell::new(Reply::Last),
            contents: Cell::new(Contents::Whole),
            progressed: Cell::new(false),
            hang,
        };
        (cached, log)
    }

    fn note(&self, entry: impl Into<String>) {
        self.log.borrow_mut().push(entry.into());
    }

    fn wait(&self, hang: Hang) -> Operation<()> {
        match self.hang == hang {
            true => pending().boxed_local(),
            false => ready(Ok(())).boxed_local(),
        }
    }
}

impl Warming for Cached {
    type Host = Machine;

    fn host(&self) -> &Machine {
        &Machine
    }
    fn started(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn check(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn last_available(&self) -> Result<Version, Fault> {
        Ok(Version(4))
    }
    fn oldest(&self) -> Version {
        Version(3)
    }
    fn version(&self) -> Version {
        Version(20)
    }
    fn forgotten(&self, version: Version) -> Operation<()> {
        self.note(format!("forgotten {}", version.0));
        match version {
            Version(21) => self.wait(Hang::Forgetting),
            _ => ready(Ok(())).boxed_local(),
        }
    }
    fn report_settled(&self) {}
    fn take_slot(&self) -> Operation<()> {
        self.wait(Hang::Slot)
    }
    fn hold_slot(&self) {}
    fn release_slot(&self) {}
    fn lock(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn unlock(&self) {}
    fn enter(&self, phase: Phase) {
        self.note(format!("{phase:?}"));
    }
    fn report_unblocked(&self, _version: Version) {}
    fn open_read(&self, version: Version) -> Result<(), Fault> {
        self.progressed.set(false);
        self.contents.set(Contents::Whole);
        self.note(format!("open {}", version.0));
        Ok(())
    }
    fn read(&self) -> Operation<()> {
        match self.reads.borrow_mut().pop() {
            Some(Ok(reply)) => {
                self.reply.set(reply);
                self.wait(Hang::Read)
            }
            Some(Err(code)) => ready(Err(Fault::genuine(code))).boxed_local(),
            None => panic!("more reads than expected"),
        }
    }
    fn reply(&self) -> Reply {
        self.reply.get()
    }
    fn keep_last(&self) {}
    fn keep_part(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn read_from_mark(&self) {
        self.progressed.set(true);
        self.note("from mark");
    }
    fn read_past_last(&self) {
        self.progressed.set(true);
        self.note("past last");
    }
    fn has_progressed(&self) -> bool {
        self.progressed.get()
    }
    fn cut_short(&self) {
        self.contents.set(Contents::Cut);
        self.note("cut");
    }
    fn contents(&self) -> Contents {
        self.contents.get()
    }
    fn count_block(&self, _version: Version) {}
    fn rows(&self) -> usize {
        2
    }
    fn store(&self, index: usize, version: Version) -> Result<(), Fault> {
        self.note(format!("store {index} at {}", version.0));
        Ok(())
    }
    fn report_overflow(&self) {
        self.note("overflow");
    }
    fn lingering(&self) -> Option<Operation<()>> {
        None
    }
    fn report_failed_block(&self, fault: &Fault) {
        self.note(format!("failed block {}", fault.code.0));
    }
    fn forget_updates(&self, through: Version) {
        self.note(format!("forget through {}", through.0));
    }
    fn ignore_locality(&self) {}
    fn report_attempts(&self, count: u32, _last: Version, _next: Version) {
        self.note(format!("attempt {count}"));
    }
    fn retry_delay(&self) -> f64 {
        0.1
    }
    fn complete(&self) {
        self.note("complete");
    }
    fn turn_in_update(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn transfer(&self, version: Version) -> Result<(), Fault> {
        self.note(format!("transfer {}", version.0));
        Ok(())
    }
    fn finish(&self) -> Result<(), Fault> {
        self.note("finish");
        Ok(())
    }
    fn discard_fetched(&self) {
        self.note("discard fetched");
    }
    fn discard_applied(&self) {
        self.note("discard applied");
    }
    fn fail(&self, fault: &Fault) {
        self.note(format!("fail {}", fault.code.0));
    }
}

fn warmed(reads: &[Result<Reply, ErrorCode>]) -> (Result<(), Fault>, Vec<String>) {
    let (cached, log) = Cached::new(reads, Hang::Never);
    let outcome = block_on(warm(cached));
    let log = log.borrow().clone();
    (outcome, log)
}

fn cancelled(hang: Hang) -> Vec<String> {
    let (cached, log) = Cached::new(&[Ok(Reply::Last)], hang);
    assert!(warm(cached).now_or_never().is_none());
    let log = log.borrow().clone();
    log
}

#[test]
fn a_range_is_warmed_in_order() {
    let (outcome, log) = warmed(&[Ok(Reply::Partial), Ok(Reply::ReadThrough), Ok(Reply::Last)]);
    assert_eq!(outcome, Ok(()));
    assert_eq!(
        log,
        [
            "forgotten 5",
            "Fetching",
            "open 20",
            "past last",
            "from mark",
            "store 0 at 20",
            "store 1 at 20",
            "complete",
            "Waiting",
            "transfer 21",
            "forgotten 21",
            "finish",
        ]
    );
}

#[test]
fn an_old_read_starts_again_and_a_partial_one_gives_up() {
    let (outcome, log) = warmed(&[Err(ErrorCode::TRANSACTION_TOO_OLD), Ok(Reply::Last)]);
    assert_eq!(outcome, Ok(()));
    assert!(log.contains(&"forget through 20".to_owned()));
    assert_eq!(log.iter().filter(|entry| *entry == "open 20").count(), 2);

    let (outcome, log) = warmed(&[Ok(Reply::Partial), Err(ErrorCode::TRANSACTION_TOO_OLD)]);
    let code = ErrorCode::PLEASE_REBOOT;
    assert_eq!(outcome.map_err(|fault| fault.code), Err(code));
    assert_eq!(
        log[log.len() - 3..],
        [
            "overflow".to_owned(),
            format!("failed block {}", code.0),
            format!("fail {}", code.0),
        ]
    );
}

#[test]
fn a_cancelled_range_discards_what_its_stage_has_stored() {
    let code = ErrorCode::OPERATION_CANCELLED.0;
    let fail = format!("fail {code}");
    assert_eq!(
        cancelled(Hang::Slot),
        ["forgotten 5".to_owned(), fail.clone()]
    );
    let reading = cancelled(Hang::Read);
    assert_eq!(
        reading[reading.len() - 3..],
        [
            format!("failed block {code}"),
            "discard fetched".to_owned(),
            fail.clone()
        ]
    );
    let waiting = cancelled(Hang::Forgetting);
    assert_eq!(
        waiting[waiting.len() - 3..],
        [
            "forgotten 21".to_owned(),
            "discard applied".to_owned(),
            fail
        ]
    );
}
