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
    checkpoint_making::{Creation, Dump, Extent, Sampling, create_checkpoint, dump_sample},
    checkpoint_serving::{Content, Lookup, Transfer, send_checkpoint},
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

struct Shipment {
    host: Machine,
    content: Content,
    lookup: Lookup,
    parts: RefCell<VecDeque<Result<(), Fault>>>,
    receiver: Result<(), Fault>,
}

fn done() -> Operation<()> {
    ready(Ok(())).boxed_local()
}

impl Transfer for Shipment {
    fn content(&self) -> Content {
        self.content
    }
    fn take_slot(&self) -> Option<Operation<()>> {
        match self.content {
            Content::Files => None,
            Content::Rows => Some(done()),
        }
    }
    fn hold_slot(&self) {
        self.host.note("slot");
    }
    fn find(&self) -> Result<Lookup, Fault> {
        Ok(self.lookup)
    }
    fn open(&self) -> Operation<()> {
        done()
    }
    fn start(&self) -> Result<(), Fault> {
        self.host.note("start");
        Ok(())
    }
    fn next(&self) -> Operation<()> {
        match self.parts.borrow_mut().pop_front() {
            None => pending().boxed_local(),
            Some(part) => ready(part).boxed_local(),
        }
    }
    fn has_room(&self) -> Operation<()> {
        done()
    }
    fn send(&self) -> Result<(), Fault> {
        self.host.note("send");
        self.receiver
    }
    fn report_end(&self, fault: &Fault) {
        self.host.note(format!("end {}", fault.code.0));
    }
    fn report_failure(&self, fault: &Fault) {
        self.host.note(format!("failure {}", fault.code.0));
    }
    fn close(&self) -> Option<Operation<()>> {
        self.host.note("close");
        Some(done())
    }
}

fn ship(
    content: Content,
    lookup: Lookup,
    parts: Vec<Result<(), Fault>>,
) -> (Option<Result<(), Fault>>, Vec<String>) {
    ship_to(Ok(()), content, lookup, parts)
}

fn ship_to(
    receiver: Result<(), Fault>,
    content: Content,
    lookup: Lookup,
    parts: Vec<Result<(), Fault>>,
) -> (Option<Result<(), Fault>>, Vec<String>) {
    let host = Machine::default();
    let outcome = send_checkpoint(Shipment {
        host: host.clone(),
        content,
        lookup,
        parts: RefCell::new(parts.into()),
        receiver,
    })
    .now_or_never();
    let notes = host.notes.borrow().clone();
    (outcome, notes)
}

#[test]
fn a_checkpoint_is_sent_to_its_end() {
    let end = Err(Fault::genuine(ErrorCode::END_OF_STREAM));
    let (outcome, notes) = ship(Content::Files, Lookup::Found, vec![Ok(()), end]);
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(notes, ["start", "send", "end 1", "close"]);
    let (outcome, notes) = ship(Content::Rows, Lookup::Found, vec![end]);
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(notes, ["slot", "start", "end 1", "close"]);
}

#[test]
fn only_a_failed_file_transfer_fails_its_server() {
    let broken = Err(Fault::INTERNAL);
    let (outcome, notes) = ship(Content::Files, Lookup::Found, vec![broken]);
    assert_eq!(outcome, Some(broken));
    assert_eq!(notes, ["start", "failure 4100", "close"]);
    let (outcome, notes) = ship(Content::Rows, Lookup::Found, vec![broken]);
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(notes, ["slot", "start", "failure 4100", "close"]);
}

#[test]
fn an_obsolete_file_request_ends_quietly() {
    let obsolete = Err(Fault::genuine(ErrorCode::OPERATION_OBSOLETE));
    let (outcome, notes) = ship(Content::Files, Lookup::Found, vec![obsolete]);
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(notes, ["start", "close"]);
}

#[test]
fn a_receiver_that_left_does_not_fail_the_server() {
    let left = Err(Fault::genuine(ErrorCode::OPERATION_OBSOLETE));
    let (outcome, notes) = ship_to(left, Content::Files, Lookup::Found, vec![Ok(())]);
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(notes, ["start", "send", "close"]);
    let (outcome, notes) = ship_to(left, Content::Rows, Lookup::Found, vec![Ok(())]);
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(notes, ["slot", "start", "send", "failure 1002", "close"]);
}

#[test]
fn a_cancelled_transfer_closes_its_reader() {
    let (outcome, notes) = ship(Content::Files, Lookup::Found, vec![Ok(())]);
    assert_eq!(outcome, None);
    assert_eq!(notes, ["start", "send", "failure 1101", "close"]);
}

#[test]
fn a_missing_checkpoint_sends_nothing() {
    assert_eq!(
        ship(Content::Files, Lookup::Missing, vec![]),
        (Some(Ok(())), vec![])
    );
}

struct Construction {
    host: Machine,
    created: Result<(), Fault>,
    committed: Result<(), Fault>,
}

impl Creation for Construction {
    fn announce(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn start(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn created(&self) -> Operation<()> {
        ready(self.created).boxed_local()
    }
    fn register(&self) -> Result<(), Fault> {
        self.host.note("register");
        Ok(())
    }
    fn mark_failed(&self) {
        self.host.note("failed");
    }
    fn persist(&self) -> Result<(), Fault> {
        self.host.note("persist");
        Ok(())
    }
    fn committed(&self) -> Operation<()> {
        ready(self.committed).boxed_local()
    }
    fn report_persisted(&self) {
        self.host.note("persisted");
    }
    fn discard(&self, _: &Fault) {
        self.host.note("discard");
    }
}

fn construct(created: Result<(), Fault>, committed: Result<(), Fault>) -> Vec<String> {
    let host = Machine::default();
    let _ = create_checkpoint(Construction {
        host: host.clone(),
        created,
        committed,
    })
    .now_or_never();
    host.notes.take()
}

#[test]
fn a_failed_creation_is_persisted_as_failed() {
    let failure = Err(Fault::INTERNAL);
    assert_eq!(
        construct(Ok(()), Ok(())),
        ["register", "persist", "persisted"]
    );
    assert_eq!(
        construct(failure, Ok(())),
        ["failed", "persist", "persisted"]
    );
    assert_eq!(
        construct(Ok(()), failure),
        ["register", "persist", "discard"]
    );
    assert!(construct(Err(Fault::CANCELLED), Ok(())).is_empty());
}

struct Scoop {
    host: Machine,
    reads: RefCell<VecDeque<Result<Extent, Fault>>>,
    read: Cell<Extent>,
    opened: Result<usize, Fault>,
}

impl Sampling for Scoop {
    type Host = Machine;

    fn host(&self) -> &Machine {
        &self.host
    }
    fn retries(&self) -> u32 {
        2
    }
    fn announce(&self) {}
    fn open(&self) -> Result<usize, Fault> {
        self.host.note("open");
        self.opened
    }
    fn select(&self, range: usize) {
        self.host.note(format!("range {range}"));
    }
    fn read(&self) -> Operation<()> {
        match self.reads.borrow_mut().pop_front() {
            None => pending().boxed_local(),
            Some(read) => ready(read.map(|extent| self.read.set(extent))).boxed_local(),
        }
    }
    fn write(&self) -> Result<Extent, Fault> {
        self.host.note("write");
        Ok(self.read.get())
    }
    fn finish(&self) -> Result<Dump, Fault> {
        Ok(Dump::Written)
    }
    fn report_failure(&self, fault: &Fault) {
        self.host.note(format!("failure {}", fault.code.0));
    }
}

fn scoop(
    opened: Result<usize, Fault>,
    reads: Vec<Result<Extent, Fault>>,
) -> (Option<Result<Dump, Fault>>, Vec<String>) {
    let host = Machine::default();
    let outcome = dump_sample(Scoop {
        host: host.clone(),
        reads: RefCell::new(reads.into()),
        read: Cell::new(Extent::Complete),
        opened,
    })
    .now_or_never();
    let notes = host.notes.borrow().clone();
    (outcome, notes)
}

#[test]
fn every_range_is_read_to_its_end() {
    use Extent::{Complete, Partial};
    let (outcome, notes) = scoop(Ok(2), vec![Ok(Partial), Ok(Complete), Ok(Complete)]);
    assert_eq!(outcome, Some(Ok(Dump::Written)));
    assert_eq!(
        notes,
        ["open", "range 0", "write", "write", "range 1", "write"]
    );
}

#[test]
fn failed_reads_are_retried_until_the_limit() {
    let failure = Err(Fault::INTERNAL);
    let (outcome, notes) = scoop(Ok(1), vec![failure, failure, failure]);
    assert_eq!(outcome, Some(Err(Fault::INTERNAL)));
    assert_eq!(
        notes,
        [
            "open",
            "range 0",
            "pause",
            "open",
            "range 0",
            "pause",
            "open",
            "range 0",
            "failure 4100"
        ]
    );
}

#[test]
fn a_failed_preparation_is_not_retried() {
    let (outcome, notes) = scoop(Err(Fault::INTERNAL), vec![]);
    assert_eq!(outcome, Some(Err(Fault::INTERNAL)));
    assert_eq!(notes, ["open", "failure 4100"]);
}

#[test]
fn a_cancelled_read_still_starts_the_retry_delay() {
    let (outcome, notes) = scoop(Ok(1), vec![]);
    assert_eq!(outcome, None);
    assert_eq!(notes, ["open", "range 0", "pause"]);
}
