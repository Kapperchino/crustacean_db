use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    ops::Range,
    rc::Rc,
};

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_storage_server::{
    acquisition::Server,
    feed_copy::{Budget, Copied, Copying, Custody, Extent, Local, Pursuit, copy_feed, pursue_feed},
    feed_dispatch::{Dispatch, Removal, Selection, dispatch_feeds},
    feed_survey::{Description, Existence, Known, Listed, Missing, Sighting, Survey, survey_feeds},
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, pending, ready},
};

type Batch = Result<(Vec<i64>, i64), Fault>;
type Log = Rc<RefCell<Vec<String>>>;

const UNREGISTERED: Fault = Fault::genuine(ErrorCode::CHANGE_FEED_NOT_REGISTERED);

#[derive(Clone, Default)]
struct Machine(Log);

impl Machine {
    fn note(&self, entry: impl Into<String>) {
        self.0.borrow_mut().push(entry.into());
    }

    fn notes(&self) -> Vec<String> {
        self.0.borrow().clone()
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
        self.note("yield");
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
        unreachable!()
    }
    fn between(&self, _: Range<i64>) -> i64 {
        unreachable!()
    }
    fn skewed(&self, _: Range<i64>) -> i64 {
        unreachable!()
    }
    fn report(&self, _: Event) {}
}

fn done() -> Operation<()> {
    ready(Ok(())).boxed_local()
}

fn extent(begin: i64, end: i64) -> Extent {
    Extent {
        begin: Version(begin),
        end: Version(end),
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Lock {
    Free,
    Taken,
}

struct Feed {
    host: Machine,
    local: Cell<Local>,
    lock: Lock,
    batches: RefCell<VecDeque<Batch>>,
    batch: RefCell<Vec<i64>>,
    popped: Cell<i64>,
}

fn feed(host: &Machine, batches: Vec<Batch>) -> Feed {
    Feed {
        host: host.clone(),
        local: Cell::new(Local {
            emptied: Version(0),
            fetched: Version::NONE,
            durably_fetched: Version::NONE,
            custody: Custody::Kept,
        }),
        lock: Lock::Free,
        batches: RefCell::new(batches.into()),
        batch: RefCell::default(),
        popped: Cell::new(0),
    }
}

impl Copying for Feed {
    type Host = Machine;

    fn host(&self) -> &Machine {
        &self.host
    }
    fn wanted(&self) -> Extent {
        extent(1, 100)
    }
    fn local(&self) -> Local {
        self.local.get()
    }
    fn lock(&self) -> Operation<()> {
        match self.lock {
            Lock::Free => done(),
            Lock::Taken => pending().boxed_local(),
        }
    }
    fn hold_lock(&self) {
        self.host.note("hold");
    }
    fn durably_fetched(&self, version: Version) -> Operation<()> {
        self.host.note(format!("durable {}", version.0));
        done()
    }
    fn report_nothing(&self, start: Version) {
        self.host.note(format!("nothing {}", start.0));
    }
    fn open(&self, start: Version) {
        self.host.note(format!("open {}", start.0));
    }
    fn reached(&self, _: Version) -> Operation<()> {
        done()
    }
    fn budget(&self) -> Budget {
        Budget::Left
    }
    fn budget_changed(&self) -> Operation<()> {
        unreachable!()
    }
    fn next_batch(&self) -> Operation<usize> {
        let next = self.batches.borrow_mut().pop_front();
        let counted = next.map(|next| {
            next.map(|(batch, popped)| {
                self.popped.set(popped);
                let count = batch.len();
                self.batch.replace(batch);
                count
            })
        });
        match counted {
            Some(counted) => ready(counted).boxed_local(),
            None => pending().boxed_local(),
        }
    }
    fn batch_version(&self, index: usize) -> Version {
        Version(self.batch.borrow()[index])
    }
    fn popped(&self) -> Version {
        Version(self.popped.get())
    }
    fn pop(&self) {
        self.host.note("pop");
        self.local.set(Local {
            emptied: Version(self.popped.get() - 1),
            ..self.local.get()
        });
    }
    fn write(&self, index: usize) {
        self.host
            .note(format!("write {}", self.batch.borrow()[index]));
    }
    fn skip(&self, index: usize) {
        self.host
            .note(format!("skip {}", self.batch.borrow()[index]));
    }
    fn clear_written(&self, extent: Extent) {
        self.host
            .note(format!("clear {}..{}", extent.begin.0, extent.end.0));
    }
    fn clear_logged(&self, extent: Extent) {
        self.host
            .note(format!("log clear {}..{}", extent.begin.0, extent.end.0));
    }
    fn count_batch(&self) {
        self.host.note("count");
    }
    fn report_failure(&self, fault: &Fault) {
        self.host.note(format!("failure {}", fault.code.0));
    }
    fn report(&self, _: Version, copied: Copied) {
        self.host.note(format!("copied {}", copied.versions));
    }
}

fn end<T>() -> Result<T, Fault> {
    Err(Fault::genuine(ErrorCode::END_OF_STREAM))
}

#[test]
fn copies_until_the_stream_ends() {
    let host = Machine::default();
    let copied = copy_feed(feed(
        &host,
        vec![Ok((vec![3, 5], 0)), Ok((vec![], 0)), end()],
    ));
    assert_eq!(copied.now_or_never(), Some(Ok(Version(5))));
    assert_eq!(
        host.notes(),
        [
            "hold", "open 1", "write 3", "write 5", "count", "count", "copied 2"
        ]
    );
}

#[test]
fn a_pop_discards_what_was_copied_before_it() {
    let host = Machine::default();
    let copied = copy_feed(feed(
        &host,
        vec![Ok((vec![3, 5], 0)), Ok((vec![7, 12], 9)), end()],
    ));
    assert_eq!(copied.now_or_never(), Some(Ok(Version(12))));
    assert_eq!(
        host.notes()[5..],
        [
            "pop",
            "skip 7",
            "clear 3..6",
            "write 12",
            "count",
            "copied 1"
        ]
    );
}

#[test]
fn a_late_pop_clears_the_popped_part_through_the_log() {
    let host = Machine::default();
    let source = feed(&host, vec![Ok((vec![3, 5, 8], 0)), Ok((vec![], 7)), end()]);
    assert_eq!(copy_feed(source).now_or_never(), Some(Ok(Version(8))));
    assert_eq!(
        host.notes()[6..],
        ["count", "pop", "log clear 3..6", "copied 3"]
    );
}

#[test]
fn a_fetch_that_became_durable_meanwhile_is_not_repeated() {
    let host = Machine::default();
    let source = Feed {
        lock: Lock::Taken,
        ..feed(&host, vec![])
    };
    assert_eq!(copy_feed(source).now_or_never(), Some(Ok(Version::NONE)));
    assert_eq!(host.notes(), ["durable 100"]);
}

#[test]
fn nothing_is_copied_when_everything_was_fetched_or_the_feed_leaves() {
    for (fetched, custody, start) in [(99, Custody::Kept, 100), (4, Custody::Leaving, 5)] {
        let host = Machine::default();
        let source = feed(&host, vec![]);
        source.local.set(Local {
            fetched: Version(fetched),
            custody,
            ..source.local.get()
        });
        assert_eq!(copy_feed(source).now_or_never(), Some(Ok(Version::NONE)));
        assert_eq!(
            host.notes(),
            ["hold".to_owned(), format!("nothing {start}")]
        );
    }
}

#[test]
fn other_errors_are_reported_and_passed_on() {
    let host = Machine::default();
    let copied = copy_feed(feed(&host, vec![Err(Fault::IO)]));
    assert_eq!(copied.now_or_never(), Some(Err(Fault::IO)));
    assert_eq!(host.notes(), ["hold", "open 1", "failure 1510"]);
}

#[test]
fn a_cancelled_copy_is_reported() {
    let host = Machine::default();
    let copied = copy_feed(feed(&host, vec![Ok((vec![3], 0))]));
    assert_eq!(copied.now_or_never(), None);
    assert_eq!(
        host.notes(),
        ["hold", "open 1", "write 3", "count", "failure 1101"]
    );
}

struct Chase {
    host: Machine,
    begin: i64,
    committed: i64,
    cleanups: RefCell<VecDeque<Option<i64>>>,
    copies: RefCell<VecDeque<Result<Version, Fault>>>,
}

impl Pursuit for Chase {
    type Host = Machine;

    fn host(&self) -> &Machine {
        &self.host
    }
    fn wanted(&self) -> Extent {
        extent(self.begin, 100)
    }
    fn announce(&self) {}
    fn cleanup(&self) -> Option<Version> {
        self.cleanups
            .borrow_mut()
            .pop_front()
            .flatten()
            .map(Version)
    }
    fn report_cleanup(&self, _: Version) {}
    fn report_interruption(&self) {
        self.host.note("interrupted");
    }
    fn made_durable(&self, version: Version) -> Operation<()> {
        self.host.note(format!("durable {}", version.0));
        done()
    }
    fn committed(&self) -> Version {
        Version(self.committed)
    }
    fn reached_commit(&self, version: Version) -> Operation<()> {
        self.host.note(format!("committed {}", version.0));
        done()
    }
    fn copy(&self) -> Operation<Version> {
        self.host.note("copy");
        ready(self.copies.borrow_mut().pop_front().unwrap()).boxed_local()
    }
    fn note_fetch(&self) {
        self.host.note("fetched");
    }
    fn destroy(&self) {
        self.host.note("destroy");
    }
}

fn chase(
    begin: i64,
    committed: i64,
    cleanups: Vec<Option<i64>>,
    copies: Vec<Result<Version, Fault>>,
) -> (Option<Result<Version, Fault>>, Vec<String>) {
    let host = Machine::default();
    let outcome = pursue_feed(Chase {
        host: host.clone(),
        begin,
        committed,
        cleanups: RefCell::new(cleanups.into()),
        copies: RefCell::new(copies.into()),
    })
    .now_or_never();
    (outcome, host.notes())
}

#[test]
fn an_unregistered_feed_may_not_be_committed_yet() {
    let (outcome, log) = chase(0, 50, vec![], vec![Err(UNREGISTERED), Ok(Version(9))]);
    assert_eq!(outcome, Some(Ok(Version(9))));
    assert_eq!(log, ["yield", "copy", "committed 100", "copy", "fetched"]);
}

#[test]
fn a_feed_that_stays_unregistered_was_destroyed() {
    let (outcome, log) = chase(0, 50, vec![], vec![Err(UNREGISTERED), Err(UNREGISTERED)]);
    assert_eq!(outcome, Some(Ok(Version::NONE)));
    assert_eq!(log.last().unwrap(), "destroy");
    for (begin, committed) in [(5, 50), (0, 100)] {
        let (_, log) = chase(begin, committed, vec![], vec![Err(UNREGISTERED)]);
        assert_eq!(log, ["yield", "copy", "destroy"]);
    }
}

#[test]
fn waits_for_an_earlier_cleanup() {
    let (outcome, log) = chase(0, 50, vec![Some(20), None], vec![Ok(Version(9))]);
    assert_eq!(outcome, Some(Ok(Version(9))));
    assert_eq!(log, ["yield", "durable 21", "yield", "copy", "fetched"]);
    let (outcome, log) = chase(0, 50, vec![Some(20), Some(120)], vec![]);
    assert_eq!(outcome, Some(Ok(Version::NONE)));
    assert_eq!(log.last().unwrap(), "interrupted");
}

struct Fleet {
    host: Machine,
    selection: Selection,
    removals: RefCell<VecDeque<Removal>>,
    left: RefCell<VecDeque<Result<usize, Fault>>>,
}

impl Dispatch for Fleet {
    type Host = Machine;

    fn host(&self) -> &Machine {
        &self.host
    }
    fn server(&self) -> Server {
        Server::Running
    }
    fn selection(&self) -> Selection {
        self.selection
    }
    fn take_slot(&self) -> Operation<()> {
        done()
    }
    fn hold_slot(&self) {}
    fn start(&self) {
        self.host.note("start");
    }
    fn removal(&self) -> Removal {
        self.removals.borrow_mut().pop_front().unwrap()
    }
    fn next_removal(&self) -> Operation<()> {
        match self.removals.borrow().front() {
            Some(Removal::Absent) => done(),
            _ => pending().boxed_local(),
        }
    }
    fn drop_removed(&self) {
        self.host.note("drop removed");
    }
    fn drop_fetched(&self) -> Result<usize, Fault> {
        self.left.borrow_mut().pop_front().unwrap()
    }
    fn first_fetched(&self) -> Operation<()> {
        self.host.note("wait");
        pending().boxed_local()
    }
    fn forget_feed_removals(&self) {
        self.host.note("forget removals");
    }
}

fn send(
    selection: Selection,
    removals: Vec<Removal>,
    left: Vec<Result<usize, Fault>>,
) -> (Option<Result<(), Fault>>, Vec<String>) {
    let host = Machine::default();
    let outcome = dispatch_feeds(Fleet {
        host: host.clone(),
        selection,
        removals: RefCell::new(removals.into()),
        left: RefCell::new(left.into()),
    })
    .now_or_never();
    (outcome, host.notes())
}

#[test]
fn dispatching_handles_removals_before_fetches() {
    assert_eq!(
        send(Selection::Empty, vec![], vec![]),
        (Some(Ok(())), vec![])
    );
    let (outcome, log) = send(
        Selection::Feeds,
        vec![Removal::Pending, Removal::Absent],
        vec![Ok(0)],
    );
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(log, ["start", "yield", "drop removed"]);
}

#[test]
fn a_failed_or_cancelled_dispatch_forgets_the_removals() {
    let (outcome, log) = send(
        Selection::Feeds,
        vec![Removal::Absent],
        vec![Err(Fault::IO)],
    );
    assert_eq!(outcome, Some(Err(Fault::IO)));
    assert_eq!(log, ["start", "forget removals"]);
    let (outcome, log) = send(Selection::Feeds, vec![Removal::Absent], vec![Ok(1)]);
    assert_eq!(outcome, None);
    assert_eq!(log, ["start", "wait", "forget removals"]);
}

struct Area {
    log: Machine,
    listed: Vec<Listed>,
    known: Option<Known>,
    sighting: Sighting,
    description: Description,
    missing: Vec<Missing>,
}

impl Survey for Area {
    fn version(&self) -> Version {
        Version(50)
    }
    fn reached(&self, version: Version) -> Operation<()> {
        self.log.note(format!("reached {}", version.0));
        done()
    }
    fn announce(&self, _: Version) {}
    fn request(&self, _: Version) -> Operation<()> {
        done()
    }
    fn collect_leaving(&self) {}
    fn drop_destroyed(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn listed(&self, index: usize) -> Option<Listed> {
        self.listed.get(index).copied()
    }
    fn report(&self, _: usize, _: Version) {}
    fn known(&self, _: usize) -> Option<Known> {
        self.known
    }
    fn create(&self, _: usize) {
        self.log.note("create");
    }
    fn sight(&self, _: usize) -> Sighting {
        self.sighting
    }
    fn revive(&self, _: usize, _: Version) {
        self.log.note("revive");
    }
    fn stop(&self, _: usize, version: Version) {
        self.log.note(format!("stop {}", version.0));
    }
    fn empty(&self, _: usize, version: Version) {
        self.log.note(format!("empty {}", version.0));
    }
    fn select(&self, _: usize) {
        self.log.note("select");
    }
    fn describe(&self, _: usize, _: Version) -> Description {
        self.description
    }
    fn record(&self, _: usize) {
        self.log.note("record");
    }
    fn missing(&self, index: usize) -> Option<Missing> {
        self.missing.get(index).copied()
    }
    fn destroy(&self, index: usize) {
        self.log.note(format!("destroy {index}"));
    }
}

fn survey(
    known: Option<(i64, Custody, Existence)>,
    sighting: Sighting,
    emptied: i64,
) -> Vec<String> {
    let log = Machine::default();
    let outcome = survey_feeds(Area {
        log: log.clone(),
        listed: vec![Listed {
            emptied: Version(emptied),
            stopped: Version(80),
            described: Version(30),
        }],
        known: known.map(|(stopped, custody, existence)| Known {
            emptied: Version(10),
            stopped: Version(stopped),
            custody,
            existence,
        }),
        sighting,
        description: Description::Current,
        missing: vec![],
    })
    .now_or_never()
    .unwrap();
    outcome.err().iter().for_each(|_| log.note("violated"));
    log.notes()[1..].to_vec()
}

#[test]
fn a_survey_adopts_and_updates_feeds() {
    use Custody::{Kept, Leaving};
    use Existence::{Alive, Destroyed};
    use Sighting::{Expected, Unexpected};
    assert_eq!(survey(None, Unexpected, 10), ["create", "select", "record"]);
    assert_eq!(survey(Some((80, Kept, Alive)), Unexpected, 10), ["select"]);
    assert_eq!(
        survey(Some((90, Kept, Alive)), Unexpected, 20),
        ["stop 80", "empty 20", "select", "record"]
    );
    assert_eq!(survey(Some((80, Kept, Alive)), Unexpected, 50), ["select"]);
    assert_eq!(
        survey(Some((80, Leaving, Alive)), Expected, 10),
        ["revive", "select", "record"]
    );
    assert!(survey(Some((80, Leaving, Destroyed)), Unexpected, 10).is_empty());
    assert_eq!(
        survey(Some((80, Leaving, Alive)), Unexpected, 10),
        ["violated"]
    );
}

#[test]
fn a_survey_destroys_feeds_that_vanished_since_they_left() {
    let log = Machine::default();
    let missing = |left_at, surveyed_at| Missing {
        left_at: Version(left_at),
        surveyed_at: Version(surveyed_at),
    };
    survey_feeds(Area {
        log: log.clone(),
        listed: vec![],
        known: None,
        sighting: Sighting::Expected,
        description: Description::Current,
        missing: vec![missing(5, 5), missing(5, 6)],
    })
    .now_or_never()
    .unwrap()
    .unwrap();
    assert_eq!(log.notes(), ["reached 51", "destroy 1"]);
}
