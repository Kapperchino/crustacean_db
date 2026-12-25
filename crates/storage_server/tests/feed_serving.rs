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
    feed_copy::{Custody, Extent},
    feed_read::{
        Answer, Ciphers, Completeness, Mode, Place, Popped, Query, Reading, Recorded, Relevance,
        Row, Scrutiny, Snapshot, Stamp, read_feed,
    },
    feed_requests::{
        Described, Overlap, Poppable, Popping, VersionUpdate, Watch, list_overlapping, pop_feed,
        update_version, watch_moves,
    },
    feed_stream::{Admission, Progress, Subscription, stream_feed},
    feed_survey::Existence,
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, pending, ready},
};

type Verdict = Result<(Completeness, Mode), Fault>;

#[derive(Clone, Default)]
struct Machine(Rc<RefCell<Vec<String>>>);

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
        done()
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

fn stamp(version: i64) -> Stamp {
    Stamp {
        version: Version(version),
        known_committed: Version(version - 1),
    }
}

#[derive(Clone)]
struct Shelf {
    host: Machine,
    query: Query,
    latest: i64,
    emptied: i64,
    stored: i64,
    memory: Vec<(i64, Relevance)>,
    disk: Vec<(i64, Relevance)>,
    scrutiny: Scrutiny,
    forced: bool,
    recent: Rc<RefCell<Vec<i64>>>,
    answer: Rc<RefCell<Vec<i64>>>,
}

fn kept(versions: &[i64]) -> Vec<(i64, Relevance)> {
    versions
        .iter()
        .map(|&version| (version, Relevance::Kept))
        .collect()
}

fn filtered(versions: &[i64]) -> Vec<(i64, Relevance)> {
    versions
        .iter()
        .map(|&version| (version, Relevance::Filtered))
        .collect()
}

impl Default for Shelf {
    fn default() -> Self {
        Self {
            host: Machine::default(),
            query: Query {
                extent: Extent {
                    begin: Version(10),
                    end: Version(100),
                },
                place: Place::Behind,
                mode: Mode::Normal,
                popped: Popped::Refused,
                limit: 100,
            },
            latest: 50,
            emptied: 0,
            stored: -1,
            memory: vec![],
            disk: vec![],
            scrutiny: Scrutiny::On,
            forced: false,
            recent: Rc::default(),
            answer: Rc::default(),
        }
    }
}

impl Reading for Shelf {
    type Host = Machine;

    fn host(&self) -> &Machine {
        &self.host
    }
    fn query(&self) -> Query {
        self.query
    }
    fn version(&self) -> Version {
        Version(self.latest)
    }
    fn reached(&self, _: Version) -> Operation<()> {
        done()
    }
    fn check(&self) -> Result<Custody, Fault> {
        Ok(Custody::Kept)
    }
    fn snapshot(&self) -> Snapshot {
        Snapshot {
            latest: stamp(self.latest),
            emptied: Version(self.emptied),
            stored: Version(self.stored),
            fetched: Version::NONE,
            durably_fetched: Version(self.stored),
            durable: Version(self.stored),
        }
    }
    fn scrutiny(&self) -> Scrutiny {
        self.scrutiny
    }
    fn first_recorded(&self) -> usize {
        0
    }
    fn recorded(&self, index: usize) -> Option<Recorded> {
        self.memory.get(index).map(|&(version, _)| Recorded {
            version: Version(version),
            bytes: 40,
        })
    }
    fn remember(&self, index: usize) -> Stamp {
        let (version, relevance) = self.memory[index];
        if let Relevance::Kept = relevance {
            self.recent.borrow_mut().push(version);
        }
        stamp(version)
    }
    fn remembered(&self, index: usize) -> Option<Version> {
        self.recent.borrow().get(index).copied().map(Version)
    }
    fn durably_fetched(&self, _: Version) -> Operation<()> {
        done()
    }
    fn lock(&self) -> Operation<()> {
        done()
    }
    fn read_disk(&self, _: Extent) -> Operation<()> {
        self.host.note("disk");
        done()
    }
    fn count_disk_read(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn decode(&self) -> Result<Ciphers, Fault> {
        Ok(Ciphers::Present)
    }
    fn fetch_ciphers(&self) -> Operation<()> {
        unreachable!()
    }
    fn rows(&self) -> usize {
        self.disk.len()
    }
    fn row_version(&self, index: usize) -> Version {
        Version(self.disk[index].0)
    }
    fn answer_row(&self, index: usize) -> Row {
        let (version, relevance) = self.disk[index];
        if let Relevance::Kept = relevance {
            self.answer.borrow_mut().push(version);
        }
        Row {
            stamp: stamp(version),
            bytes: 40,
            relevance,
        }
    }
    fn emptied(&self) -> Version {
        Version(self.emptied)
    }
    fn is_forced_to_catch_up(&self) -> bool {
        self.forced
    }
    fn answered(&self) -> Option<Version> {
        self.answer.borrow().last().copied().map(Version)
    }
    fn answer_remembered(&self, from: usize) {
        self.answer
            .borrow_mut()
            .extend_from_slice(&self.recent.borrow()[from..]);
    }
    fn answer_nothing_new(&self, stamp: Stamp) {
        self.host.note(format!("nothing until {}", stamp.version.0));
        self.answer.borrow_mut().push(stamp.version.0);
    }
    fn report_popped(&self) {
        self.host.note("popped");
    }
    fn finish(&self) {}
}

fn read(shelf: Shelf) -> (Verdict, Vec<i64>, Vec<String>) {
    let (answer, host) = (shelf.answer.clone(), shelf.host.clone());
    let outcome = read_feed(shelf).now_or_never().unwrap();
    let outcome = outcome.map(|Answer { completeness, mode }| (completeness, mode));
    let answer = answer.borrow().clone();
    (outcome, answer, host.notes())
}

fn shelf_with(mode: Mode) -> Shelf {
    let shelf = Shelf::default();
    Shelf {
        query: Query {
            mode,
            ..shelf.query
        },
        ..shelf
    }
}

#[test]
fn memory_alone_answers_a_recent_query() {
    let (outcome, answer, log) = read(Shelf {
        memory: kept(&[20, 30]),
        ..Shelf::default()
    });
    assert_eq!(outcome, Ok((Completeness::Complete, Mode::Normal)));
    assert_eq!(answer, [20, 30, 50]);
    assert_eq!(log, ["nothing until 50"]);
}

#[test]
fn a_full_answer_from_memory_is_partial() {
    let (outcome, answer, _) = read(Shelf {
        memory: [kept(&[20]), filtered(&[30, 35]), kept(&[40])].concat(),
        ..Shelf::default()
    });
    assert_eq!(outcome, Ok((Completeness::Partial, Mode::Normal)));
    assert_eq!(answer, [20, 35]);
}

#[test]
fn disk_comes_before_memory_without_repeating_versions() {
    let (outcome, answer, _) = read(Shelf {
        stored: 20,
        disk: kept(&[12, 20]),
        memory: kept(&[20, 30]),
        ..Shelf::default()
    });
    assert_eq!(outcome, Ok((Completeness::Complete, Mode::Normal)));
    assert_eq!(answer, [12, 20, 30, 50]);
}

#[test]
fn a_full_disk_read_far_behind_memory_switches_to_catching_up() {
    let shelf = Shelf {
        stored: 40,
        disk: kept(&[12, 14, 16]),
        memory: kept(&[41, 42]),
        ..shelf_with(Mode::Starting)
    };
    let (outcome, answer, _) = read(shelf);
    assert_eq!(outcome, Ok((Completeness::Partial, Mode::CatchingUp)));
    assert_eq!(answer, [12, 14, 16]);
}

#[test]
fn catching_up_remembers_a_single_version() {
    let (outcome, answer, _) = read(Shelf {
        stored: 40,
        disk: kept(&[12]),
        memory: kept(&[41, 42]),
        ..shelf_with(Mode::CatchingUp)
    });
    assert_eq!(outcome, Ok((Completeness::Partial, Mode::Normal)));
    assert_eq!(answer, [12, 41]);
}

#[test]
fn only_a_starting_query_can_be_forced_to_catch_up() {
    for (mode, expected) in [
        (Mode::Starting, Mode::CatchingUp),
        (Mode::CatchingUp, Mode::Normal),
        (Mode::Normal, Mode::Normal),
    ] {
        let (outcome, _, _) = read(Shelf {
            stored: 40,
            forced: true,
            ..shelf_with(mode)
        });
        assert_eq!(outcome.unwrap().1, expected);
    }
}

#[test]
fn filtered_disk_rows_still_move_the_reader_forward() {
    let (outcome, answer, _) = read(Shelf {
        stored: 40,
        disk: filtered(&[12, 14, 16]),
        scrutiny: Scrutiny::Off,
        ..Shelf::default()
    });
    assert_eq!(outcome.unwrap().0, Completeness::Partial);
    assert_eq!(answer, [16]);
}

#[test]
fn a_version_missing_on_disk_is_a_violation() {
    let gap = Shelf {
        stored: 40,
        disk: kept(&[20]),
        memory: kept(&[15, 20]),
        ..Shelf::default()
    };
    assert_eq!(read(gap.clone()).0, Err(Fault::INTERNAL));
    let unchecked = Shelf {
        scrutiny: Scrutiny::Off,
        recent: Rc::default(),
        answer: Rc::default(),
        ..gap
    };
    assert!(read(unchecked).0.is_ok());
}

struct Room {
    host: Machine,
    admission: Admission,
    room: Progress,
    reads: RefCell<VecDeque<(i64, Completeness)>>,
    answered: Cell<i64>,
    custody: Cell<Option<Custody>>,
    greeted: Result<(), Fault>,
    sent: Result<(), Fault>,
}

impl Subscription for Room {
    type Host = Machine;

    fn host(&self) -> &Machine {
        &self.host
    }
    fn extent(&self) -> Extent {
        Extent {
            begin: Version(10),
            end: Version(31),
        }
    }
    fn popped(&self) -> Popped {
        Popped::Refused
    }
    fn count(&self) {}
    fn admission(&self) -> Admission {
        self.admission
    }
    fn refuse(&self) {
        self.host.note("refuse");
    }
    fn open(&self) {
        self.host.note("open");
    }
    fn close(&self) {
        self.host.note("close");
    }
    fn available(&self, _: Version) -> Operation<()> {
        done()
    }
    fn find(&self) -> Option<Custody> {
        self.custody.get()
    }
    fn custody(&self) -> Custody {
        self.custody.get().unwrap()
    }
    fn watch_end(&self) {}
    fn greet(&self, version: Version) -> Result<(), Fault> {
        self.host.note(format!("greet {}", version.0));
        self.greeted
    }
    fn ask_room(&self) -> Progress {
        self.room
    }
    fn has_room(&self) -> Operation<()> {
        done()
    }
    fn start_reading(&self, _: Version, _: Place) -> Progress {
        Progress::Ready
    }
    fn finish_reading(&self) -> Operation<Completeness> {
        let next = self.reads.borrow_mut().pop_front();
        match next {
            Some((version, completeness)) => {
                self.answered.set(version);
                ready(Ok(completeness)).boxed_local()
            }
            None => pending().boxed_local(),
        }
    }
    fn answered(&self) -> Version {
        Version(self.answered.get())
    }
    fn version(&self) -> Version {
        Version(50)
    }
    fn previous_version(&self) -> Version {
        Version(40)
    }
    fn register(&self, version: Version) {
        self.host.note(format!("register {}", version.0));
    }
    fn unregister(&self) {
        self.host.note("unregister");
    }
    fn slowest(&self, version: Version) -> Version {
        version
    }
    fn send(&self, begin: Version, place: Place, slowest: Version) -> Result<(), Fault> {
        self.host
            .note(format!("send {} {place:?} {}", begin.0, slowest.0));
        self.sent
    }
    fn triggered(&self) -> Operation<()> {
        done()
    }
    fn ended(&self) -> Operation<()> {
        unreachable!()
    }
    fn fail(&self, code: ErrorCode) {
        self.host.note(format!("fail {}", code.0));
    }
    fn drop_idle_client(&self) {
        self.host.note("drop idle");
    }
    fn reply_error(&self, fault: &Fault) -> Result<(), Fault> {
        self.host.note(format!("error {}", fault.code.0));
        Ok(())
    }
}

fn subscribe(change: impl FnOnce(&mut Room)) -> Vec<String> {
    let host = Machine::default();
    let mut room = Room {
        host: host.clone(),
        admission: Admission::Granted,
        room: Progress::Ready,
        reads: RefCell::default(),
        answered: Cell::new(0),
        custody: Cell::new(Some(Custody::Kept)),
        greeted: Ok(()),
        sent: Ok(()),
    };
    change(&mut room);
    stream_feed(room)
        .now_or_never()
        .into_iter()
        .for_each(|outcome| outcome.unwrap());
    host.notes()
}

#[test]
fn a_stream_answers_until_its_end() {
    use Completeness::{Complete, Partial};
    let log = subscribe(|room| {
        room.reads = RefCell::new([(20, Partial), (25, Complete), (30, Complete)].into());
    });
    assert_eq!(
        log,
        [
            "open",
            "greet 9",
            "send 21 Behind 40",
            "send 26 Latest 40",
            "send 31 Latest 40",
            "close",
            "fail 1"
        ]
    );
}

#[test]
fn a_client_that_left_ends_its_stream_quietly() {
    let left = Err(Fault::genuine(ErrorCode::OPERATION_OBSOLETE));
    assert_eq!(
        subscribe(|room| room.greeted = left),
        ["open", "greet 9", "close", "drop idle"]
    );
    let log = subscribe(|room| {
        room.sent = left;
        room.reads = RefCell::new([(20, Completeness::Partial)].into());
    });
    assert_eq!(
        log,
        ["open", "greet 9", "send 21 Behind 40", "close", "drop idle"]
    );
}

#[test]
fn a_blocked_client_at_the_latest_version_is_registered() {
    use Completeness::{Complete, Partial};
    let log = subscribe(|room| {
        room.room = Progress::Blocked;
        room.reads = RefCell::new([(20, Complete), (22, Partial), (24, Complete)].into());
    });
    assert_eq!(
        log[2..],
        [
            "send 21 Latest 40",
            "register 40",
            "register 22",
            "send 23 Latest 50",
            "unregister",
            "send 25 Latest 50",
            "register 40",
            "close",
            "unregister",
            "drop idle"
        ]
    );
}

#[test]
fn unknown_and_unwelcome_streams_are_refused() {
    let log = subscribe(|room| room.admission = Admission::Refused);
    assert_eq!(log, ["refuse"]);
    for custody in [None, Some(Custody::Leaving)] {
        let log = subscribe(|room| room.custody = Cell::new(custody));
        assert_eq!(
            log,
            ["open", "fail 1059", "close", "drop idle", "error 1059"]
        );
    }
}

struct Region {
    host: Machine,
    feeds: Vec<Described>,
}

impl Overlap for Region {
    type Host = Machine;

    fn host(&self) -> &Machine {
        &self.host
    }
    fn wanted(&self) -> Version {
        Version(30)
    }
    fn available(&self, _: Version) -> Operation<()> {
        done()
    }
    fn check(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn feed(&self, index: usize) -> Option<Described> {
        self.feeds.get(index).copied()
    }
    fn list(&self, index: usize, stopped: Version) {
        self.host.note(format!("list {index} {}", stopped.0));
    }
    fn prepare(&self) {}
    fn safe(&self) -> Version {
        Version(10)
    }
    fn made_safe(&self, version: Version) -> Operation<()> {
        self.host.note(format!("safe {}", version.0));
        done()
    }
    fn send(&self) {
        self.host.note("send");
    }
    fn reply_error(&self, _: &Fault) -> Result<(), Fault> {
        unreachable!()
    }
}

fn list(created: i64, stopped: i64, custody: Custody, existence: Existence) -> Vec<String> {
    let host = Machine::default();
    list_overlapping(Region {
        host: host.clone(),
        feeds: vec![Described {
            created: Version(created),
            stopped: Version(stopped),
            described: Version(25),
            custody,
            existence,
        }],
    })
    .now_or_never()
    .unwrap()
    .unwrap();
    host.notes()
}

#[test]
fn overlapping_feeds_are_listed_once_they_cannot_be_rolled_back() {
    let last = i64::MAX;
    let unstopped = format!("list 0 {last}");
    assert_eq!(
        list(5, 20, Custody::Kept, Existence::Alive),
        ["list 0 20", "safe 20", "send"]
    );
    assert_eq!(
        list(5, 30, Custody::Kept, Existence::Alive),
        [unstopped.as_str(), "send"]
    );
    assert_eq!(
        list(15, last, Custody::Kept, Existence::Alive),
        [unstopped.as_str(), "safe 15", "send"]
    );
    assert_eq!(
        list(5, last, Custody::Leaving, Existence::Destroyed),
        ["safe 25", "send"]
    );
    assert_eq!(list(5, last, Custody::Leaving, Existence::Alive), ["send"]);
}

struct Guarded {
    host: Machine,
    found: bool,
    moves: bool,
}

impl Watch for Guarded {
    fn start(&self) -> bool {
        self.found
    }
    fn moved(&self) -> Operation<()> {
        match self.moves {
            true => done(),
            false => pending().boxed_local(),
        }
    }
    fn stop(&self) {
        self.host.note("stop");
    }
    fn fail(&self, code: ErrorCode) {
        self.host.note(format!("fail {}", code.0));
    }
}

#[test]
fn a_moved_feed_ends_its_streams() {
    for (found, moves, expected) in [
        (false, false, "fail 1059"),
        (true, true, "fail 1001"),
        (true, false, "stop"),
    ] {
        let host = Machine::default();
        let _ = watch_moves(Guarded {
            host: host.clone(),
            found,
            moves,
        })
        .now_or_never();
        assert_eq!(host.notes(), [expected]);
    }
}

struct Pop {
    host: Machine,
    custody: Custody,
    feed: Option<Poppable>,
    durable: Progress,
}

impl Popping for Pop {
    type Host = Machine;

    fn host(&self) -> &Machine {
        &self.host
    }
    fn version(&self) -> Version {
        Version(30)
    }
    fn reached(&self, version: Version) -> Operation<()> {
        self.host.note(format!("reach {}", version.0));
        done()
    }
    fn check(&self) -> Result<(), Fault> {
        match self.custody {
            Custody::Kept => Ok(()),
            Custody::Leaving => Err(Fault::genuine(ErrorCode::WRONG_SHARD_SERVER)),
        }
    }
    fn feed(&self) -> Option<Poppable> {
        self.feed
    }
    fn report(&self) {
        self.host.note("report");
    }
    fn pop(&self) {
        self.host.note("pop");
    }
    fn record(&self) -> Version {
        self.host.note("record");
        Version(50)
    }
    fn clear_stored(&self) {
        self.host.note("clear");
    }
    fn forget_stored(&self) {
        self.host.note("forget");
    }
    fn made_durable(&self, version: Version) -> Operation<()> {
        self.host.note(format!("durable {}", version.0));
        match self.durable {
            Progress::Ready => done(),
            Progress::Blocked => pending().boxed_local(),
        }
    }
    fn send(&self) {
        self.host.note("send");
    }
    fn fail(&self, fault: &Fault) {
        self.host.note(format!("fail {}", fault.code.0));
    }
}

fn pop(change: impl FnOnce(&mut Pop)) -> (Option<Result<(), Fault>>, Vec<String>) {
    let host = Machine::default();
    let mut request = Pop {
        host: host.clone(),
        custody: Custody::Kept,
        feed: Some(Poppable {
            emptied: Version(20),
            stored: Version::NONE,
            existence: Existence::Alive,
        }),
        durable: Progress::Ready,
    };
    change(&mut request);
    let outcome = pop_feed(request).now_or_never();
    (outcome, host.notes())
}

fn popped(emptied: i64, stored: i64, existence: Existence) -> Vec<String> {
    let (outcome, log) = pop(|request| {
        request.feed = Some(Poppable {
            emptied: Version(emptied),
            stored: Version(stored),
            existence,
        });
    });
    assert_eq!(outcome, Some(Ok(())));
    log
}

#[test]
fn a_missing_or_moved_feed_cannot_be_popped() {
    let (outcome, log) = pop(|request| request.feed = None);
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(log, ["reach 30", "fail 1059"]);
    let (outcome, log) = pop(|request| request.custody = Custody::Leaving);
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(log, ["reach 30", "fail 1001"]);
    let (_, log) = pop(|request| {
        request.custody = Custody::Leaving;
        request.feed = None;
    });
    assert_eq!(log, ["reach 30", "fail 1001"]);
}

#[test]
fn a_pop_at_or_below_the_emptied_version_changes_nothing() {
    for emptied in [29, 30, 45] {
        assert_eq!(
            popped(emptied, 10, Existence::Alive),
            ["reach 30", "report", "send"]
        );
    }
}

#[test]
fn a_pop_above_the_emptied_version_is_made_durable() {
    let start = ["reach 30", "report", "pop", "record"];
    let end = ["durable 50", "send"];
    for (stored, storage) in [
        (-1, vec![]),
        (29, vec!["clear", "forget"]),
        (30, vec!["clear"]),
        (40, vec!["clear"]),
    ] {
        assert_eq!(
            popped(28, stored, Existence::Alive),
            [start.as_slice(), &storage, &end].concat()
        );
    }
}

#[test]
fn a_destroyed_feed_is_popped_in_memory_only() {
    assert_eq!(
        popped(20, 25, Existence::Destroyed),
        ["reach 30", "report", "pop", "send"]
    );
}

#[test]
fn a_pop_is_answered_only_once_it_is_durable() {
    let (outcome, log) = pop(|request| request.durable = Progress::Blocked);
    assert_eq!(outcome, None);
    assert_eq!(log.last().unwrap(), "durable 50");
}

struct Update {
    host: Machine,
    progress: Progress,
}

impl VersionUpdate for Update {
    type Host = Machine;

    fn host(&self) -> &Machine {
        &self.host
    }
    fn count(&self) {
        self.host.note("count");
    }
    fn reached(&self) -> Operation<()> {
        self.host.note("reach");
        match self.progress {
            Progress::Ready => done(),
            Progress::Blocked => pending().boxed_local(),
        }
    }
    fn send(&self) {
        self.host.note("send");
    }
}

#[test]
fn a_version_update_waits_for_its_version() {
    for (progress, outcome, expected) in [
        (
            Progress::Ready,
            Some(Ok(())),
            vec!["count", "reach", "send"],
        ),
        (Progress::Blocked, None, vec!["count", "reach"]),
    ] {
        let host = Machine::default();
        let update = update_version(Update {
            host: host.clone(),
            progress,
        });
        assert_eq!(update.now_or_never(), outcome);
        assert_eq!(host.notes(), expected);
    }
}
