use std::{cell::RefCell, collections::VecDeque, ops::Range, rc::Rc};

use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_storage_server::{
    arriving::{Arriving, Surveyor},
    estate::{Deed, Layout, Tenancy},
    moving_in::{MoveId, Mover, Moving, MovingIn, Premises, Record, Registrar},
    moving_updates::{Horizon, Keeping, Loaded, Page, UpdateStore, Updates},
    shard_assignment::Holding,
    shard_fetch::{Held, Occupancy, Phase, Remains, Transfer, clean_up, move_shard},
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, pending, ready},
};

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
        done()
    }
    fn pause_about(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        done()
    }
    fn hand_over(&self, _priority: Priority) -> Operation<()> {
        done()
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

fn done() -> Operation<()> {
    ready(Ok(())).boxed_local()
}

type Outcomes = RefCell<VecDeque<Option<ErrorCode>>>;

fn next(outcomes: &Outcomes) -> Operation<()> {
    match outcomes.borrow_mut().pop_front() {
        None => done(),
        Some(None) => pending().boxed_local(),
        Some(Some(code)) => ready(Err(Fault::genuine(code))).boxed_local(),
    }
}

#[derive(Clone, Default)]
struct Log(Rc<RefCell<Vec<String>>>);

impl Log {
    fn note(&self, entry: impl Into<String>) {
        self.0.borrow_mut().push(entry.into());
    }
}

type Shelf = RefCell<Updates<()>>;
type Checkpoint = &'static str;
type Truckload = Moving<Checkpoint, Store>;

struct Store(Shelf);

impl UpdateStore for Store {
    type Host = Machine;
    type Contents = ();

    fn host(&self) -> &Machine {
        &Machine
    }
    fn updates(&self) -> &Shelf {
        &self.0
    }
    fn severity(&self) -> Severity {
        Severity::Info
    }
    fn keys(&self, _: &Range<Version>) -> KeyRange {
        KeyRange::everything()
    }
    fn read(&self, _: &KeyRange) -> Operation<Loaded<()>> {
        pending().boxed_local()
    }
}

struct Yard(Log);

fn shown(range: &KeyRange) -> String {
    let [begin, end] = [range.begin(), range.end()].map(|key| String::from_utf8_lossy(key));
    format!("{begin}-{end}")
}

impl Surveyor for Yard {
    type Contents = ();

    fn layout(&self) -> Layout {
        Layout::Physical
    }
    fn arrive(&self, range: KeyRange) -> Rc<Arriving<()>> {
        Arriving::begin(range, |_| Eventual::ready(()))
    }
    fn announce(&self, range: &KeyRange, holding: Holding, deed: Deed) {
        let range = shown(range);
        self.0
            .note(format!("announce {range} {holding:?} {}", deed.shard));
    }
    fn offer(&self, range: &KeyRange) {
        self.0.note(format!("offer {}", shown(range)));
    }
}

impl Registrar for Yard {
    type Checkpoint = Checkpoint;
    type Store = Store;

    fn report_cancelled(&self, moving: &Truckload) {
        self.0.note(format!("cancel {:?}", moving.phase()));
    }
    fn log_record(&self, _: &Truckload, phase: Phase) {
        self.0.note(format!("record {phase:?}"));
    }
}

type Ground = Premises<Machine, (), Checkpoint, Store>;

struct Truck {
    yard: Yard,
    moving: Rc<Truckload>,
    ground: Rc<Ground>,
    fetches: Outcomes,
    restores: Outcomes,
    turns: Outcomes,
    lost: RefCell<Option<KeyRange>>,
}

impl Truck {
    fn note(&self, entry: impl Into<String>) {
        self.yard.0.note(entry);
    }
}

impl Transfer for Truck {
    type Host = Machine;
    type Arrival = ();
    type Checkpoint = Checkpoint;
    type Store = Store;
    type Surveyor = Yard;

    fn host(&self) -> &Machine {
        &Machine
    }
    fn moving(&self) -> &Truckload {
        &self.moving
    }
    fn premises(&self) -> &Ground {
        &self.ground
    }
    fn surveyor(&self) -> &Yard {
        &self.yard
    }
    fn persist(&self) {
        self.note(format!("{:?}", self.moving.phase()));
    }
    fn made_durable(&self, version: Version) -> Operation<()> {
        self.note(format!("durable {}", version.0));
        let lost = self.lost.take();
        lost.into_iter().for_each(|range| reassign(self, range));
        done()
    }
    fn open_log(&self) -> Version {
        Version(30)
    }
    fn report_begin(&self) {}
    fn ready(&self) -> Operation<()> {
        done()
    }
    fn take_slot(&self) -> Operation<()> {
        done()
    }
    fn hold_slot(&self) {}
    fn report_phase(&self) {}
    fn report_failure(&self, _fault: &Fault) {
        self.note("failure");
    }
    fn clean_up(&self) {
        self.note("clean up");
    }
    fn finish(&self) -> Result<(), Fault> {
        self.note("finish");
        Ok(())
    }
    fn report_search(&self) {}
    fn forget_locations(&self) {}
    fn find_checkpoints(&self) -> Operation<()> {
        done()
    }
    fn fetch_checkpoints(&self) -> Operation<()> {
        next(&self.fetches)
    }
    fn report_fetch_failure(&self, _fault: &Fault, attempt: u32) {
        self.note(format!("fetch failure {attempt}"));
    }
    fn retry_delay(&self) -> f64 {
        0.0
    }
    fn report_falling_back(&self, version: Version) {
        self.note(format!("fall back {}", version.0));
    }
    fn fetch_instead(&self, range: &KeyRange, version: Version) -> Result<(), Fault> {
        self.note(format!("fetch {} at {}", shown(range), version.0));
        Ok(())
    }
    fn report_changed(&self, held: &Held<Self>) {
        self.note(format!("changed {}", shown(&held.range)));
    }
    fn report_checkpoints(&self, _elapsed: f64) {}
    fn take_checkpoints(&self) -> Vec<Checkpoint> {
        vec!["fetched"]
    }
    fn report_fetched(&self) {}
    fn report_ingestion(&self) {}
    fn restore(&self) -> Operation<()> {
        next(&self.restores)
    }
    fn report_ingest_failure(&self, _fault: &Fault) {
        self.note("ingest failure");
    }
    fn report_restored(&self) {}
    fn adopt_data(&self) -> Result<(), Fault> {
        assert!(!self.moving.is_copied());
        Ok(())
    }
    fn report_ingested(&self, _elapsed: f64) {
        assert!(self.moving.is_copied());
    }
    fn report_updating(&self) {}
    fn turn_in_update(&self) -> Operation<()> {
        next(&self.turns)
    }
    fn open_version(&self) -> Result<Version, Fault> {
        Ok(Version(20))
    }
    fn horizon(&self) -> Horizon {
        Horizon {
            latest: Version(19),
            durable: Version(0),
        }
    }
    fn batch_limit(&self) -> usize {
        10
    }
    fn report_batch(&self, version: Version, batch: &[Page<()>]) {
        self.note(format!("batch of {} at {}", batch.len(), version.0));
    }
    fn inject(&self, _version: Version, update: Page<()>) {
        self.note(format!("inject {}", update.version.0));
    }
    fn log_readable(&self, range: &KeyRange, deed: Deed) -> Result<(), Fault> {
        self.note(format!("log {} {}", shown(range), deed.shard));
        Ok(())
    }
    fn report_progress(&self) {
        self.note(format!("progress {}", self.moving.record().watermark.0));
    }
    fn reached(&self, version: Version) -> Operation<()> {
        self.note(format!("reach {}", version.0));
        done()
    }
    fn report_updated(&self, _elapsed: f64) {}
    fn report_replaced(&self, held: &Held<Self>) {
        self.note(format!("replaced {}", shown(&held.range)));
    }
    fn finish_opening(&self) -> Result<(), Fault> {
        self.note("opened");
        Ok(())
    }
    fn report_update_failure(&self, _fault: &Fault) {
        self.note("update failure");
    }
}

type Told = (Option<Result<(), ErrorCode>>, Vec<String>);

fn range(begin: &'static str, end: &'static str) -> KeyRange {
    KeyRange::new(begin.into(), end.into()).unwrap()
}

fn deed() -> Deed {
    Deed {
        shard: 7,
        desired: 7,
        version: Version(3),
    }
}

fn loaded(phase: Phase) -> (Rc<Ground>, Mover<Checkpoint, Store>) {
    let mut updates = Updates::since(Version(4), Keeping::InMemory);
    [5, 6, 7].into_iter().for_each(|version| {
        updates.admit(Version(version), || ());
        updates.grow(10);
    });
    let record = Record {
        phase,
        ..Record::new(MoveId([1, 2]), [7, 0], Version(4))
    };
    let moving = Moving::new(record, Store(RefCell::new(updates)), 0.0);
    let ground = Rc::new(Ground::new(Machine));
    let mover = MovingIn::begin(moving, |_| Eventual::ready(()));
    for range in [range("e", "g"), range("a", "c")] {
        mover.moving().admit(&range).unwrap();
        let tenancy = Tenancy::MovingIn(mover.clone());
        ground
            .place(Layout::Physical, range, tenancy, deed())
            .unwrap();
    }
    (ground, mover)
}

fn moved(phase: Phase, change: impl Fn(&Truck)) -> Told {
    let (ground, mover) = loaded(phase);
    let log = Log::default();
    let truck = Truck {
        yard: Yard(log.clone()),
        moving: mover.moving().clone(),
        ground,
        fetches: RefCell::default(),
        restores: RefCell::default(),
        turns: RefCell::default(),
        lost: RefCell::default(),
    };
    change(&truck);
    let outcome = move_shard(truck).now_or_never();
    (
        outcome.map(|outcome| outcome.map_err(|fault| fault.code)),
        log.0.take(),
    )
}

fn fetching(outcomes: &[Option<ErrorCode>]) -> Told {
    moved(Phase::Fetching, |truck| {
        truck.fetches.borrow_mut().extend(outcomes);
    })
}

const UPDATES: [&str; 12] = [
    "ApplyingUpdates",
    "batch of 2 at 20",
    "inject 5",
    "inject 6",
    "record ApplyingUpdates",
    "progress 6",
    "reach 21",
    "batch of 1 at 20",
    "inject 7",
    "record Complete",
    "log a-c 7",
    "log e-g 7",
];

const OPENING: [&str; 8] = [
    "durable 31",
    "announce a-c Readable 7",
    "offer a-c",
    "announce e-g Readable 7",
    "offer e-g",
    "opened",
    "clean up",
    "finish",
];

fn joined(parts: &[&[&str]]) -> Vec<String> {
    parts.concat().into_iter().map(String::from).collect()
}

#[test]
fn a_shard_passes_every_phase_once() {
    assert_eq!(
        fetching(&[]),
        (Some(Ok(())), joined(&[&["Ingesting"], &UPDATES, &OPENING]))
    );
}

#[test]
fn a_moved_shard_is_open_and_readable() {
    let (ground, mover) = loaded(Phase::ApplyingUpdates);
    let moving = mover.moving().clone();
    let truck = Truck {
        yard: Yard(Log::default()),
        moving: moving.clone(),
        ground: ground.clone(),
        fetches: RefCell::default(),
        restores: RefCell::default(),
        turns: RefCell::default(),
        lost: RefCell::default(),
    };
    assert_eq!(move_shard(truck).now_or_never(), Some(Ok(())));
    assert_eq!(moving.phase(), Phase::Complete);
    assert_eq!(moving.record().watermark, Version(7));
    assert_eq!(moving.opened().now_or_never(), Some(Ok(())));
    assert!(ground.is_readable(&range("a", "c")) && ground.is_readable(&range("e", "g")));
    assert_eq!(ground.at(&"b".into()).unwrap().shard.deed, deed());
}

#[test]
fn a_failed_fetch_is_repeated() {
    let retry = Some(ErrorCode::IO_ERROR);
    let failures = ["fetch failure 1", "fetch failure 2", "Ingesting"];
    assert_eq!(
        fetching(&[retry, retry]),
        (Some(Ok(())), joined(&[&failures, &UPDATES, &OPENING]))
    );
}

const FALL_BACK: [&str; 7] = [
    "fall back 30",
    "cancel Fetching",
    "record Cancelled",
    "fetch a-c at 29",
    "fetch e-g at 29",
    "durable 31",
    "clean up",
];

#[test]
fn a_missing_checkpoint_falls_back_to_fetching_keys() {
    assert_eq!(
        fetching(&[Some(ErrorCode::CHECKPOINT_NOT_FOUND)]),
        (
            Some(Ok(())),
            joined(&[&["fetch failure 1"], &FALL_BACK, &["finish"]])
        )
    );
    let (outcome, log) = fetching(&[Some(ErrorCode::IO_ERROR); 11]);
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(log[10], "fetch failure 11");
    assert_eq!(log[11..], joined(&[&FALL_BACK, &["finish"]]));
}

fn reassign(truck: &Truck, range: KeyRange) {
    let placed = truck
        .ground
        .place(Layout::Physical, range, Tenancy::Unassigned, deed());
    assert_eq!(placed, Ok(()));
}

#[test]
fn a_range_given_away_is_not_fetched_instead() {
    let (outcome, log) = moved(Phase::Fetching, |truck| {
        let missing = Some(ErrorCode::CHECKPOINT_NOT_FOUND);
        truck.fetches.borrow_mut().push_back(missing);
        reassign(truck, range("a", "c"));
    });
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(log[4..6], ["changed a-c", "fetch e-g at 29"]);
}

#[test]
fn a_range_given_away_is_never_opened() {
    let (outcome, log) = moved(Phase::ApplyingUpdates, |truck| {
        truck.lost.replace(Some(range("e", "g")));
    });
    assert_eq!(outcome, Some(Err(ErrorCode::OPERATION_CANCELLED)));
    let last = [
        "announce a-c Readable 7",
        "offer a-c",
        "replaced e-g",
        "update failure",
        "failure",
    ];
    assert_eq!(log[log.len() - 5..], last);
}

#[test]
fn an_unreadable_checkpoint_is_fetched_again() {
    let restoring = |code| {
        moved(Phase::Ingesting, |truck| {
            truck.restores.borrow_mut().push_back(Some(code));
        })
    };
    let again = ["ingest failure", "Fetching", "Ingesting"];
    assert_eq!(
        restoring(ErrorCode::FAILED_TO_RESTORE_CHECKPOINT),
        (Some(Ok(())), joined(&[&again, &UPDATES, &OPENING]))
    );
    assert_eq!(
        restoring(ErrorCode::IO_ERROR),
        (
            Some(Err(ErrorCode::IO_ERROR)),
            joined(&[&["ingest failure", "failure"]])
        )
    );
}

#[test]
fn a_cancelled_move_reports_the_step_it_was_in() {
    assert_eq!(
        fetching(&[None]),
        (None, joined(&[&["fetch failure 1", "failure"]]))
    );
    let restoring = moved(Phase::Ingesting, |truck| {
        truck.restores.borrow_mut().push_back(None);
    });
    assert_eq!(restoring, (None, joined(&[&["ingest failure", "failure"]])));
    let updating = moved(Phase::ApplyingUpdates, |truck| {
        truck.turns.borrow_mut().push_back(None);
    });
    assert_eq!(updating, (None, joined(&[&["update failure", "failure"]])));
}

struct Ruins {
    log: Log,
    occupancy: Occupancy,
}

impl Remains for Ruins {
    fn report(&self) {}
    fn made_durable(&self, version: Version) -> Operation<()> {
        self.log.note(format!("durable {}", version.0));
        done()
    }
    fn version(&self) -> Version {
        Version(5)
    }
    fn clear_updates(&self) -> Version {
        self.log.note("updates");
        Version(8)
    }
    fn occupancy(&self) -> Occupancy {
        self.occupancy
    }
    fn clear_record(&self) {
        self.log.note("record");
    }
    fn forget(&self) {
        self.log.note("forget");
    }
}

#[test]
fn a_shard_still_in_use_keeps_its_record() {
    let cleaned = |occupancy| {
        let log = Log::default();
        let ruins = Ruins {
            log: log.clone(),
            occupancy,
        };
        assert_eq!(clean_up(ruins).now_or_never(), Some(Ok(())));
        log.0.take()
    };
    assert_eq!(
        cleaned(Occupancy::Vacant),
        ["durable 5", "updates", "record", "durable 9", "forget"]
    );
    assert_eq!(
        cleaned(Occupancy::Held),
        ["durable 5", "updates", "durable 9"]
    );
}
