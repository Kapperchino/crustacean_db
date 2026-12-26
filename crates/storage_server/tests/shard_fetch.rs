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
use crustacean_storage_server::shard_fetch::{
    Occupancy, Phase, Remains, Transfer, Updates, clean_up, move_shard,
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

struct Truck {
    log: Log,
    phase: Cell<Phase>,
    fetches: Outcomes,
    restores: Outcomes,
    turns: Outcomes,
    batches: Cell<u32>,
}

impl Transfer for Truck {
    type Host = Machine;
    fn host(&self) -> &Machine {
        &Machine
    }
    fn phase(&self) -> Phase {
        self.phase.get()
    }
    fn enter(&self, phase: Phase) {
        self.phase.set(phase);
        self.log.note(format!("{phase:?}"));
    }
    fn persist(&self) {}
    fn made_durable(&self, version: Version) -> Operation<()> {
        self.log.note(format!("durable {}", version.0));
        done()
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
        self.log.note("failure");
    }
    fn clean_up(&self) {
        self.log.note("clean up");
    }
    fn finish(&self) -> Result<(), Fault> {
        self.log.note("finish");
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
        self.log.note(format!("fetch failure {attempt}"));
    }
    fn retry_delay(&self) -> f64 {
        0.0
    }
    fn fall_back(&self) -> Result<Version, Fault> {
        self.enter(Phase::Cancelled);
        Ok(Version(6))
    }
    fn adopt_checkpoints(&self, _elapsed: f64) {}
    fn report_fetched(&self) {}
    fn report_ingestion(&self) {}
    fn restore(&self) -> Operation<()> {
        next(&self.restores)
    }
    fn report_ingest_failure(&self, _fault: &Fault) {
        self.log.note("ingest failure");
    }
    fn report_restored(&self) {}
    fn adopt_data(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn announce_data(&self, _elapsed: f64) {}
    fn report_updating(&self) {}
    fn turn_in_update(&self) -> Operation<()> {
        next(&self.turns)
    }
    fn open_version(&self) -> Result<Version, Fault> {
        Ok(Version(20))
    }
    fn inject(&self, _version: Version) -> Result<Updates, Fault> {
        let batches = self.batches.get();
        self.batches.set(batches.saturating_sub(1));
        Ok(match batches {
            0 => Updates::None,
            _ => Updates::More,
        })
    }
    fn persist_readiness(&self) -> Result<Version, Fault> {
        self.enter(Phase::Settling);
        Ok(Version(30))
    }
    fn persist_progress(&self) {
        self.log.note("progress");
    }
    fn reached(&self, version: Version) -> Operation<()> {
        self.log.note(format!("reach {}", version.0));
        done()
    }
    fn report_updated(&self, _elapsed: f64) {}
    fn make_readable(&self) -> Result<(), Fault> {
        self.log.note("readable");
        Ok(())
    }
    fn report_update_failure(&self, _fault: &Fault) {
        self.log.note("update failure");
    }
}

fn moved(phase: Phase, change: impl Fn(&Truck)) -> (Option<Result<(), ErrorCode>>, Vec<String>) {
    let log = Log::default();
    let truck = Truck {
        log: log.clone(),
        phase: Cell::new(phase),
        fetches: RefCell::default(),
        restores: RefCell::default(),
        turns: RefCell::default(),
        batches: Cell::new(1),
    };
    change(&truck);
    let outcome = move_shard(truck).now_or_never();
    (
        outcome.map(|outcome| outcome.map_err(|fault| fault.code)),
        log.0.take(),
    )
}

fn fetching(outcomes: &[Option<ErrorCode>]) -> (Option<Result<(), ErrorCode>>, Vec<String>) {
    moved(Phase::Fetching, |truck| {
        truck.fetches.borrow_mut().extend(outcomes);
    })
}

const REST: [&str; 9] = [
    "ApplyingUpdates",
    "progress",
    "reach 21",
    "Settling",
    "durable 31",
    "Complete",
    "readable",
    "clean up",
    "finish",
];

fn joined(first: &[&str], rest: &[&str]) -> Vec<String> {
    first
        .iter()
        .chain(rest)
        .map(|&entry| entry.into())
        .collect()
}

#[test]
fn a_shard_passes_every_phase_once() {
    assert_eq!(fetching(&[]), (Some(Ok(())), joined(&["Ingesting"], &REST)));
}

#[test]
fn a_failed_fetch_is_repeated_and_a_missing_checkpoint_gives_up() {
    let retry = Some(ErrorCode::IO_ERROR);
    assert_eq!(
        fetching(&[retry, retry]),
        (
            Some(Ok(())),
            joined(&["fetch failure 1", "fetch failure 2", "Ingesting"], &REST)
        )
    );
    let given_up = ["Cancelled", "durable 7", "clean up", "finish"];
    assert_eq!(
        fetching(&[Some(ErrorCode::CHECKPOINT_NOT_FOUND)]),
        (Some(Ok(())), joined(&["fetch failure 1"], &given_up))
    );
    let (outcome, log) = fetching(&[retry; 11]);
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(log[10], "fetch failure 11");
    assert_eq!(log[11..], joined(&[], &given_up));
}

#[test]
fn an_unreadable_checkpoint_is_fetched_again() {
    let restoring = |code| {
        moved(Phase::Ingesting, |truck| {
            truck.restores.borrow_mut().push_back(Some(code));
        })
    };
    assert_eq!(
        restoring(ErrorCode::FAILED_TO_RESTORE_CHECKPOINT),
        (
            Some(Ok(())),
            joined(&["ingest failure", "Fetching", "Ingesting"], &REST)
        )
    );
    assert_eq!(
        restoring(ErrorCode::IO_ERROR),
        (
            Some(Err(ErrorCode::IO_ERROR)),
            joined(&["ingest failure", "failure"], &[])
        )
    );
}

#[test]
fn a_cancelled_move_reports_the_step_it_was_in() {
    assert_eq!(
        fetching(&[None]),
        (None, joined(&["fetch failure 1", "failure"], &[]))
    );
    let restoring = moved(Phase::Ingesting, |truck| {
        truck.restores.borrow_mut().push_back(None);
    });
    assert_eq!(
        restoring,
        (None, joined(&["ingest failure", "failure"], &[]))
    );
    let updating = moved(Phase::ApplyingUpdates, |truck| {
        truck.turns.borrow_mut().push_back(None);
    });
    assert_eq!(
        updating,
        (None, joined(&["update failure", "failure"], &[]))
    );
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
