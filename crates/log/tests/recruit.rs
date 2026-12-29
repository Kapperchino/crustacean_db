use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_log::{
    recruit::{Commission, Completion, Inheritance, LogRecruit, Origin, Place, Route, recruit},
    rejoining::Primacy,
    service::{LogService, Reach, Removal, serve_generation},
};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{
    FutureExt,
    future::{pending, ready},
};

const REMOVED: Fault = Fault::genuine(ErrorCode::WORKER_REMOVED);

fn answered(outcome: Result<(), Fault>) -> Operation<()> {
    ready(outcome).boxed_local()
}

struct Scene {
    origin: Origin,
    completion: Cell<Completion>,
    duty: Option<Result<(), Fault>>,
    journal: Rc<RefCell<Vec<String>>>,
}

impl Scene {
    fn new(origin: Origin, duty: Option<Result<(), Fault>>) -> Self {
        Self {
            origin,
            completion: Cell::new(Completion::Awaited),
            duty,
            journal: Rc::default(),
        }
    }
}

struct Log(Bench, Scene);

impl Log {
    fn note(&self, note: impl Into<String>) {
        self.1.journal.borrow_mut().push(note.into());
    }
}

impl LogRecruit for Log {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.0
    }
    fn begin(&self) {}
    fn origin(&self) -> Origin {
        self.1.origin
    }
    fn check_removal(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn inherit(&self) {
        self.note("inherit");
    }
    fn found(&self) -> Operation<()> {
        self.note("found");
        answered(Ok(()))
    }
    fn report_recovery(&self) {
        self.note("report");
    }
    fn completion(&self) -> Completion {
        self.1.completion.get()
    }
    fn follow_log_system(&self) {
        self.note("follow");
    }
    fn open(&self) {
        self.note("open");
    }
    fn inheritance(&self) -> Inheritance {
        Inheritance {
            primacy: Primacy::Primary,
            place: Place::Region,
            commission: Commission::Open,
            source_routers: 0,
            wanted_tags: 1,
            unrecovered_before: Version(4),
            recover_at: Version(5),
            known_committed: Version(3),
        }
    }
    fn demand_health_checks(&self) {
        self.note("demand");
    }
    fn release_health_checks(&self) {
        self.note("release");
    }
    fn pull(&self, route: Route) -> Operation<()> {
        self.note(format!("pull {route:?}"));
        answered(Ok(()))
    }
    fn adopt_recovery_version(&self) {
        self.note("adopt");
    }
    fn catch_up(&self) {
        self.note("catch up");
    }
    fn answer_recovery(&self) {
        self.note("answer");
    }
    fn complete(&self) {
        self.note("complete");
    }
    fn duty(&self) -> Operation<()> {
        self.1.duty.map_or(pending().boxed_local(), answered)
    }
    fn refuse(&self) {
        self.note("refuse");
    }
    fn accept(&self) {
        self.note("accept");
    }
    fn remove(&self) -> Result<(), Fault> {
        self.note("remove");
        Ok(())
    }
    fn serve(&self, reach: Reach) -> Operation<()> {
        self.note(format!("serve {reach:?}"));
        answered(Ok(()))
    }
}

fn outcome(scene: Scene) -> (Option<Result<(), Fault>>, Vec<String>) {
    let (bench, journal) = (Bench::new(Dice::seeded(1)), scene.journal.clone());
    let mut life = recruit(Log(bench.clone(), scene)).boxed_local();
    let ended = (&mut life).now_or_never().or_else(|| {
        bench.run_for(1.0);
        (&mut life).now_or_never()
    });
    drop(life);
    (ended, journal.take())
}

#[test]
fn a_founded_log_is_accepted_and_serves() {
    let (ended, journal) = outcome(Scene::new(Origin::Founded, Some(Ok(()))));
    assert_eq!(ended, Some(Ok(())));
    let expected = ["found", "open", "complete", "accept", "serve Unrecovered"];
    assert_eq!(journal, expected);
}

#[test]
fn an_inheriting_log_recovers_before_it_answers() {
    let (ended, journal) = outcome(Scene::new(Origin::Inherited, Some(Ok(()))));
    assert_eq!(ended, Some(Ok(())));
    let expected = [
        "inherit",
        "found",
        "report",
        "follow",
        "open",
        "demand",
        "pull Logs",
        "release",
        "adopt",
        "catch up",
        "answer",
        "accept",
        "serve Recovered",
    ];
    assert_eq!(journal, expected);
}

#[test]
fn a_removed_recruit_is_refused_and_then_removed() {
    let (ended, journal) = outcome(Scene::new(Origin::Founded, Some(Err(REMOVED))));
    assert_eq!(ended, Some(Ok(())));
    assert_eq!(journal, ["found", "open", "complete", "refuse", "remove"]);
    let scene = Scene::new(Origin::Founded, None);
    scene.completion.set(Completion::Announced);
    assert_eq!(outcome(scene).1, ["found", "refuse", "remove"]);
}

#[test]
fn other_failures_and_a_cancellation_only_refuse_the_recruit() {
    let fault = Fault::genuine(ErrorCode::IO_ERROR);
    let (ended, journal) = outcome(Scene::new(Origin::Founded, Some(Err(fault))));
    assert_eq!(ended, Some(Err(fault)));
    assert_eq!(journal, ["found", "open", "complete", "refuse"]);
    let (ended, journal) = outcome(Scene::new(Origin::Founded, None));
    assert_eq!(ended, None);
    assert_eq!(journal, ["found", "open", "complete", "refuse"]);
}

struct Service {
    host: Bench,
    removal: Removal,
    work: Result<(), Fault>,
    journal: Rc<RefCell<Vec<String>>>,
}

impl LogService for Service {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }
    fn removal(&self) -> Removal {
        self.removal
    }
    fn open(&self, reach: Reach) {
        self.journal.borrow_mut().push(format!("open {reach:?}"));
    }
    fn work(&self) -> Operation<()> {
        answered(self.work)
    }
    fn remove(&self) -> Result<(), Fault> {
        self.journal.borrow_mut().push("remove".into());
        Ok(())
    }
}

#[test]
fn a_generation_serves_until_it_is_removed() {
    let served = |removal, work| {
        let (host, journal) = (
            Bench::new(Dice::seeded(1)),
            Rc::<RefCell<Vec<_>>>::default(),
        );
        let service = Service {
            host: host.clone(),
            removal,
            work,
            journal: journal.clone(),
        };
        let mut life = serve_generation(service, Reach::Recovered).boxed_local();
        let ended = (&mut life).now_or_never().or_else(|| {
            host.run_for(1.0);
            life.now_or_never()
        });
        (ended.unwrap(), journal.take())
    };
    let opened = "open Recovered".to_owned();
    let removed = "remove".to_owned();
    let (awaited, fault) = (Removal::Awaited, Fault::genuine(ErrorCode::IO_ERROR));
    let both = vec![opened.clone(), removed.clone()];
    assert_eq!(served(awaited, Err(REMOVED)), (Ok(()), both));
    assert_eq!(
        served(awaited, Err(fault)),
        (Err(fault), vec![opened.clone()])
    );
    assert_eq!(
        served(awaited, Ok(())),
        (Err(Fault::INTERNAL), vec![opened])
    );
    assert_eq!(
        served(Removal::Due(REMOVED), Ok(())),
        (Ok(()), vec![removed])
    );
    assert_eq!(served(Removal::Due(fault), Ok(())), (Err(fault), vec![]));
}
