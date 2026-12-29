use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_cluster_controller::{
    headquarters::{Call, End, Headquarters, Need, Supply, Vacancy, command},
    status_desk::{Queue, StatusDesk, StatusPace, serve_status},
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{
    FutureExt,
    future::{pending, ready},
};

const NO_SERVERS: Fault = Fault::genuine(ErrorCode::NO_MORE_SERVERS);

struct Scene {
    calls: RefCell<VecDeque<Call>>,
    failure: Option<Fault>,
    supply: Supply,
    need: Need,
    filled: Result<(), Fault>,
    journal: RefCell<Vec<String>>,
}

impl Scene {
    fn new(calls: impl IntoIterator<Item = Call>) -> Self {
        Self {
            calls: RefCell::new(calls.into_iter().collect()),
            failure: None,
            supply: Supply::Known,
            need: Need::Ordinary,
            filled: Ok(()),
            journal: RefCell::default(),
        }
    }
}

struct Office(Rc<Scene>);

impl Office {
    fn note(&self, note: impl Into<String>) {
        self.0.journal.borrow_mut().push(note.into());
    }
}

impl Headquarters for Office {
    fn open(&self) {
        self.note("open");
    }
    fn listen(&self, call: Call) -> Operation<()> {
        let mut calls = self.0.calls.borrow_mut();
        match calls.front() == Some(&call) {
            false => pending().boxed_local(),
            true => {
                calls.pop_front();
                ready(Ok(())).boxed_local()
            }
        }
    }
    fn failure(&self) -> Option<Fault> {
        self.0.failure
    }
    fn end(&self, end: End) {
        self.note(format!("end {end:?}"));
    }
    fn end_failed(&self, fault: &Fault) {
        self.note(format!("failed {}", fault.code.0));
    }
    fn open_database(&self) {
        self.note("database");
    }
    fn register_worker(&self) {
        self.note("worker");
    }
    fn list_workers(&self) {
        self.note("workers");
    }
    fn list_client_workers(&self) {
        self.note("client workers");
    }
    fn ping_workers(&self) {
        self.note("ping");
    }
    fn register_master(&self) {
        self.note("master");
    }
    fn record_health(&self) {
        self.note("health");
    }
    fn send_server_info(&self) {
        self.note("server info");
    }
    fn greet(&self) {
        self.note("greet");
    }
    fn supply(&self) -> Supply {
        self.0.supply
    }
    fn need(&self, _: Vacancy) -> Need {
        self.0.need
    }
    fn fill(&self, vacancy: Vacancy) -> Result<(), Fault> {
        self.note(format!("fill {vacancy:?}"));
        self.0.filled
    }
    fn postpone(&self, vacancy: Vacancy, _: &Fault) {
        self.note(format!("postpone {vacancy:?}"));
    }
    fn report_unfilled(&self, vacancy: Vacancy, _: &Fault) {
        self.note(format!("unfilled {vacancy:?}"));
    }
}

fn run(scene: Scene) -> (Option<Result<(), Fault>>, Vec<String>) {
    let scene = Rc::new(scene);
    let ended = command(Office(scene.clone())).now_or_never();
    (ended, scene.journal.take())
}

#[test]
fn every_call_reaches_its_desk() {
    let calls = [
        Call::Database,
        Call::Registration,
        Call::Workers,
        Call::ClientWorkers,
        Call::Ping,
        Call::Master,
        Call::Health,
        Call::ServerInfo,
        Call::Greeting,
        Call::Defeat,
    ];
    let expected = [
        "open",
        "database",
        "worker",
        "workers",
        "client workers",
        "ping",
        "master",
        "health",
        "server info",
        "greet",
        "end Replaced",
    ];
    let (ended, journal) = run(Scene::new(calls));
    assert_eq!(
        (ended, journal),
        (Some(Ok(())), expected.map(String::from).into())
    );
}

#[test]
fn a_controller_shuts_down_normally_even_after_a_failure() {
    let ended = |failure| {
        run(Scene {
            failure,
            ..Scene::new([Call::Failure])
        })
    };
    let restart = Fault::genuine(ErrorCode::RESTART_CLUSTER_CONTROLLER);
    let failed = Fault::genuine(ErrorCode::IO_ERROR);
    let stopped = vec!["open".to_owned(), "end Stopped".to_owned()];
    assert_eq!(ended(None), (Some(Ok(())), stopped.clone()));
    assert_eq!(ended(Some(restart)), (Some(Ok(())), stopped));
    let (outcome, journal) = ended(Some(failed));
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(journal[1], format!("failed {}", failed.code.0));
}

#[test]
fn a_vacancy_without_servers_is_postponed() {
    let recruited = |supply, need, filled| {
        run(Scene {
            supply,
            need,
            filled,
            ..Scene::new([Call::Storage])
        })
    };
    let (unknown, known) = (Supply::Unknown, Supply::Known);
    let (ended, journal) = recruited(unknown, Need::Ordinary, Ok(()));
    assert_eq!(
        (ended, &journal[1..]),
        (None, &["postpone Storage".to_owned()][..])
    );
    let (ended, journal) = recruited(unknown, Need::Critical, Ok(()));
    assert_eq!(
        (ended, &journal[1..]),
        (None, &["fill Storage".to_owned()][..])
    );
    let (ended, journal) = recruited(known, Need::Ordinary, Err(NO_SERVERS));
    assert_eq!((ended, journal.len()), (None, 3));
    let fault = Fault::genuine(ErrorCode::IO_ERROR);
    let (ended, journal) = recruited(known, Need::Ordinary, Err(fault));
    assert_eq!(ended, Some(Err(fault)));
    assert_eq!(journal.last().unwrap(), "unfilled Storage");
}

struct Counter {
    host: Bench,
    first: Cell<bool>,
    waiting: Cell<usize>,
    accepted: Cell<usize>,
    journal: Rc<RefCell<Vec<String>>>,
}

impl Counter {
    fn note(&self, note: impl Into<String>) {
        self.journal.borrow_mut().push(note.into());
    }
}

impl StatusDesk for Counter {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }
    fn pace(&self) -> StatusPace {
        StatusPace {
            interval: 0.5,
            requests_per_second: 6.0,
        }
    }
    fn request(&self) -> Operation<()> {
        match self.first.replace(false) {
            true => ready(Ok(())).boxed_local(),
            false => pending().boxed_local(),
        }
    }
    fn count_first(&self) {
        self.note("count");
    }
    fn accept(&self) {
        self.accepted.set(self.accepted.get() + 1);
    }
    fn queue(&self) -> Queue {
        match self.waiting.get() {
            0 => Queue::Empty,
            _ => Queue::Waiting,
        }
    }
    fn take(&self) {
        self.waiting.set(self.waiting.get() - 1);
    }
    fn refuse(&self) {
        self.note("refuse");
    }
    fn accepted(&self) -> usize {
        self.accepted.get()
    }
    fn survey(&self) -> Operation<()> {
        self.note(format!("survey for {}", self.accepted.get()));
        ready(Ok(())).boxed_local()
    }
    fn answer_last(&self) {
        self.accepted.set(self.accepted.get() - 1);
        self.note("answer");
    }
    fn report_failure(&self, fault: &Fault) {
        self.note(format!("failed {}", fault.code.0));
    }
}

#[test]
fn status_requests_are_answered_in_batches_of_a_limited_size() {
    let journal = Rc::<RefCell<Vec<_>>>::default();
    let host = Bench::new(Dice::seeded(1));
    let desk = Counter {
        host: host.clone(),
        first: Cell::new(true),
        waiting: Cell::new(4),
        accepted: Cell::new(0),
        journal: journal.clone(),
    };
    let mut life = serve_status(desk).boxed_local();
    assert!((&mut life).now_or_never().is_none());
    assert_eq!(journal.take(), ["count"]);
    host.run_for(1.0);
    assert!((&mut life).now_or_never().is_none());
    let expected = [
        "refuse",
        "refuse",
        "survey for 3",
        "answer",
        "answer",
        "answer",
    ];
    assert_eq!(journal.take(), expected);
    drop(life);
    assert_eq!(journal.take(), ["failed 1101"]);
}
