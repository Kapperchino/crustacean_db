mod bench;

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bench::{Bench, Rest, ready};
use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
};
use crustacean_runtime::{
    event::Reporter,
    fault::Fault,
    host::{Host, Operation, Setting},
    promise::Promise,
};
use crustacean_wire::uid::Uid;
use crustacean_worker::{
    cleaning::{Cleaning, Files, Leftover, Remains, delete},
    engine::Engine,
    recruitment::{Milestone, Neighbor, Recruitment, Request, StorageRequest},
    tenancy::{
        Ending, Enlistment, House, Lodging, Occasion, Premises, Reboot, RemoteStores, Tenant,
    },
};
use futures::{FutureExt, future::pending};

const ID: Uid = Uid {
    first: 0xab,
    second: 0xcd,
};
const REBOOT_DELAY: f64 = 1.5;
const INTERVAL: f64 = 30.0;

type Diary = Rc<RefCell<Vec<String>>>;

fn written(diary: &Diary, line: impl Into<String>) {
    diary.borrow_mut().push(line.into());
}

struct Watched(Diary);

impl Drop for Watched {
    fn drop(&mut self) {
        written(&self.0, "work dropped");
    }
}

fn watched(diary: &Diary, work: Operation<()>) -> Operation<()> {
    let watched = Watched(diary.clone());
    work.inspect(move |_| drop(watched)).boxed_local()
}

struct Lot {
    diary: Diary,
    name: Result<String, Fault>,
    enlistment: Enlistment,
    reopening: Result<(), Fault>,
    restarts: RefCell<Vec<Operation<()>>>,
}

impl Lot {
    fn named(name: &str) -> Self {
        Self {
            diary: Diary::default(),
            name: Ok(name.to_owned()),
            enlistment: Enlistment::Added { cleaners: 3 },
            reopening: Ok(()),
            restarts: RefCell::default(),
        }
    }

    fn restarting_as(self, restarts: impl IntoIterator<Item = Operation<()>>) -> Self {
        Self {
            restarts: restarts.into_iter().collect::<Vec<_>>().into(),
            ..self
        }
    }

    fn house(self) -> House<Self> {
        House {
            premises: self,
            remote: RemoteStores::Forbidden,
            reboot_delay: REBOOT_DELAY,
        }
    }
}

impl Premises for Lot {
    fn file_name(&self) -> Result<String, Fault> {
        self.name.clone()
    }
    fn move_in(&self) {
        written(&self.diary, "in");
    }
    fn move_out(&self) {
        written(&self.diary, "out");
    }
    fn enlist_cleaner(&self) -> Enlistment {
        written(&self.diary, "enlist");
        self.enlistment
    }
    fn expect_reopening(&self) {
        written(&self.diary, "expect");
    }
    fn reopen(&self, lodging: Lodging) -> Result<(), Fault> {
        written(&self.diary, format!("reopen {lodging:?}"));
        self.reopening
    }
    fn restart(&self) -> Result<Operation<()>, Fault> {
        written(&self.diary, "restart");
        Ok(self.restarts.borrow_mut().remove(0))
    }
}

fn tenant() -> Tenant {
    Tenant {
        id: ID,
        file: "/data/storage-ab".to_owned(),
        engine: Engine::BTreeV2,
    }
}

fn failing(code: ErrorCode) -> Operation<()> {
    ready(Err(Fault::genuine(code)))
}

fn lines(diary: &Diary) -> Vec<String> {
    diary.borrow().clone()
}

#[test]
fn a_finished_server_leaves_a_cleaner_behind() {
    let (bench, lot) = (Bench::new(Setting::Simulated), Lot::named("storage-ab"));
    let diary = lot.diary.clone();
    let kept = lot
        .house()
        .keep(bench.clone(), tenant(), ready(Ok(())))
        .now_or_never();
    assert_eq!(kept, Some(Ok(())));
    assert_eq!(lines(&diary), ["in", "out", "enlist"]);
    assert_eq!(
        bench.kinds(),
        [
            "StorageServerAddedToRunningStorage",
            "StorageServerRemoveFromRunningStorage",
            "AddStorageCleaner"
        ]
    );
    assert_eq!(bench.details(2), ["Size=3"]);
    let reports = bench.reports.borrow();
    let reporters = reports.iter().map(|event| event.reporter);
    assert!(
        reporters
            .into_iter()
            .all(|reporter| reporter == Reporter::Entity([0xab, 0xcd]))
    );
}

#[test]
fn cleaners_are_enlisted_like_upstream() {
    let known = Lot {
        enlistment: Enlistment::Known,
        ..Lot::named("storage-ab")
    };
    let lost = Lot {
        name: Err(Fault::genuine(ErrorCode::PLATFORM_ERROR)),
        ..Lot::named("")
    };
    let rows = [
        (Lot::named("testingstorage-ab"), None),
        (Lot::named("storage-ab"), Some("AddStorageCleaner")),
        (Lot::named("a-testingstorage-"), Some("AddStorageCleaner")),
        (known, None),
        (lost, Some("SkipStorageCleaner")),
    ];
    rows.into_iter().for_each(|(lot, expected)| {
        let bench = Bench::new(Setting::Simulated);
        let kept = lot.house().keep(bench.clone(), tenant(), ready(Ok(())));
        assert_eq!(kept.now_or_never(), Some(Ok(())));
        assert_eq!(bench.kinds().get(2).map(String::as_str), expected);
    });
}

#[test]
fn only_the_two_reboots_continue() {
    let over = |code| {
        let outcome = Err(Fault::genuine(code));
        (outcome, Ending::Over(outcome))
    };
    let reboot = |code, reboot| (Err(Fault::genuine(code)), Ending::Reboot(reboot));
    let rows = [
        (Ok(()), Ending::Over(Ok(()))),
        reboot(ErrorCode::PLEASE_REBOOT, Reboot::Server),
        reboot(ErrorCode::PLEASE_REBOOT_KV_STORE, Reboot::ServerAndStore),
        over(ErrorCode::IO_ERROR),
        over(ErrorCode::WORKER_REMOVED),
        over(ErrorCode::OPERATION_CANCELLED),
    ];
    rows.into_iter()
        .for_each(|(outcome, ending)| assert_eq!(Ending::from(outcome), ending));
}

#[test]
fn a_store_is_reopened_before_its_server_restarts() {
    let bench = Bench::new(Setting::Simulated);
    let lot = Lot::named("storage-ab").restarting_as([
        failing(ErrorCode::PLEASE_REBOOT),
        failing(ErrorCode::IO_ERROR),
    ]);
    let diary = lot.diary.clone();
    let kept = lot
        .house()
        .keep(
            bench.clone(),
            tenant(),
            failing(ErrorCode::PLEASE_REBOOT_KV_STORE),
        )
        .now_or_never();
    assert_eq!(kept, Some(Err(Fault::genuine(ErrorCode::IO_ERROR))));
    assert_eq!(
        lines(&diary),
        [
            "in",
            "expect",
            "reopen SameProcess",
            "restart",
            "restart",
            "out",
            "enlist"
        ]
    );
    assert_eq!(*bench.pauses.borrow(), [REBOOT_DELAY]);
    assert_eq!(bench.details(1), ["RebootStorageEngine=1"]);
    assert_eq!(bench.details(2), ["RebootStorageEngine=0"]);
}

#[test]
fn a_store_that_cannot_be_reopened_ends_the_server() {
    let bench = Bench::new(Setting::Simulated);
    let fault = Fault::genuine(ErrorCode::IO_ERROR);
    let lot = Lot {
        reopening: Err(fault),
        ..Lot::named("storage-ab")
    };
    let kept = lot
        .house()
        .keep(
            bench.clone(),
            tenant(),
            failing(ErrorCode::PLEASE_REBOOT_KV_STORE),
        )
        .now_or_never();
    assert_eq!(kept, Some(Err(fault)));
    assert_eq!(
        bench.kinds().last().map(String::as_str),
        Some("AddStorageCleaner")
    );
}

#[test]
fn a_cancelled_server_moves_out_before_its_work_is_dropped() {
    let bench = Bench::new(Setting::Simulated);
    let lot = Lot::named("storage-ab");
    let diary = lot.diary.clone();
    let work = watched(&diary, pending().boxed_local());
    let mut kept = lot.house().keep(bench, tenant(), work).boxed_local();
    assert_eq!((&mut kept).now_or_never(), None);
    drop(kept);
    assert_eq!(lines(&diary), ["in", "out", "enlist", "work dropped"]);
}

#[test]
fn stores_lodge_like_upstream() {
    use {Engine::*, Lodging::*, Occasion::*, RemoteStores::*, Setting::*};
    let rows = [
        (Forbidden, Real, BTreeV2, Start, SameProcess),
        (Forbidden, Simulated, BTreeV2, Reboot, SameProcess),
        (Allowed, Real, RocksDb, Start, OwnProcess),
        (Allowed, Real, ShardedRocksDb, Reboot, OwnProcess),
        (Allowed, Simulated, BTreeV2, Start, OwnProcess),
        (Allowed, Simulated, RocksDb, Start, SameProcess),
        (Allowed, Simulated, RocksDb, Reboot, SameProcess),
        (Allowed, Simulated, ShardedRocksDb, Start, SameProcess),
        (Allowed, Simulated, ShardedRocksDb, Reboot, OwnProcess),
    ];
    rows.into_iter()
        .for_each(|(remote, setting, engine, occasion, expected)| {
            let chosen = Lodging::chosen(&Bench::new(setting), remote, engine, occasion);
            assert_eq!(chosen, expected, "{engine:?} {occasion:?}");
        });
}

struct Grave {
    diary: Diary,
    answers: RefCell<Vec<Operation<()>>>,
    files: Files,
    deletion: Cell<Result<(), Fault>>,
}

impl Grave {
    fn answering(answers: impl IntoIterator<Item = Operation<()>>) -> Self {
        Self {
            diary: Diary::default(),
            answers: answers.into_iter().collect::<Vec<_>>().into(),
            files: Files::Present,
            deletion: Cell::new(Ok(())),
        }
    }
}

impl Remains for Grave {
    fn ask_about_server(&self) -> Option<Operation<()>> {
        let mut answers = self.answers.borrow_mut();
        (!answers.is_empty()).then(|| answers.remove(0))
    }
    fn files(&self) -> Files {
        self.files
    }
    fn delete(&self) -> Operation<()> {
        written(&self.diary, "delete");
        ready(self.deletion.get())
    }
    fn strike_off(&self) {
        written(&self.diary, "strike");
    }
}

fn cleaning(bench: &Bench, remains: Grave) -> Cleaning<Bench, Grave> {
    Cleaning {
        host: bench.clone(),
        remains,
        id: ID,
        file: "/data/storage-ab".to_owned(),
        most_retries: 1,
        interval: INTERVAL,
    }
}

#[test]
fn a_removed_server_has_its_files_deleted() {
    let rows = [
        (Files::Present, vec!["delete", "strike"]),
        (Files::Missing, vec!["strike"]),
    ];
    rows.into_iter().for_each(|(files, expected)| {
        let bench = Bench::new(Setting::Simulated);
        let grave = Grave {
            files,
            ..Grave::answering([
                failing(ErrorCode::TIMED_OUT),
                ready(Ok(())),
                failing(ErrorCode::WORKER_REMOVED),
            ])
        };
        let diary = grave.diary.clone();
        let done = cleaning(&bench, grave).run().now_or_never();
        assert_eq!(done, Some(Ok(())));
        assert_eq!(lines(&diary), expected);
        assert_eq!(*bench.pauses.borrow(), [INTERVAL, INTERVAL]);
        let checks: Vec<_> = (0..3).map(|index| bench.details(index)).collect();
        let retried = |retries| format!("Retry={retries}");
        let expected = [0, 0, 1].map(|n| vec!["StoreID=00000000000000ab".to_owned(), retried(n)]);
        assert_eq!(checks, expected);
    });
}

#[test]
fn a_failed_deletion_keeps_the_cleaner() {
    let fault = Fault::genuine(ErrorCode::IO_ERROR);
    let grave = Grave::answering([failing(ErrorCode::WORKER_REMOVED)]);
    grave.deletion.set(Err(fault));
    let diary = grave.diary.clone();
    let done = cleaning(&Bench::new(Setting::Simulated), grave).run();
    assert_eq!(done.now_or_never(), Some(Err(fault)));
    assert_eq!(lines(&diary), ["delete"]);
}

#[test]
fn cleaning_gives_up_after_enough_live_answers() {
    let bench = Bench::new(Setting::Simulated);
    let grave = Grave::answering([ready(Ok(())), ready(Ok(())), ready(Ok(()))]);
    let done = cleaning(&bench, grave).run().now_or_never();
    assert_eq!(done, Some(Ok(())));
    assert_eq!(
        bench.kinds(),
        [
            "StorageServerLivenessCheck",
            "StorageServerLivenessCheck",
            "SkipDiskCleanup"
        ]
    );
    assert_eq!(
        bench.details(2),
        ["Filename=/data/storage-ab", "StoreID=00000000000000ab"]
    );
}

#[test]
fn cleaning_stops_without_proxies() {
    let bench = Bench::new(Setting::Simulated);
    let done = cleaning(&bench, Grave::answering([])).run().now_or_never();
    assert_eq!(done, Some(Ok(())));
    assert_eq!(
        bench.kinds(),
        ["StorageServerLivenessCheck", "SkipDiskCleanup"]
    );
    assert!(bench.details(1).is_empty());
}

#[test]
fn only_a_cancelled_question_still_starts_a_rest() {
    let asked = Bench::new(Setting::Simulated);
    let grave = Grave::answering([pending().boxed_local()]);
    let mut waiting = cleaning(&asked, grave).run().boxed_local();
    assert_eq!((&mut waiting).now_or_never(), None);
    assert!(asked.pauses.borrow().is_empty());
    drop(waiting);
    assert_eq!(*asked.pauses.borrow(), [INTERVAL]);

    let resting = Bench {
        rest: Rest::Endless,
        ..Bench::new(Setting::Simulated)
    };
    let mut waiting = cleaning(&resting, Grave::answering([ready(Ok(()))]))
        .run()
        .boxed_local();
    assert_eq!((&mut waiting).now_or_never(), None);
    drop(waiting);
    assert_eq!(*resting.pauses.borrow(), [INTERVAL]);
}

struct Store {
    diary: Diary,
    initialized: RefCell<Option<Operation<()>>>,
}

impl Leftover for Store {
    fn initialize(&self) -> Result<Operation<()>, Fault> {
        written(&self.diary, "initialize");
        let initialized = self.initialized.borrow_mut().take();
        initialized.ok_or_else(|| Fault::genuine(ErrorCode::IO_ERROR))
    }
    fn dispose(&self) {
        written(&self.diary, "dispose");
    }
}

#[test]
fn a_store_is_disposed_once_its_start_ended_in_any_way() {
    let bench = Bench::new(Setting::Simulated);
    let diary = Diary::default();
    let started = Promise::default();
    let store = Store {
        diary: diary.clone(),
        initialized: RefCell::new(Some(started.promised().boxed_local())),
    };
    let mut deleted = delete(bench.clone(), ID, "store".to_owned(), store).boxed_local();
    assert_eq!((&mut deleted).now_or_never(), None);
    assert_eq!(lines(&diary), ["initialize"]);
    started.settle(Err(Fault::genuine(ErrorCode::IO_ERROR)));
    assert_eq!(deleted.now_or_never(), Some(Ok(())));
    assert_eq!(lines(&diary), ["initialize", "dispose"]);
    assert_eq!(bench.kinds(), ["RemoveStorageDisk"]);
    assert_eq!(
        bench.details(0),
        ["Filename=store", "StoreID=00000000000000ab"]
    );
}

const SEED: Tag = Tag {
    locality: Locality(0),
    id: 4,
};

fn request() -> StorageRequest {
    StorageRequest {
        id: Uid {
            first: 1,
            second: 2,
        },
        server: ID,
        worker: Uid {
            first: 3,
            second: 4,
        },
        engine: Engine::BTreeV2,
    }
}

fn neighbor(engine: Engine) -> Neighbor {
    Neighbor {
        id: Uid {
            first: 5,
            second: 6,
        },
        engine,
    }
}

#[test]
fn storage_is_recruited_like_upstream() {
    let same = || vec![neighbor(Engine::Memory), neighbor(Engine::BTreeV2)];
    let other = || vec![neighbor(Engine::Memory)];
    use {Recruitment::*, Request::*};
    let rows = [
        (New, None, vec![], Start),
        (New, None, other(), Start),
        (New, None, same(), Refuse),
        (New, Some(SEED), same(), Start),
        (Repeated, None, vec![], Repeat),
        (Repeated, None, same(), Repeat),
        (Repeated, Some(SEED), other(), Repeat),
    ];
    rows.into_iter().for_each(|(age, seed, running, expected)| {
        let bench = Bench::new(Setting::Simulated);
        let decided = request().decided(&bench, age, seed, &running);
        assert_eq!(decided, expected);
        let refusals = usize::from(expected == Refuse);
        assert_eq!(
            bench.kinds(),
            ["AttemptedDoubleRecruitment"][..refusals].to_vec()
        );
    });
}

#[test]
fn recruitment_is_reported_like_upstream() {
    let bench = Bench::new(Setting::Simulated);
    let report = |event| bench.report(event);
    report(request().received(None, None, &[]));
    report(request().received(
        Some(SEED),
        Some(ID),
        &[neighbor(Engine::Redwood), neighbor(Engine::RadixTree)],
    ));
    report(request().reached(Milestone::RoleStarted));
    report(request().reached(Milestone::StoreOpened));
    assert_eq!(
        bench.details(0),
        [
            "Step=1.RequestReceived",
            "ReqID=0000000000000001",
            "WorkerID=0000000000000003",
            "StorageType=ssd-2",
            "SeedTag=-1:0",
            "IsTssPair=0"
        ]
    );
    assert_eq!(
        bench.details(1)[4..],
        [
            "SeedTag=0:4",
            "IsTssPair=1",
            "TssPairID=00000000000000ab",
            "RunningStorageIDOnSameWorker0=0000000000000005",
            "RunningStorageEngineOnSameWorker0=ssd-redwood-1",
            "RunningStorageIDOnSameWorker1=0000000000000005",
            "RunningStorageEngineOnSameWorker1=memory-radixtree-beta",
        ]
    );
    assert_eq!(
        bench.details(2),
        [
            "ReqID=0000000000000001",
            "StorageType=ssd-2",
            "Step=2.RoleStarted",
            "WorkerID=0000000000000003"
        ]
    );
    assert_eq!(bench.details(3)[2], "Step=3.KVStoreOpened");
}
