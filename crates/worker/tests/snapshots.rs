mod bench;

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bench::{Bench, Rest, ready};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::Severity,
    fault::Fault,
    host::{Operation, Setting},
};
use crustacean_wire::uid::Uid;
use crustacean_worker::snapshots::{Caller, Copier, Folders, Reception, Snapshot, Snapshots};
use futures::{FutureExt, future::pending};

const GAP: f64 = 5.0;
const PAYLOAD: &str = "/bin/snap_create.sh";

type Replies = Rc<RefCell<Vec<(&'static str, Result<(), Fault>)>>>;

struct Asked {
    name: &'static str,
    replies: Replies,
}

impl Caller for Asked {
    fn reply(self, outcome: Result<(), Fault>) {
        self.replies.borrow_mut().push((self.name, outcome));
    }
}

#[derive(Clone)]
struct Machine {
    status: Rc<Cell<Option<Result<i64, Fault>>>>,
    folders: Rc<RefCell<Vec<String>>>,
    printed: Rc<Cell<usize>>,
}

impl Copier for Machine {
    fn copy(&self, _snapshot: &Snapshot, payload: &str, folder: &str) -> Operation<i64> {
        assert_eq!(payload, PAYLOAD);
        self.folders.borrow_mut().push(folder.to_owned());
        self.status
            .get()
            .map_or_else(|| pending().boxed_local(), ready)
    }

    fn print_storage_versions(&self) {
        self.printed.set(self.printed.get() + 1);
    }
}

struct Studio {
    bench: Bench,
    machine: Machine,
    replies: Replies,
    snapshots: Snapshots<Bench, Machine, Asked>,
}

impl Studio {
    fn new(bench: Bench) -> Self {
        let machine = Machine {
            status: Rc::new(Cell::new(Some(Ok(0)))),
            folders: Rc::default(),
            printed: Rc::default(),
        };
        let folders = Folders {
            data: "data".to_owned(),
            coordination: "coordination".to_owned(),
        };
        Self {
            snapshots: Snapshots::new(bench.clone(), machine.clone(), folders, GAP),
            bench,
            machine,
            replies: Replies::default(),
        }
    }

    fn resting() -> Self {
        Self::new(Bench {
            rest: Rest::Endless,
            ..Bench::new(Setting::Simulated)
        })
    }

    fn receive(&self, name: &'static str, snapshot: &Snapshot) -> Reception {
        let asked = Asked {
            name,
            replies: self.replies.clone(),
        };
        self.snapshots
            .receive(snapshot, PAYLOAD.to_owned(), asked)
            .unwrap()
    }

    fn take(&self, snapshot: &Snapshot) -> Option<Result<(), Fault>> {
        self.snapshots.take(snapshot.clone()).now_or_never()
    }
}

fn snapshot(first: u64, role: &str) -> Snapshot {
    Snapshot {
        id: Uid { first, second: 9 },
        role: role.to_owned(),
    }
}

const ID: &str = "00000000000000010000000000000009";

#[test]
fn a_snapshot_is_taken_reported_and_forgotten_after_the_gap() {
    let studio = Studio::new(Bench::new(Setting::Simulated));
    let storage = snapshot(1, "storage");
    assert_eq!(studio.receive("first", &storage), Reception::Started);
    assert_eq!(studio.take(&storage), Some(Ok(())));
    assert_eq!(*studio.replies.borrow(), [("first", Ok(()))]);
    assert_eq!(*studio.bench.pauses.borrow(), [GAP]);
    assert_eq!(studio.machine.printed.get(), 1);
    assert_eq!(studio.bench.kinds(), ["ExecTraceWorker"]);
    assert_eq!(
        studio.bench.details(0),
        [
            &format!("Uid={ID}"),
            "Status=0",
            "Role=storage",
            "Value=data",
            "ExecPayload=/bin/snap_create.sh"
        ]
    );
    studio.bench.clock.set(GAP);
    assert_eq!(studio.receive("second", &storage), Reception::Started);
}

#[test]
fn only_coordinators_are_copied_from_their_own_folder() {
    let studio = Studio::new(Bench::new(Setting::Real));
    ["coord", "tlog", "storage"].iter().for_each(|role| {
        let snapshot = snapshot(1, role);
        studio.receive("caller", &snapshot);
        assert_eq!(studio.take(&snapshot), Some(Ok(())));
    });
    let folders = studio.machine.folders.borrow();
    assert_eq!(*folders, ["coordination", "data", "data"]);
    assert_eq!(studio.machine.printed.get(), 1);
}

#[test]
fn a_failed_copy_is_answered_and_the_worker_goes_on() {
    let fault = Fault::genuine(ErrorCode::IO_ERROR);
    let failed = Fault::genuine(ErrorCode::OPERATION_FAILED);
    let rows = [
        (Ok(7), failed, vec!["ExecTraceWorker", "ExecHelperError"]),
        (Err(fault), fault, vec!["ExecHelperError"]),
    ];
    rows.into_iter().for_each(|(status, answer, kinds)| {
        let studio = Studio::resting();
        studio.machine.status.set(Some(status));
        let storage = snapshot(1, "storage");
        studio.receive("first", &storage);
        assert_eq!(studio.take(&storage), None);
        assert_eq!(*studio.replies.borrow(), [("first", Err(answer))]);
        assert_eq!(studio.bench.kinds(), kinds);
        assert_eq!(studio.machine.printed.get(), 0);
    });
}

#[test]
fn a_copy_that_ends_cancelled_leaves_its_caller_waiting() {
    let studio = Studio::new(Bench::new(Setting::Simulated));
    studio.machine.status.set(Some(Err(Fault::CANCELLED)));
    let storage = snapshot(1, "storage");
    studio.receive("first", &storage);
    assert_eq!(studio.take(&storage), Some(Err(Fault::CANCELLED)));
    assert!(studio.replies.borrow().is_empty());
    assert_eq!(*studio.bench.pauses.borrow(), [GAP]);
}

#[test]
fn a_finished_snapshot_answers_again_until_the_gap_is_over() {
    let studio = Studio::resting();
    let storage = snapshot(1, "storage");
    studio.receive("first", &storage);
    let mut taken = studio.snapshots.take(storage.clone()).boxed_local();
    assert_eq!((&mut taken).now_or_never(), None);
    assert_eq!(studio.receive("second", &storage), Reception::Finished);
    assert_eq!(
        *studio.replies.borrow(),
        [("first", Ok(())), ("second", Ok(()))]
    );
    assert_eq!(
        studio.bench.kinds(),
        ["ExecTraceWorker", "RetryFinishedWorkerSnapRequest"]
    );
    assert_eq!(
        studio.bench.details(1),
        [&format!("SnapUID={ID}"), "Role=storage", "Result=0"]
    );
}

#[test]
fn a_repeated_request_replaces_the_ongoing_one() {
    let studio = Studio::resting();
    let storage = snapshot(1, "storage");
    studio.receive("first", &storage);
    assert_eq!(studio.receive("second", &storage), Reception::Ongoing);
    let duplicate = Err(Fault::genuine(ErrorCode::DUPLICATE_SNAPSHOT_REQUEST));
    assert_eq!(*studio.replies.borrow(), [("first", duplicate)]);
    assert_eq!(studio.bench.kinds(), ["RetryOngoingWorkerSnapRequest"]);
    let other = Asked {
        name: "third",
        replies: studio.replies.clone(),
    };
    let refused = studio
        .snapshots
        .receive(&storage, "another".to_owned(), other);
    assert!(refused.is_err());
}

#[test]
fn rapid_requests_are_noticed_only_in_simulation() {
    let rows = [
        (Setting::Simulated, 2, GAP - 1.0, vec![Severity::Info]),
        (Setting::Simulated, 1, GAP - 1.0, vec![Severity::Error]),
        (Setting::Simulated, 2, GAP, vec![]),
        (Setting::Real, 1, GAP - 1.0, vec![]),
    ];
    rows.into_iter()
        .for_each(|(setting, next, time, expected)| {
            let studio = Studio::new(Bench::new(setting));
            studio.machine.status.set(Some(Ok(0)));
            let first = snapshot(1, "tlog");
            studio.receive("first", &first);
            studio.take(&first);
            studio.bench.clock.set(time);
            studio.receive("second", &snapshot(next, "tlog"));
            assert_eq!(studio.bench.severities()[1..], expected);
        });
}

#[test]
fn rapid_requests_name_both_snapshots() {
    let studio = Studio::resting();
    studio.receive("first", &snapshot(1, "tlog"));
    studio.bench.clock.set(1.5);
    studio.receive("second", &snapshot(2, "storage"));
    assert_eq!(
        studio.bench.details(0),
        [
            "CurrSnapUID=0000000000000002",
            "PrevSnapUID=0000000000000001",
            "CurrRole=storage",
            "PrevRole=tlog",
            "GapTime=1.5"
        ]
    );
}

#[test]
fn an_interrupted_snapshot_starts_one_more_rest() {
    let storage = snapshot(1, "storage");
    let copying = Studio::resting();
    copying.machine.status.set(None);
    copying.receive("first", &storage);
    assert_eq!(copying.take(&storage), None);
    assert_eq!(*copying.bench.pauses.borrow(), [GAP]);
    assert_eq!(copying.bench.kinds(), ["ExecHelperError"]);

    let resting = Studio::resting();
    resting.receive("first", &storage);
    assert_eq!(resting.take(&storage), None);
    assert_eq!(*resting.bench.pauses.borrow(), [GAP, GAP]);
    assert_eq!(resting.bench.kinds(), ["ExecTraceWorker"]);
    assert!(copying.replies.borrow().is_empty());
}
