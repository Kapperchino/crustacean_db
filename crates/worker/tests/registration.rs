mod bench;

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bench::{Bench, Rest, ready};
use crustacean_runtime::{
    event::Severity,
    fault::Fault,
    host::{Operation, Setting},
    promise::Promise,
};
use crustacean_wire::uid::Uid;
use crustacean_worker::registration::{
    ClusterFile, DatabaseInfo, Desk, DiskFiles, Mismatch, Particulars, Registration,
};
use futures::{FutureExt, future::LocalBoxFuture};

const CONTROLLER: Uid = Uid {
    first: 5,
    second: 6,
};
const SUCCESSOR: Uid = Uid {
    first: 7,
    second: 8,
};
const TIMEOUT: f64 = 60.0;

struct Counter {
    bench: Bench,
    file: RefCell<ClusterFile>,
    controller: Cell<Option<Uid>>,
    informed_by: Cell<Uid>,
    prepared: RefCell<Vec<(i64, ClusterFile)>>,
    asked: RefCell<Vec<DatabaseInfo>>,
    replies: RefCell<Vec<Promise<()>>>,
    abandoned: Rc<Cell<usize>>,
    change: RefCell<Promise<()>>,
    accepted: Cell<usize>,
}

struct Abandoned(Rc<Cell<usize>>);

impl Drop for Abandoned {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

struct Clerk(Rc<Counter>);

impl Desk for Clerk {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.0.bench
    }

    fn cluster_file(&self) -> Operation<ClusterFile> {
        ready(Ok(self.0.file.borrow().clone()))
    }

    fn prepare(&self, generation: i64, file: &ClusterFile) {
        self.0
            .prepared
            .borrow_mut()
            .push((generation, file.clone()));
    }

    fn controller(&self) -> Option<Uid> {
        self.0.controller.get()
    }

    fn particulars(&self) -> Particulars {
        Particulars {
            informed_by: self.0.informed_by.get(),
            disk_files: DiskFiles::Recovering,
            cluster: None,
        }
    }

    fn register(&self, database_info: DatabaseInfo) -> Operation<()> {
        self.0.asked.borrow_mut().push(database_info);
        let reply = Promise::default();
        let answered = reply.promised();
        self.0.replies.borrow_mut().push(reply);
        let held = Abandoned(self.0.abandoned.clone());
        async move {
            let _held = held;
            answered.await
        }
        .boxed_local()
    }

    fn accept(&self) -> String {
        self.0.accepted.set(self.0.accepted.get() + 1);
        "storage".to_owned()
    }

    fn changed(&self) -> Operation<()> {
        let change = Promise::default();
        let changed = change.promised().boxed_local();
        self.0.change.replace(change);
        changed
    }
}

struct Stage {
    counter: Rc<Counter>,
    work: LocalBoxFuture<'static, Result<(), Fault>>,
}

impl Stage {
    fn new(controller: Option<Uid>) -> Self {
        let counter = Rc::new(Counter {
            bench: Bench {
                rest: Rest::Endless,
                ..Bench::new(Setting::Simulated)
            },
            file: RefCell::new(ClusterFile::Matches),
            controller: Cell::new(controller),
            informed_by: Cell::default(),
            prepared: RefCell::default(),
            asked: RefCell::default(),
            replies: RefCell::default(),
            abandoned: Rc::default(),
            change: RefCell::default(),
            accepted: Cell::default(),
        });
        let registration = Registration::new(Clerk(counter.clone()), TIMEOUT);
        let mut stage = Self {
            counter,
            work: registration.run().boxed_local(),
        };
        stage.go_on();
        stage
    }

    fn go_on(&mut self) {
        assert!(self.work.as_mut().now_or_never().is_none());
    }

    fn change(&mut self) {
        self.counter.change.take().settle(Ok(()));
        self.go_on();
    }

    fn generations(&self) -> Vec<i64> {
        let prepared = self.counter.prepared.borrow();
        prepared.iter().map(|(generation, _)| *generation).collect()
    }
}

fn mismatch() -> ClusterFile {
    ClusterFile::Differs(Mismatch {
        file: "fdb.cluster".to_owned(),
        stored: "stored".to_owned(),
        current: "current".to_owned(),
    })
}

#[test]
fn the_first_registration_always_asks_for_the_database_info() {
    let mut stage = Stage::new(Some(CONTROLLER));
    let counter = stage.counter.clone();
    counter.informed_by.set(CONTROLLER);
    stage.change();
    counter.controller.set(Some(SUCCESSOR));
    stage.change();
    assert_eq!(
        *counter.asked.borrow(),
        [
            DatabaseInfo::Wanted,
            DatabaseInfo::Held,
            DatabaseInfo::Wanted
        ]
    );
    assert_eq!(stage.generations(), [0, 1, 2]);
    assert_eq!(
        counter.bench.details(0),
        [
            "CCID=0000000000000005",
            "Generation=1",
            "RecoveredDiskFiles=0",
            "ClusterId=[not set]"
        ]
    );
}

#[test]
fn a_registration_without_a_controller_is_not_the_first() {
    let mut stage = Stage::new(None);
    let counter = stage.counter.clone();
    counter.informed_by.set(CONTROLLER);
    counter.controller.set(Some(CONTROLLER));
    stage.change();
    assert_eq!(*counter.asked.borrow(), [DatabaseInfo::Wanted]);
    assert_eq!(stage.generations(), [0, 1]);
}

#[test]
fn an_accepted_registration_starts_the_next_one() {
    let mut stage = Stage::new(Some(CONTROLLER));
    let counter = stage.counter.clone();
    counter.replies.borrow_mut().remove(0).settle(Ok(()));
    stage.go_on();
    assert_eq!(counter.accepted.get(), 1);
    assert_eq!(
        counter.bench.kinds(),
        ["WorkerRegister", "WorkerRegisterReply", "WorkerRegister"]
    );
    assert_eq!(
        counter.bench.details(1),
        ["CCID=0000000000000005", "ProcessClass=storage"]
    );
}

#[test]
fn an_open_request_is_given_up_only_after_the_next_one_is_sent() {
    let stage = Stage::new(Some(CONTROLLER));
    let counter = stage.counter.clone();
    let given_up_before_asking = Rc::new(RefCell::new(Vec::new()));
    let Stage { mut work, .. } = stage;
    counter.change.take().settle(Ok(()));
    assert_eq!(counter.abandoned.get(), 0);
    assert!(work.as_mut().now_or_never().is_none());
    given_up_before_asking
        .borrow_mut()
        .push(counter.asked.borrow().len());
    assert_eq!(*given_up_before_asking.borrow(), [2]);
    assert_eq!(counter.abandoned.get(), 1);
}

#[test]
fn an_unknown_controller_is_complained_about_after_the_timeout() {
    let impatient = Counter {
        bench: Bench::new(Setting::Simulated),
        file: RefCell::new(ClusterFile::Matches),
        controller: Cell::new(None),
        informed_by: Cell::default(),
        prepared: RefCell::default(),
        asked: RefCell::default(),
        replies: RefCell::default(),
        abandoned: Rc::default(),
        change: RefCell::default(),
        accepted: Cell::default(),
    };
    let patient = impatient.bench.pauses.clone();
    let counter = Rc::new(impatient);
    counter.bench.rests.set(2);
    let mut work = Registration::new(Clerk(counter.clone()), TIMEOUT)
        .run()
        .boxed_local();
    assert!(work.as_mut().now_or_never().is_none());
    assert_eq!(*patient.borrow(), [TIMEOUT; 3]);
    assert_eq!(
        counter.bench.kinds(),
        ["WorkerRegisterTimeout", "WorkerRegisterTimeout"]
    );
    assert_eq!(counter.bench.severities(), [Severity::Warning; 2]);
    assert_eq!(counter.bench.details(0), ["WaitTime=0"]);
}

#[test]
fn a_wrong_cluster_file_is_an_alarm_after_five_minutes() {
    let mut stage = Stage::new(None);
    let counter = stage.counter.clone();
    let mut at = |time: f64, file: ClusterFile| {
        counter.bench.clock.set(time);
        counter.file.replace(file);
        stage.change();
    };
    at(10.0, mismatch());
    at(310.0, mismatch());
    at(310.5, mismatch());
    at(311.0, ClusterFile::Matches);
    at(700.0, mismatch());
    assert_eq!(
        counter.bench.severities(),
        [
            Severity::Warning,
            Severity::Warning,
            Severity::Alarm,
            Severity::Warning
        ]
    );
    assert_eq!(
        counter.bench.details(0),
        [
            "ClusterFile=fdb.cluster",
            "StoredConnectionString=stored",
            "CurrentConnectionString=current"
        ]
    );
    assert_eq!(counter.prepared.borrow()[1], (1, mismatch()));
}
