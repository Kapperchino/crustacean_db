#[path = "bench/archive.rs"]
mod archive;
#[path = "bench/mod.rs"]
mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use archive::{Archive, Deed, PROTOCOL};
use bench::Bench;
use bytes::Bytes;
use crustacean_backup::{
    database::{Dialect, Privilege, Row},
    keys::{Job, Jobs, STARTED, WorkerStatus, progress_of},
    progress::{Epoch, Span},
    uid::Uid,
};
use crustacean_cluster_controller::{
    amendment::{Amendment, Constitution, watch_configuration},
    announcement::Announcement,
    disturbance::{Lookout, Recovery, relay_disturbances},
    garrison::{Garrison, Posting, recruit_backup_workers},
    incumbents::Stage,
    publication::{Edition, Gazette, publish_logs},
    records::{Connection, Records},
    refusal::Refusal,
    reign::Tenure,
    relocation::{Chancery, Petitioner, relocate_coordinators},
};
use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Operation, Setting},
};
use futures::{FutureExt, executor::block_on, future::ready};

const LOGS: &[u8] = b"\xff/logs";
const REDUNDANCY: &[u8] = b"\xff/conf/storage_replicas";

fn bench(naps: usize) -> Bench {
    Bench::seeded(3, Setting::Simulated).resting(naps)
}

fn done() -> Operation<()> {
    ready(Ok(())).boxed_local()
}

struct Tower {
    remaining: Cell<usize>,
    registered: Rc<Cell<usize>>,
}

impl Lookout for Tower {
    fn disturbance(&self) -> Operation<()> {
        self.remaining.set(self.remaining.get() - 1);
        done()
    }

    fn recovery(&self) -> Recovery {
        match self.remaining.get() {
            0 => Recovery::Complete,
            _ => Recovery::Underway,
        }
    }

    fn register(&self) {
        self.registered.set(self.registered.get() + 1);
    }
}

#[test]
fn disturbances_register_the_recovery_until_it_is_complete() {
    let registered = Rc::new(Cell::new(0));
    let tower = Tower {
        remaining: Cell::new(3),
        registered: registered.clone(),
    };
    assert_eq!(block_on(relay_disturbances(tower)), Ok(()));
    assert_eq!(registered.get(), 2);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Act {
    Resigned,
    AwaitedWrite,
    WroteFinal,
    Relocated,
    Refused(ErrorCode),
}

#[derive(Clone)]
struct Office {
    host: Bench,
    petitioner: Petitioner,
    tenure: Tenure,
    writes: Rc<Cell<usize>>,
    recovery: Recovery,
    outcome: Result<(), Fault>,
    acts: Rc<RefCell<Vec<Act>>>,
}

impl Office {
    fn new(outcome: Result<(), Fault>) -> Self {
        Self {
            host: bench(5),
            petitioner: Petitioner::Subject,
            tenure: Tenure::Continuing,
            writes: Rc::new(Cell::new(2)),
            recovery: Recovery::Underway,
            outcome,
            acts: Rc::default(),
        }
    }

    fn act(&self, act: Act) {
        self.acts.borrow_mut().push(act);
    }

    fn run(&self) -> Result<(), Fault> {
        block_on(relocate_coordinators(self.clone()))
    }
}

impl Chancery for Office {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }

    fn petition(&self) -> Operation<()> {
        done()
    }

    fn admit(&self) -> Petitioner {
        self.petitioner
    }

    fn tenure(&self) -> Tenure {
        self.tenure
    }

    fn resign(&self) {
        self.act(Act::Resigned);
    }

    fn unfinished_write(&self) -> Option<Operation<()>> {
        let left = self.writes.get().checked_sub(1)?;
        self.writes.set(left);
        self.act(Act::AwaitedWrite);
        Some(done())
    }

    fn recovery(&self) -> Recovery {
        self.recovery
    }

    fn write_final_generation(&self) -> Operation<()> {
        self.act(Act::WroteFinal);
        done()
    }

    fn relocate(&self) -> Operation<()> {
        self.act(Act::Relocated);
        ready(self.outcome).boxed_local()
    }

    fn refuse(&self, fault: Fault) {
        self.act(Act::Refused(fault.code));
    }
}

const MOVED: Fault = Fault::genuine(ErrorCode(1027));

#[test]
fn coordinators_move_once_every_earlier_state_is_written() {
    let office = Office::new(Err(MOVED));
    assert_eq!(office.run(), Err(MOVED));
    let expected = [
        Act::Resigned,
        Act::AwaitedWrite,
        Act::AwaitedWrite,
        Act::WroteFinal,
        Act::Relocated,
        Act::Refused(MOVED.code),
    ];
    assert_eq!(*office.acts.borrow(), expected);
}

#[test]
fn a_complete_recovery_needs_no_final_state() {
    let office = Office {
        recovery: Recovery::Complete,
        ..Office::new(Ok(()))
    };
    assert_eq!(office.run(), Err(Fault::INTERNAL));
    assert!(!office.acts.borrow().contains(&Act::WroteFinal));
}

#[test]
fn a_cancelled_move_answers_nobody() {
    let office = Office::new(Err(Fault::CANCELLED));
    assert_eq!(office.run(), Err(Fault::CANCELLED));
    assert_eq!(office.acts.borrow().last(), Some(&Act::Relocated));
}

#[test]
fn strangers_and_resigned_controllers_move_nothing() {
    let stranger = Office {
        petitioner: Petitioner::Stranger,
        ..Office::new(Ok(()))
    };
    assert_eq!(stranger.run(), Err(MOVED));
    assert!(stranger.acts.borrow().is_empty());
    let resigned = Office {
        tenure: Tenure::Resigning,
        ..Office::new(Ok(()))
    };
    assert_eq!(resigned.run(), Err(Refusal::Restart.into()));
    assert!(resigned.acts.borrow().is_empty());
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Entry {
    Proposed(Vec<Row>),
    Amended,
    Resigned,
    Posted(usize, Posting),
    Enlisted(Vec<Uid>),
    Registered,
}

#[derive(Clone)]
struct Hall {
    archive: Archive,
    amendment: Amendment,
    stage: Stage,
    workers: usize,
    epochs: Vec<(Epoch, Span)>,
    journal: Rc<RefCell<Vec<Entry>>>,
}

impl Hall {
    fn over(archive: Archive) -> Self {
        Self {
            archive,
            amendment: Amendment::Needed,
            stage: Stage::FullyRecovered,
            workers: 2,
            epochs: Vec::new(),
            journal: Rc::default(),
        }
    }

    fn enter(&self, entry: Entry) {
        self.journal.borrow_mut().push(entry);
    }
}

impl Records for Hall {
    type Host = Bench;
    type Database = Archive;

    fn host(&self) -> &Bench {
        &self.archive.bench
    }

    fn database(&self, connection: Connection) -> Archive {
        self.archive.database(connection)
    }

    fn unique_id(&self) -> Uid {
        self.archive.unique_id()
    }

    fn protocol(&self) -> u64 {
        PROTOCOL
    }

    fn row_limit(&self) -> usize {
        self.archive.row_limit()
    }
}

impl Constitution for Hall {
    fn propose(&self, rows: &[Row]) -> Result<Amendment, Fault> {
        self.enter(Entry::Proposed(rows.to_vec()));
        Ok(self.amendment)
    }

    fn stage(&self) -> Stage {
        self.stage
    }

    fn resign(&self) {
        self.enter(Entry::Resigned);
    }

    fn amend(&self) {
        self.enter(Entry::Amended);
    }
}

fn configured(changes: usize) -> Archive {
    Archive::new(bench(9))
        .changing(changes)
        .with(REDUNDANCY, b"3")
}

#[test]
fn a_changed_configuration_is_adopted_and_five_keys_are_watched() {
    let hall = Hall::over(configured(5));
    let outcome = block_on(watch_configuration(hall.clone()));
    assert_eq!(outcome, Err(Fault::CANCELLED));
    let row = Row {
        key: Bytes::from_static(REDUNDANCY),
        value: Bytes::from_static(b"3"),
    };
    let round = [Entry::Proposed(vec![row]), Entry::Amended];
    assert_eq!(*hall.journal.borrow(), [round.clone(), round].concat());
    let deeds = hall.archive.deeds();
    let expected = [
        Deed::Discard,
        Deed::Begin(Dialect::ReadsItsWrites),
        Deed::Claim(Privilege::SystemKeys),
    ];
    assert_eq!(deeds[..3], expected);
    let watched = |deed: &&Deed| matches!(deed, Deed::Watch(_));
    assert_eq!(deeds.iter().filter(watched).count(), 10);
    let begun = |deed: &&Deed| matches!(deed, Deed::Begin(_));
    assert_eq!(deeds.iter().filter(begun).count(), 2);
}

#[test]
fn a_dismissed_watch_lets_go_of_its_keys_before_its_transaction() {
    let hall = Hall::over(configured(0).unchanging());
    let mut watching = Box::pin(watch_configuration(hall.clone()));
    assert_eq!((&mut watching).now_or_never(), None);
    hall.archive.deeds();
    drop(watching);
    let deeds = hall.archive.deeds();
    let forgotten = |deed: &Deed| matches!(deed, Deed::Forget(_));
    assert!(deeds[..5].iter().all(forgotten));
    assert_eq!(deeds[5..], [Deed::End]);
}

#[test]
fn a_configuration_changed_before_the_logs_are_recruited_restarts_the_controller() {
    [
        Stage::AcceptingCommits,
        Stage::StorageRecovered,
        Stage::WritingState,
    ]
    .into_iter()
    .for_each(|stage| {
        let hall = Hall {
            stage,
            ..Hall::over(configured(0))
        };
        let outcome = block_on(watch_configuration(hall.clone()));
        assert_eq!(outcome, Err(Refusal::Restart.into()));
        assert_eq!(hall.journal.borrow().last(), Some(&Entry::Resigned));
    });
}

impl Garrison for Hall {
    type Recruit = Uid;

    fn workers(&self) -> usize {
        self.workers
    }

    fn preparation(&self) -> f64 {
        2.0
    }

    fn epoch(&self) -> Epoch {
        Epoch(9)
    }

    fn old_epochs(&self) -> Vec<(Epoch, Span)> {
        self.epochs.clone()
    }

    fn router_tags(&self) -> i32 {
        3
    }

    fn start(&self) -> Result<Version, Fault> {
        Ok(Version(900))
    }

    fn post(&self, worker: usize, posting: &Posting) -> Uid {
        self.enter(Entry::Posted(worker, *posting));
        posting.id
    }

    fn enlist(&self, recruits: &[Uid]) -> Operation<()> {
        self.enter(Entry::Enlisted(recruits.to_vec()));
        done()
    }

    fn register(&self) {
        self.enter(Entry::Registered);
    }
}

fn router(id: u16) -> Tag {
    Tag {
        locality: Locality::LOG_ROUTER,
        id,
    }
}

fn jobs(version: i64) -> Bytes {
    let job = |half, version| Job {
        id: Uid([half, 0]),
        version: Version(version),
    };
    Bytes::from(&Jobs(vec![job(1, version + 50), job(2, version)]))
}

fn saved(epoch: u64, tag: u16, version: i64) -> Bytes {
    Bytes::from(&WorkerStatus {
        epoch: Epoch(epoch),
        version: Version(version),
        tag: router(tag),
        total_tags: 2,
    })
}

fn epoch(epoch: u64, begin: i64, end: i64) -> (Epoch, Span) {
    let span = Span {
        router_tags: 2,
        begin: Version(begin),
        end: Version(end),
    };
    (Epoch(epoch), span)
}

fn postings(hall: &Hall) -> Vec<(usize, Posting)> {
    let journal = hall.journal.borrow();
    let posted = journal.iter().filter_map(|entry| match entry {
        Entry::Posted(worker, posting) => Some((*worker, *posting)),
        _ => None,
    });
    posted.collect()
}

#[test]
fn backup_workers_cover_this_epoch_and_what_earlier_ones_left() {
    let archive = Archive::new(bench(1))
        .with(STARTED, &jobs(150))
        .with(&progress_of(Uid([5, 5])), &saved(7, 0, 420));
    let hall = Hall {
        epochs: vec![epoch(6, 100, 151), epoch(7, 151, 500)],
        ..Hall::over(archive)
    };
    assert_eq!(block_on(recruit_backup_workers(hall.clone())), Ok(()));
    let posted = postings(&hall);
    let seen: Vec<(usize, u64, u16, i64, Option<i64>)> = posted
        .iter()
        .map(|(worker, posting)| {
            assert_eq!(posting.epoch, Epoch(9));
            let end = posting.end.map(|end| end.0);
            (
                *worker,
                posting.backup_epoch.0,
                posting.tag.id,
                posting.start.0,
                end,
            )
        })
        .collect();
    let expected = [
        (0, 9, 0, 900, None),
        (1, 9, 1, 900, None),
        (0, 9, 2, 900, None),
        (1, 7, 0, 421, Some(499)),
        (0, 7, 1, 151, Some(499)),
    ];
    assert_eq!(seen, expected);
    assert_eq!(
        hall.archive
            .bench
            .said(c"SkipBackupRecruitment", c"OldEpoch"),
        ["6"]
    );
    assert_eq!(
        hall.archive.bench.said(c"MinBackupVersion", c"Version"),
        ["150"]
    );
    assert_eq!(
        hall.archive.bench.said(c"GotBackupStartKey", c"Version2"),
        ["150"]
    );
    let ids = posted.iter().map(|(_, posting)| posting.id).collect();
    let journal = hall.journal.borrow();
    assert_eq!(journal[5..], [Entry::Enlisted(ids), Entry::Registered]);
}

#[test]
fn without_a_running_backup_only_this_epoch_is_covered() {
    let hall = Hall {
        epochs: vec![epoch(7, 100, 500)],
        ..Hall::over(Archive::new(bench(1)))
    };
    assert_eq!(block_on(recruit_backup_workers(hall.clone())), Ok(()));
    assert_eq!(postings(&hall).len(), 3);
    let bench = &hall.archive.bench;
    assert_eq!(bench.said(c"MinBackupVersion", c"Version"), ["-1"]);
    assert!(bench.kinds().contains(&c"EmptyBackupStartKey"));
}

#[test]
fn a_backup_needs_workers() {
    let hall = Hall {
        workers: 0,
        ..Hall::over(Archive::new(bench(1)))
    };
    assert_eq!(block_on(recruit_backup_workers(hall)), Err(Fault::INTERNAL));
}

struct Paper(RefCell<VecDeque<Edition>>);

impl Gazette for Paper {
    fn edition(&self, _published: &Bytes) -> Result<Edition, Fault> {
        let next = self.0.borrow_mut().pop_front();
        next.ok_or(Fault::INTERNAL)
    }

    fn logs(&self) -> Bytes {
        Bytes::from_static(b"new logs")
    }
}

fn published(archive: &Archive, editions: &[Edition]) -> Result<(), Fault> {
    let paper = Paper(RefCell::new(editions.iter().copied().collect()));
    block_on(publish_logs(paper, archive.clone()))
}

#[test]
fn only_the_recovery_that_owns_the_published_logs_replaces_them() {
    let archive = Archive::new(bench(1))
        .with(LOGS, b"old logs")
        .conflicting(1);
    assert_eq!(published(&archive, &[Edition::Known; 2]), Ok(()));
    assert_eq!(archive.row(LOGS), Some(Bytes::from_static(b"new logs")));
    assert_eq!(archive.deeds()[0], Deed::Begin(Dialect::Native));
    let foreign = Archive::new(bench(1)).with(LOGS, b"their logs");
    assert_eq!(published(&foreign, &[Edition::Foreign]), Ok(()));
    assert_eq!(foreign.row(LOGS), Some(Bytes::from_static(b"their logs")));
    let missing = Archive::new(bench(1));
    let outcome = published(&missing, &[Edition::Known]);
    assert_eq!(outcome, Err(Fault::INTERNAL));
}

#[test]
fn each_announcement_has_its_own_name() {
    let names: Vec<&str> = (0..13)
        .map(|code| Announcement::try_from(code).map(Announcement::name))
        .collect::<Result<_, _>>()
        .expect("thirteen kinds are known");
    assert_eq!(names[4], "RecoveryRecruitingInitialStorageServer");
    assert_eq!(names[8], "RecoverySnapshotCheck");
    let distinct: std::collections::BTreeSet<&str> = names.iter().copied().collect();
    assert_eq!(distinct.len(), 13);
    assert_eq!(Announcement::try_from(13), Err(Refusal::Contradiction));
}
