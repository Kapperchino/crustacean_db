use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    net::{IpAddr, Ipv4Addr},
    ops::Deref,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
    promise::Promise,
};
use crustacean_shard_movement::{
    database::{Database, Dialect, Transaction},
    identity::Id,
    jobs::Job,
    keyspace::{COORDINATORS, WRITE_RECOVERY},
    reasons::{
        COORDINATOR_SNAPSHOT_FAILED, DUPLICATE_SNAPSHOT, LOG_SNAPSHOT_FAILED, OPERATION_FAILED,
        POPS_NOT_HELD, REQUEST_MAYBE_DELIVERED, SNAPSHOT_DURING_RECOVERY, STORAGE_SNAPSHOT_FAILED,
        TIMED_OUT,
    },
    snapshot::{
        cast::{Address, Billing, Calling, Cast, Part},
        ledger::Ledger,
        studio::{Consent, Depot, Pops, Snapshot, SnapshotRules, Staff, Studio},
    },
    tuning::Switch,
};

use crate::{
    clock::Clock,
    registry::{FakeMover, FakeTransaction},
    trial::{Trial, finish},
};

const UNREACHABLE: ErrorCode = ErrorCode(1012);
const LONGEST: f64 = 70.0;
const REMEMBERED: f64 = 5.0;
const LOGS: [u64; 2] = [20, 21];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Deed {
    Switched(Switch),
    Pops(u64, Pops),
    Captured(u64, Part),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Trouble {
    code: ErrorCode,
    times: usize,
}

struct Set {
    clock: Clock,
    mover: FakeMover,
    rules: SnapshotRules,
    paused_by: Cell<Option<Id>>,
    recovery: RefCell<Promise<()>>,
    troubles: RefCell<BTreeMap<(u64, Part), Trouble>>,
    pops_trouble: Cell<Option<ErrorCode>>,
    slowness: Cell<f64>,
    absent: Cell<u64>,
    deeds: RefCell<Vec<Deed>>,
}

#[derive(Clone)]
struct FakeStudio(Rc<Set>);

impl Deref for FakeStudio {
    type Target = Set;

    fn deref(&self) -> &Set {
        &self.0
    }
}

fn address(number: u64) -> Address {
    Address {
        flags: 0,
        host: IpAddr::V4(Ipv4Addr::new(10, 0, 0, number as u8)),
        port: 4500,
    }
}

impl FakeStudio {
    fn new(trial: &Trial) -> Self {
        let studio = Self(Rc::new(Set {
            clock: trial.clock.clone(),
            mover: trial.mover.clone(),
            rules: SnapshotRules {
                longest: LONGEST,
                remembered: REMEMBERED,
                first_backoff: 0.1,
                retries: 3,
                storage_tolerance: 1,
                coordinator_tolerance: 1,
                everyone: Switch::Off,
            },
            paused_by: Cell::default(),
            recovery: RefCell::default(),
            troubles: RefCell::default(),
            pops_trouble: Cell::default(),
            slowness: Cell::new(0.1),
            absent: Cell::default(),
            deeds: RefCell::default(),
        }));
        trial.clock.calm();
        let mover = trial.mover.clone();
        let noted = Job::start(async move {
            let transaction = mover.begin(Dialect::Native);
            let key = Bytes::from_static(COORDINATORS);
            transaction.set(&key, &Bytes::from_static(b"cluster"));
            transaction.commit().await
        });
        finish(&trial.clock, &noted).expect("the coordinators are noted");
        studio
    }

    fn trouble(&self, worker: u64, part: Part, code: ErrorCode, times: usize) {
        let trouble = Trouble { code, times };
        self.troubles.borrow_mut().insert((worker, part), trouble);
    }

    fn note(&self, deed: Deed) {
        self.deeds.borrow_mut().push(deed);
    }

    fn deeds(&self) -> Vec<Deed> {
        self.deeds.borrow().clone()
    }

    fn captured(&self, part: Part) -> Vec<u64> {
        let deeds = self.deeds();
        let captured = deeds.iter().filter_map(|deed| match deed {
            Deed::Captured(worker, found) if *found == part => Some(*worker),
            _ => None,
        });
        captured.collect()
    }

    fn released(&self) -> usize {
        let deeds = self.deeds();
        let released = deeds
            .iter()
            .filter(|deed| matches!(deed, Deed::Pops(_, Pops::Released)));
        released.count()
    }

    fn marked(&self) -> bool {
        !self.mover.rows_under(WRITE_RECOVERY).is_empty()
    }
}

impl Hosted for FakeStudio {
    type Host = Clock;

    fn host(&self) -> &Clock {
        &self.0.clock
    }
}

impl Studio for FakeStudio {
    type Database = FakeMover;
    type Worker = u64;
    type Log = u64;

    fn rules(&self) -> &SnapshotRules {
        &self.0.rules
    }

    fn switch_distribution(&self, wanted: Switch, snapshot: Id) -> Consent {
        let owner = [Some(snapshot), None][usize::from(!wanted.is_on())];
        let consent =
            [Consent::Refused, Consent::Granted][usize::from(self.paused_by.get() == owner)];
        if consent == Consent::Granted {
            self.paused_by
                .set([Some(snapshot), None][usize::from(wanted.is_on())]);
            self.note(Deed::Switched(wanted));
        }
        consent
    }

    fn recovery(&self) -> Operation<()> {
        Box::pin(self.recovery.borrow().promised())
    }

    fn open_database(&self) -> FakeMover {
        self.mover.clone()
    }

    fn logs(&self) -> Vec<u64> {
        LOGS.to_vec()
    }

    fn log_address(&self, log: &u64) -> Address {
        address(*log)
    }

    fn set_pops(&self, log: &u64, wanted: Pops, _snapshot: Id) -> Operation<()> {
        self.note(Deed::Pops(*log, wanted));
        let trouble = self.pops_trouble.get();
        self.clock.after(0.1, move || {
            trouble.map_or(Ok(()), |code| Err(Fault::genuine(code)))
        })
    }

    fn team_size(&self, _transaction: &FakeTransaction) -> Operation<i32> {
        self.clock.soon(3)
    }

    fn depot(&self, listing: &Bytes) -> Result<Depot, Fault> {
        let id = Id::decoded(listing.first_chunk().expect("the listing names a server"));
        Ok(Depot {
            id,
            address: address(id.0[0]),
            datacenter: Some(Bytes::from_static(b"dc0")),
        })
    }

    fn staff(&self) -> Operation<Vec<Staff<u64>>> {
        let workers = (self.absent.get() + 1..=8).chain(LOGS).chain(30..33);
        let staff = workers.map(|worker| Staff {
            worker,
            address: address(worker),
            other_address: None,
            calling: Calling::Other,
        });
        self.clock.soon(staff.collect())
    }

    fn main_datacenter(&self) -> Option<Bytes> {
        Some(Bytes::from_static(b"dc0"))
    }

    fn coordinators(&self, _connection: &Bytes) -> Operation<Vec<Address>> {
        self.clock.soon((30..33).map(address).collect())
    }

    fn capture(&self, worker: &u64, part: Part, _snapshot: &Snapshot) -> Operation<()> {
        self.note(Deed::Captured(*worker, part));
        let mut troubles = self.troubles.borrow_mut();
        let trouble = troubles
            .get_mut(&(*worker, part))
            .filter(|trouble| trouble.times > 0);
        let fault = trouble.map(|trouble| {
            trouble.times -= 1;
            Fault::genuine(trouble.code)
        });
        self.clock
            .after(self.slowness.get(), move || fault.map_or(Ok(()), Err))
    }
}

type Answers = Rc<RefCell<Vec<Result<(), ErrorCode>>>>;

struct Desk {
    trial: Trial,
    studio: FakeStudio,
    ledger: Ledger<FakeStudio>,
}

impl Desk {
    fn open(seed: u64) -> Self {
        let trial = Trial::begin(seed);
        let studio = FakeStudio::new(&trial);
        let ledger = Ledger::new(studio.clone());
        Self {
            trial,
            studio,
            ledger,
        }
    }

    fn ask(&self, number: u64) -> (Job, Answers) {
        let answers = Answers::default();
        let noted = answers.clone();
        let snapshot = Snapshot {
            id: Id([number, number]),
            payload: Bytes::from_static(b"path"),
        };
        let answer = Box::new(move |answer: Result<(), Fault>| {
            noted.borrow_mut().push(answer.map_err(|fault| fault.code));
        });
        let job = Job::start(self.ledger.clone().request(snapshot, answer));
        (job, answers)
    }

    fn settle(&self, job: &Job) {
        finish(&self.trial.clock, job).expect("a request ends in order");
        assert_eq!(self.studio.paused_by.get(), None);
    }

    fn outcome(&self) -> Result<(), ErrorCode> {
        let (job, answers) = self.ask(1);
        self.settle(&job);
        let answers = answers.borrow();
        assert_eq!(answers.len(), 1);
        answers[0]
    }
}

#[test]
fn members_are_ordered_like_network_addresses() {
    let mut cast = Cast::default();
    let encrypted = Address {
        flags: 2,
        ..address(1)
    };
    let next_port = Address {
        port: 4501,
        ..address(2)
    };
    [encrypted, next_port, address(3), address(2)]
        .iter()
        .enumerate()
        .for_each(|(worker, address)| cast.give(*address, &worker, Part::Storage));
    cast.give(address(2), &9, Part::Log);
    let order = |part| -> Vec<usize> {
        let players = cast.playing(part);
        players.iter().map(|player| player.worker).collect()
    };
    assert_eq!(order(Part::Storage), [3, 1, 2, 0]);
    assert_eq!(order(Part::Log), [3]);
    assert_eq!(cast.billing(address(3)), Billing::Known);
    assert_eq!(cast.billing(address(4)), Billing::Joined);
    assert_eq!(encrypted.to_string(), "10.0.0.1:4500:tls");
}

#[test]
fn storage_is_captured_before_logs_and_logs_before_coordinators() {
    let desk = Desk::open(1);
    assert_eq!(desk.outcome(), Ok(()));
    let deeds = desk.studio.deeds();
    let stages: Vec<i32> = deeds
        .iter()
        .map(|deed| match deed {
            Deed::Switched(Switch::Off) => 0,
            Deed::Pops(_, Pops::Held) => 1,
            Deed::Captured(_, Part::Storage) => 2,
            Deed::Captured(_, Part::Log) => 3,
            Deed::Pops(_, Pops::Released) => 4,
            Deed::Captured(_, Part::Coordinator) => 5,
            Deed::Switched(Switch::On) => 6,
        })
        .collect();
    assert!(stages.is_sorted(), "{deeds:?}");
    let listed: Vec<u64> = desk.trial.listed().iter().map(|id| id.0[0]).collect();
    assert_eq!(desk.studio.captured(Part::Storage), listed);
    assert_eq!(desk.studio.captured(Part::Log), LOGS);
    assert_eq!(desk.studio.captured(Part::Coordinator), [30, 31, 32]);
    assert_eq!(desk.studio.released(), 2);
    assert!(!desk.studio.marked());
}

struct Failing {
    workers: &'static [u64],
    part: Part,
    outcome: Result<(), ErrorCode>,
}

#[test]
fn only_a_few_failures_are_tolerated() {
    let failing = |workers, part, outcome| Failing {
        workers,
        part,
        outcome,
    };
    let (storage, logs) = (Err(STORAGE_SNAPSHOT_FAILED), Err(LOG_SNAPSHOT_FAILED));
    let coordinators = Err(COORDINATOR_SNAPSHOT_FAILED);
    [
        failing(&[1], Part::Storage, Ok(())),
        failing(&[1, 2], Part::Storage, storage),
        failing(&[20], Part::Log, logs),
        failing(&[30], Part::Coordinator, Ok(())),
        failing(&[30, 31], Part::Coordinator, coordinators),
    ]
    .iter()
    .for_each(|case| {
        let desk = Desk::open(2);
        case.workers
            .iter()
            .for_each(|worker| desk.studio.trouble(*worker, case.part, UNREACHABLE, 1));
        assert_eq!(desk.outcome(), case.outcome);
        assert_eq!(desk.studio.released(), 2);
        assert_eq!(desk.studio.marked(), case.outcome.is_err());
    });
}

#[test]
fn servers_without_a_worker_count_as_failures() {
    let absent = |absent, failing: &[u64]| {
        let desk = Desk::open(2);
        desk.studio.absent.set(absent);
        failing
            .iter()
            .for_each(|worker| desk.studio.trouble(*worker, Part::Storage, UNREACHABLE, 1));
        desk.outcome()
    };
    assert_eq!(absent(1, &[]), Ok(()));
    assert_eq!(absent(1, &[2]), Err(STORAGE_SNAPSHOT_FAILED));
    assert_eq!(absent(2, &[]), Err(STORAGE_SNAPSHOT_FAILED));
}

#[test]
fn unconfirmed_requests_are_sent_again_a_few_times() {
    let lost = |times| {
        let desk = Desk::open(3);
        desk.studio
            .trouble(21, Part::Log, REQUEST_MAYBE_DELIVERED, times);
        let outcome = desk.outcome();
        let sent = desk.studio.captured(Part::Log);
        (outcome, sent.iter().filter(|log| **log == 21).count())
    };
    assert_eq!(lost(3), (Ok(()), 4));
    assert_eq!(lost(4), (Err(LOG_SNAPSHOT_FAILED), 4));
}

#[test]
fn logs_that_keep_popping_end_the_snapshot() {
    let desk = Desk::open(4);
    desk.studio.pops_trouble.set(Some(UNREACHABLE));
    assert_eq!(desk.outcome(), Err(POPS_NOT_HELD));
    assert_eq!(desk.studio.released(), 2);
    assert_eq!(desk.studio.captured(Part::Storage), Vec::<u64>::new());
}

#[test]
fn repeated_requests_share_one_snapshot() {
    let desk = Desk::open(5);
    let (first, discarded) = desk.ask(1);
    let (second, answers) = desk.ask(1);
    assert_eq!(*discarded.borrow(), [Err(DUPLICATE_SNAPSHOT)]);
    assert!(!second.is_running());
    while answers.borrow().is_empty() {
        desk.trial.clock.run_for(0.1);
    }
    let captures = desk.studio.captured(Part::Log).len();
    (0..2).for_each(|_| {
        let (again, repeated) = desk.ask(1);
        assert!(!again.is_running());
        assert_eq!(*repeated.borrow(), [Ok(())]);
    });
    desk.settle(&first);
    assert_eq!(*answers.borrow(), [Ok(())]);
    assert_eq!(*discarded.borrow(), [Err(DUPLICATE_SNAPSHOT)]);
    assert_eq!(desk.studio.captured(Part::Log).len(), captures);
    assert_eq!(desk.outcome(), Ok(()));
    assert_eq!(desk.studio.captured(Part::Log).len(), 2 * captures);
}

#[test]
fn one_snapshot_runs_at_a_time() {
    let desk = Desk::open(6);
    let (first, answers) = desk.ask(1);
    let (second, refused) = desk.ask(2);
    assert_eq!(*refused.borrow(), [Err(OPERATION_FAILED)]);
    desk.settle(&first);
    desk.settle(&second);
    assert_eq!(*answers.borrow(), [Ok(())]);
}

#[test]
fn a_recovery_or_a_long_wait_ends_the_snapshot() {
    let recovered = Desk::open(7);
    recovered.studio.slowness.set(20.0);
    let (job, answers) = recovered.ask(1);
    recovered.trial.clock.run_for(10.0);
    recovered.studio.recovery.borrow().settle(Ok(()));
    assert_eq!(*answers.borrow(), [Err(SNAPSHOT_DURING_RECOVERY)]);
    assert_eq!(recovered.studio.released(), 2);
    recovered.settle(&job);

    let slow = Desk::open(8);
    slow.studio.slowness.set(2.0 * LONGEST);
    assert_eq!(slow.outcome(), Err(TIMED_OUT));
    assert_eq!(slow.studio.released(), 2);
}

#[test]
fn distribution_resumes_when_the_snapshot_is_dropped() {
    (0..200).for_each(|seed| {
        let desk = Desk::open(seed);
        let (job, answers) = desk.ask(1);
        desk.trial
            .clock
            .run_for(desk.trial.dice.below(3000) as f64 / 1000.0);
        let begun = desk.studio.deeds().len() > 1;
        let finished = !answers.borrow().is_empty();
        drop(job);
        assert_eq!(desk.studio.paused_by.get(), None);
        let deeds = desk.studio.deeds();
        assert_eq!(deeds.last(), Some(&Deed::Switched(Switch::On)));
        assert!(!begun || finished || desk.studio.released() >= 2, "{seed}");
    });
}
