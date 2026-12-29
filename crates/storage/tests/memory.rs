#[allow(dead_code)]
mod machine;

use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::fault::Fault;
use crustacean_storage::{
    batch::Journaling,
    checksum::Checksum,
    journal::Journal,
    location::Location,
    memory::{LogEnding, MemoryStore, Settings},
    page::PAGE_SIZE,
    queue::DiskQueue,
    record::{Kind, Record},
    replay::Replay,
    ring::{Disposal, Paths, Tuning},
    snapshot::{Compression, Replacement},
    table::{Change, Extent, Limits, Order, Table},
};
use futures::FutureExt;
use machine::{Dice, Disk, Machine, for_each_seed};

const PAGE: i64 = PAGE_SIZE as i64;
const PLENTY: Limits = Limits {
    rows: usize::MAX,
    bytes: i64::MAX,
};

type Rows = BTreeMap<Bytes, Bytes>;

struct Session {
    queue: Rc<DiskQueue<Machine>>,
    store: Rc<MemoryStore<Machine>>,
}

impl Session {
    fn open(machine: &Machine, settings: Settings) -> Self {
        let queue = DiskQueue::new(
            machine.clone(),
            Paths {
                stem: "store-".to_owned(),
                extension: "fdq".to_owned(),
            },
            Checksum::Crc32c,
            Tuning {
                extension: 10 * PAGE,
                shrinkage: 20 * PAGE,
                longest_truncate: 40 * PAGE,
                hard_limit: 8 * PAGE,
                removal_step: 4 * PAGE,
                removal_interval: 1.0,
                alarming_size: None,
            },
        );
        let journal = Journal::new(queue.clone(), None);
        Self {
            store: MemoryStore::open(machine.clone(), journal, settings),
            queue,
        }
    }

    fn rows(&self) -> Rows {
        self.store
            .scan(&KeyRange::everything(), PLENTY, Order::Ascending)
            .rows
            .into_iter()
            .map(|row| (row.key, row.value))
            .collect()
    }

    fn close(self) {
        self.store.close();
        self.queue.close(Disposal::Keep);
    }
}

fn settings() -> Settings {
    Settings {
        memory_limit: 1 << 30,
        replacement_bytes: 1000,
        refresh_interval: 1.0,
        journaling: Journaling::On,
        replacement: Replacement::Settled,
        ending: LogEnding::Ragged,
        compression: Compression::Deltas,
    }
}

fn key(dice: &Dice) -> Bytes {
    let prefix = ["", "a", "account/", "account/long/shared/prefix/"][dice.below(4) as usize];
    format!("{prefix}{:03}", dice.below(120)).into()
}

fn value(dice: &Dice) -> Bytes {
    let length = match dice.below(12) {
        0 => dice.below(3 * PAGE as u64),
        1..5 => 0,
        _ => dice.below(90),
    };
    (0..length).map(|_| dice.roll() as u8).collect()
}

fn range(dice: &Dice) -> KeyRange {
    let (first, second) = (key(dice), key(dice));
    KeyRange::new(first.clone().min(second.clone()), first.max(second)).expect("ordered")
}

fn apply(rows: &mut Rows, change: &Change) {
    match change {
        Change::Set { key, value } => {
            rows.insert(key.clone(), value.clone());
        }
        Change::Clear(range) => rows.retain(|key, _| key < range.begin() || key >= range.end()),
        Change::ClearToEnd { from } => rows.retain(|key, _| key < from),
    }
}

struct Model {
    rows: Rows,
    versions: Vec<Rows>,
    durable: Rc<RefCell<usize>>,
}

impl Model {
    fn starting_with(rows: Rows) -> Self {
        Self {
            versions: vec![rows.clone()],
            rows,
            durable: Rc::default(),
        }
    }

    fn check_recovery(&self, recovered: &Rows) {
        let durable = *self.durable.borrow();
        assert!(
            self.versions[durable..].contains(recovered),
            "recovery returns a committed state no older than the last acknowledged one"
        );
    }

    fn change(&mut self, machine: &Machine, session: &Session) {
        let dice = &machine.dice;
        let change = match dice.below(8) {
            0 => Change::Clear(range(dice)),
            _ => Change::Set {
                key: key(dice),
                value: value(dice),
            },
        };
        apply(&mut self.rows, &change);
        session.store.change(change);
    }

    fn commit(&mut self, machine: &Machine, session: &Session) {
        let version = self.versions.len();
        self.versions.push(self.rows.clone());
        let (durable, commit) = (self.durable.clone(), session.store.clone().commit());
        machine.wait_later(Box::pin(async move {
            commit.await.expect("commits succeed");
            let mut durable = durable.borrow_mut();
            *durable = version.max(*durable);
        }));
    }
}

fn exercise(seed: u64, settings: Settings) {
    let dice = Dice::seeded(seed);
    let mut machine = Machine::new(dice.clone());
    let mut model = Model::starting_with(Rows::new());
    for _ in 0..8 {
        if machine.file_names().len() == 1 {
            machine = Machine::new(dice.clone());
        }
        let session = Session::open(&machine, settings);
        machine
            .wait_for(Box::pin(session.store.recovered()))
            .expect("the store recovers");
        let recovered = session.rows();
        model.check_recovery(&recovered);
        model = Model::starting_with(recovered);
        for _ in 0..dice.below(150) {
            match dice.below(10) {
                0..6 => model.change(&machine, &session),
                6 => model.commit(&machine, &session),
                7 => assert_eq!(session.rows(), model.rows),
                _ => {
                    machine.step();
                }
            }
        }
        if dice.one_in(3) {
            model.commit(&machine, &session);
            machine.settle();
        }
        if dice.one_in(3) {
            session.close();
            machine.settle();
        }
        assert!(machine.errors().is_empty(), "{:?}", machine.errors());
        machine = machine.crash();
    }
}

#[test]
fn committed_rows_survive_crashes() {
    for_each_seed(1..=250, |seed| exercise(seed, settings()));
}

#[test]
fn rows_survive_crashes_while_contents_are_replaced() {
    for_each_seed(1..=100, |seed| {
        exercise(
            seed,
            Settings {
                replacement: Replacement::Underway,
                compression: Compression::WholeKeys,
                ..settings()
            },
        );
    });
}

#[test]
fn changes_made_before_recovery_finishes_are_kept() {
    let machine = Machine::new(Dice::seeded(3));
    let session = Session::open(&machine, settings());
    session.store.change(Change::Set {
        key: Bytes::from_static(b"early"),
        value: Bytes::from_static(b"bird"),
    });
    machine
        .wait_for(Box::pin(session.store.clone().commit()))
        .expect("the commit waits for recovery");
    assert_eq!(
        session.store.get(b"early"),
        Some(Bytes::from_static(b"bird"))
    );
}

#[test]
fn closing_during_recovery_answers_whoever_waits() {
    let machine = Machine::new(Dice::seeded(5));
    let session = Session::open(&machine, settings());
    let (recovered, store) = (session.store.recovered(), session.store.clone());
    let mut commit = Box::pin(store.commit());
    assert_eq!((&mut commit).now_or_never(), None);
    assert_eq!(recovered.outcome(), None);
    session.store.close();
    assert_eq!(recovered.outcome(), Some(Err(Fault::CANCELLED)));
    assert_eq!(commit.now_or_never(), Some(Err(Fault::CANCELLED)));
}

#[test]
fn a_store_without_journaling_writes_nothing() {
    let machine = Machine::new(Dice::seeded(4));
    let session = Session::open(
        &machine,
        Settings {
            journaling: Journaling::Off,
            ..settings()
        },
    );
    machine
        .wait_for(Box::pin(session.store.recovered()))
        .expect("the store recovers");
    let before = session.queue.next_push();
    session.store.change(Change::Set {
        key: Bytes::from_static(b"key"),
        value: Bytes::from_static(b"value"),
    });
    machine
        .wait_for(Box::pin(session.store.clone().commit()))
        .expect("the commit succeeds");
    assert_eq!(session.queue.next_push(), before);
    assert_eq!(
        session.store.get(b"key"),
        Some(Bytes::from_static(b"value"))
    );
}

#[test]
fn scans_respect_their_limits() {
    let machine = Machine::new(Dice::seeded(6));
    let session = Session::open(&machine, settings());
    machine
        .wait_for(Box::pin(session.store.recovered()))
        .expect("the store recovers");
    (0..10_u8).for_each(|index| {
        session.store.change(Change::Set {
            key: Bytes::from(vec![index]),
            value: Bytes::from_static(b"abc"),
        });
    });
    let range = KeyRange::new(Bytes::from_static(&[2]), Bytes::from_static(&[8])).expect("ordered");
    let scan = |rows, bytes, order| {
        let scan = session.store.scan(&range, Limits { rows, bytes }, order);
        let keys: Vec<u8> = scan.rows.iter().map(|row| row.key[0]).collect();
        (keys, scan.extent)
    };
    assert_eq!(
        scan(100, 1000, Order::Ascending),
        (vec![2, 3, 4, 5, 6, 7], Extent::Exhausted)
    );
    assert_eq!(
        scan(2, 1000, Order::Descending),
        (vec![7, 6], Extent::Limited)
    );
    assert_eq!(
        scan(100, 29, Order::Ascending),
        (vec![2, 3], Extent::Limited)
    );
    assert_eq!(scan(0, 1000, Order::Ascending), (vec![], Extent::Exhausted));
}

#[test]
fn a_full_store_never_commits() {
    let machine = Machine::new(Dice::seeded(7));
    let session = Session::open(
        &machine,
        Settings {
            memory_limit: 0,
            ..settings()
        },
    );
    let finished: Rc<RefCell<Option<Result<(), Fault>>>> = Rc::default();
    let (slot, commit) = (finished.clone(), session.store.clone().commit());
    machine.wait_later(Box::pin(async move {
        let outcome = commit.await;
        *slot.borrow_mut() = Some(outcome);
    }));
    machine.settle();
    assert!(finished.borrow().is_none());
}

#[test]
fn a_failed_assertion_below_a_commit_fails_the_commit() {
    let machine = Machine::new(Dice::seeded(5));
    let session = Session::open(&machine, settings());
    machine
        .wait_for(Box::pin(session.store.recovered()))
        .expect("a new store opens");
    machine.turn(Disk::Broken);
    let dice = Dice::seeded(6);
    session.store.change(Change::Set {
        key: key(&dice),
        value: value(&dice),
    });
    let commit = session.store.clone().commit();
    assert_eq!(machine.wait_for(Box::pin(commit)), Err(Fault::INTERNAL));
}

#[test]
fn a_second_pass_goes_on_where_the_first_had_recovered() {
    let survivors = |resume: &'static [u8]| {
        let mut table = Table::default();
        let mut replay = Replay::starting_at(Location::UNKNOWN, Bytes::from_static(resume));
        let record = |kind, first: &'static [u8], second: &'static [u8]| Record {
            kind,
            first: Bytes::from_static(first),
            second: Bytes::from_static(second),
        };
        [
            record(Kind::Set, b"a", b"1"),
            record(Kind::SnapshotItem, b"k", b"2"),
            record(Kind::Commit, b"", b""),
        ]
        .into_iter()
        .for_each(|record| {
            replay
                .accept(record, Location::UNKNOWN, &mut table)
                .expect("a record in order");
        });
        let kept = [b"a".as_slice(), b"k"].map(|key| table.get(key).is_some());
        (kept, replay.committed().resume.clone())
    };
    let next = Bytes::from_static(b"k\0");
    assert_eq!(survivors(b""), ([false, true], next.clone()));
    assert_eq!(survivors(b"z"), ([true, true], next));
}
