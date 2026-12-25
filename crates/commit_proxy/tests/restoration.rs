mod hall;

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_commit_proxy::{
    assembly::Place,
    proxy::Proxy,
    restoration::{DatabaseLock, Readiness, Restored, StateDesk, StatePart, receive_state},
    system::{DATABASE_LOCKED, METADATA_VERSION},
    world::{Row, StateStore},
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation, promise::Promise};
use fastrand::Rng;
use futures::FutureExt;
use hall::{Crowd, Hall, Ledger, Outcome, Slip};

#[derive(Clone)]
struct Piece {
    sequence: i64,
    place: Place,
    rows: Vec<Row>,
}

type PieceSlip = Slip<Piece, ()>;

impl StatePart for PieceSlip {
    fn sequence(&self) -> i64 {
        self.asked.sequence
    }

    fn place(&self) -> Place {
        self.asked.place
    }
}

#[derive(Clone, Copy, Default)]
enum Shelf {
    #[default]
    Intact,
    Full(Fault),
    Broken,
}

#[derive(Clone, Default)]
struct Archive {
    ready: Rc<Cell<Option<Readiness>>>,
    ciphers: Rc<RefCell<Option<Promise<()>>>>,
    kept: Rc<Cell<usize>>,
    batches: Rc<RefCell<Vec<Vec<Row>>>>,
    shelf: Rc<Cell<Shelf>>,
    restored: Rc<RefCell<Vec<Restored>>>,
}

impl StateDesk for Hall<Archive> {
    type Part = PieceSlip;

    fn readiness(&self) -> Readiness {
        self.desk.ready.get().unwrap_or(Readiness::Unready)
    }

    fn keep(&self, part: &PieceSlip) {
        self.desk.kept.set(self.desk.kept.get() + 1);
        let town = self.town();
        part.asked
            .rows
            .iter()
            .for_each(|row| town.set(&row.key, &row.value));
    }

    fn pass_on(&self, part: PieceSlip) {
        part.answered(());
    }

    fn system_ciphers(&self) -> Option<Operation<()>> {
        let ciphers = self.desk.ciphers.borrow();
        ciphers
            .as_ref()
            .map(|ciphers| ciphers.promised().boxed_local())
    }

    fn rows_from(&self, begin: &[u8]) -> Vec<Row> {
        let end = b"\xff\xff";
        let keys = crustacean_core::interval::Interval::new(begin, end).expect("keys are ordered");
        let count = self.tuning().restored_rows as usize;
        self.town().scan(keys).into_iter().take(count).collect()
    }

    fn restore(&self, rows: &[Row]) -> Result<(), Fault> {
        self.desk.batches.borrow_mut().push(rows.to_vec());
        match self.desk.shelf.get() {
            Shelf::Intact => Ok(()),
            Shelf::Full(fault) => Err(fault),
            Shelf::Broken => panic!("the shelf broke"),
        }
    }

    fn restored(&self, restored: Restored) {
        self.desk.restored.borrow_mut().push(restored);
    }
}

fn row(key: &[u8], value: &[u8]) -> Row {
    Row {
        key: Bytes::copy_from_slice(key),
        value: Bytes::copy_from_slice(value),
    }
}

fn pieces(count: i64) -> Vec<Piece> {
    (0..count)
        .map(|sequence| Piece {
            sequence,
            place: match sequence + 1 == count {
                true => Place::Last,
                false => Place::Within,
            },
            rows: vec![
                row(&[sequence as u8], b"x"),
                row(&[sequence as u8, 1], b"y"),
            ],
        })
        .collect()
}

fn vacant() -> Hall<Archive> {
    let hall: Hall<Archive> = Hall::staffed();
    let everything = crustacean_core::interval::Interval::new(b"", b"\xff\xff\xff");
    hall.town().clear(everything.expect("the keys are ordered"));
    hall
}

fn receive(hall: &Hall<Archive>, piece: &Piece, ledger: &Ledger<()>) {
    let part = Slip::new(piece.clone(), ledger);
    hall.adopt(receive_state(hall.clone(), part).boxed_local());
}

#[test]
fn the_state_is_restored_once_after_all_parts_arrived_in_any_order() {
    for seed in 0..400 {
        let mut rng = Rng::with_seed(seed);
        let hall = vacant();
        let ledger = Ledger::default();
        hall.bench()
            .crowd
            .set([Crowd::Absent, Crowd::Waiting][rng.usize(..2)]);
        let parts = pieces(rng.i64(1..6));
        let mut deliveries = parts.clone();
        (0..rng.usize(0..5)).for_each(|_| deliveries.push(parts[rng.usize(..parts.len())].clone()));
        rng.shuffle(&mut deliveries);
        deliveries
            .iter()
            .for_each(|piece| receive(&hall, piece, &ledger));
        hall.bench().settle();
        assert_eq!(ledger.take(), vec![Outcome::Answered(()); deliveries.len()]);
        assert_eq!(hall.desk.kept.get(), parts.len());
        let batches = hall.desk.batches.take();
        assert!(batches.iter().all(|rows| (1..=3).contains(&rows.len())));
        let expected: Vec<_> = parts.into_iter().flat_map(|piece| piece.rows).collect();
        assert_eq!(batches.concat(), expected);
        let restored = Restored {
            lock: DatabaseLock::Open,
            metadata_version: None,
        };
        assert_eq!(hall.desk.restored.take(), [restored]);
        assert_eq!(hall.failure(), None);
    }
}

#[test]
fn the_shards_of_a_block_are_restored_before_its_other_rows() {
    let hall = vacant();
    let applied = row(b"\xff/applyMutationsEnd/1", b"9");
    let shards = [
        row(b"\xff/keyServers/", b"a"),
        row(b"\xff/keyServers/m", b"b"),
    ];
    let later = row(b"\xff/keyServers/x", b"c");
    let tag = row(b"\xff/serverTag/1", b"d");
    let [first, second] = shards.clone();
    let piece = Piece {
        sequence: 0,
        place: Place::Last,
        rows: vec![
            applied.clone(),
            first.clone(),
            second.clone(),
            later.clone(),
            tag.clone(),
        ],
    };
    receive(&hall, &piece, &Ledger::default());
    let batches = [vec![first, second, applied], vec![later, tag]];
    assert_eq!(hall.desk.batches.take(), batches);
}

#[test]
fn the_restored_state_tells_whether_the_database_is_locked() {
    let restored = |owner: &[u8]| {
        let hall = vacant();
        let piece = Piece {
            sequence: 0,
            place: Place::Last,
            rows: vec![row(DATABASE_LOCKED, owner), row(METADATA_VERSION, b"9")],
        };
        receive(&hall, &piece, &Ledger::default());
        hall.desk.restored.take()
    };
    let with = |lock| {
        [Restored {
            lock,
            metadata_version: Some(Bytes::from_static(b"9")),
        }]
    };
    assert_eq!(restored(b"owner"), with(DatabaseLock::Locked));
    assert_eq!(restored(b""), with(DatabaseLock::Open));
}

#[test]
fn a_repeated_part_waits_for_the_restored_state() {
    let hall = vacant();
    let ciphers = Promise::default();
    hall.desk.ciphers.replace(Some(ciphers.clone()));
    let ledger = Ledger::default();
    let parts = pieces(2);
    receive(&hall, &parts[1], &ledger);
    receive(&hall, &parts[1], &ledger);
    assert_eq!(ledger.take().len(), 2);
    receive(&hall, &parts[0], &ledger);
    receive(&hall, &parts[1], &ledger);
    assert_eq!(ledger.take(), []);
    assert_eq!(hall.desk.batches.take().len(), 0);
    ciphers.settle(Ok(()));
    assert_eq!(ledger.take().len(), 2);
    assert_eq!(hall.desk.restored.take().len(), 1);
}

fn assert_everyone_learns(shelf: Shelf, code: ErrorCode) {
    let hall = vacant();
    let ciphers = Promise::default();
    hall.desk.ciphers.replace(Some(ciphers.clone()));
    let ledger = Ledger::default();
    let parts = pieces(1);
    receive(&hall, &parts[0], &ledger);
    receive(&hall, &parts[0], &ledger);
    hall.desk.shelf.set(shelf);
    ciphers.settle(Ok(()));
    assert_eq!(ledger.take(), [Outcome::Abandoned, Outcome::Abandoned]);
    assert_eq!(hall.failure(), Some(code));
    assert_eq!(hall.desk.restored.take(), []);
    receive(&hall, &parts[0], &ledger);
    assert_eq!(ledger.take(), [Outcome::Abandoned]);
}

#[test]
fn a_failed_restoration_fails_everyone_who_waits_for_it() {
    let failed = Fault::genuine(ErrorCode::INVERTED_RANGE);
    assert_everyone_learns(Shelf::Full(failed), failed.code);
}

#[test]
fn a_failed_assertion_while_restoring_fails_everyone_who_waits_for_it() {
    assert_everyone_learns(Shelf::Broken, ErrorCode::INTERNAL_ERROR);
}

#[test]
fn no_part_may_arrive_after_the_first_transaction_was_resolved() {
    let hall = vacant();
    hall.desk.ready.set(Some(Readiness::Ready));
    let ledger = Ledger::default();
    receive(&hall, &pieces(1)[0], &ledger);
    assert_eq!(ledger.take(), [Outcome::Abandoned]);
    assert_eq!(hall.failure(), Some(ErrorCode::INTERNAL_ERROR));
    assert_eq!(hall.desk.kept.get(), 0);
}

#[test]
fn a_dying_proxy_acknowledges_or_abandons_every_part_once() {
    let mut rng = Rng::with_seed(5);
    for _ in 0..500 {
        let hall = vacant();
        hall.bench().crowd.set(Crowd::Waiting);
        let ledger = Ledger::default();
        let parts = pieces(4);
        let count = rng.usize(1..12);
        for _ in 0..count {
            receive(&hall, &parts[rng.usize(..4)], &ledger);
            (0..rng.usize(..3)).for_each(|_| {
                hall.bench().step();
            });
        }
        hall.close();
        hall.bench().settle();
        assert_eq!(ledger.take().len(), count);
        assert!(hall.desk.restored.take().len() <= 1);
        assert_eq!(hall.failure(), None);
    }
}
