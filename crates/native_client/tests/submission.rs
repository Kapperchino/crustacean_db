use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::{error::ErrorCode, system::IDEMPOTENCY_IDS};
use crustacean_native_client::{
    journey::Shard,
    submission::{
        CommitRecord, Decoy, Finding, Inquest, Moment, Period, Repetition, Row, Rows, Sighting,
        Submitter, exclude, find_commit, submit,
    },
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{
    FutureExt,
    executor::block_on,
    future::{pending, ready},
};

const PROTOCOL: u64 = 0x0FDB_00B0_7300_0000;
const ID: &[u8] = b"sixteen bytes id";
const OTHER_ID: &[u8] = b"another id, longer than that";

fn record(protocol: u64, ids: &[(&[u8], u8)]) -> Row {
    let mut value = [protocol.to_le_bytes(), 7_i64.to_le_bytes()].concat();
    ids.iter().for_each(|(id, low)| {
        value.push(id.len() as u8);
        value.extend_from_slice(id);
        value.push(*low);
    });
    Row {
        key: [IDEMPOTENCY_IDS, &900_i64.to_be_bytes(), &[2]]
            .concat()
            .into(),
        value: value.into(),
    }
}

const RECORDED: CommitRecord = CommitRecord {
    version: 900,
    batch: 0x0205,
};

#[test]
fn a_record_tells_the_commit_of_each_id() {
    let row = record(PROTOCOL, &[(OTHER_ID, 1), (ID, 5)]);
    assert_eq!(row.commit_of(ID).unwrap(), Some(RECORDED));
    assert_eq!(row.commit_of(b"an id nobody had").unwrap(), None);
}

#[test]
fn an_id_inside_another_id_is_not_recorded() {
    let row = record(PROTOCOL, &[(OTHER_ID, 1)]);
    assert_eq!(row.commit_of(&OTHER_ID[..16]).unwrap(), None);
}

#[test]
fn only_a_record_that_mentions_the_id_is_read() {
    let code = |row: Row| row.commit_of(ID).map_err(|fault| fault.code);
    let incompatible = Err(ErrorCode::INCOMPATIBLE_PROTOCOL_VERSION);
    assert_eq!(code(record(1, &[(OTHER_ID, 1)])), Ok(None));
    assert_eq!(code(record(1, &[(ID, 1)])), incompatible);
    assert_eq!(
        code(record(0x0FDB_00B0_7500_0000, &[(ID, 1)])),
        incompatible
    );
}

#[test]
fn a_period_spans_the_life_of_a_write() {
    let period = Period::since(100);
    assert_eq!((period.first, period.last), (100, 5_000_100));
    let Shard { begin, end } = period.records();
    assert_eq!(begin, [IDEMPOTENCY_IDS, &100_i64.to_be_bytes()].concat());
    assert_eq!(
        end,
        [IDEMPOTENCY_IDS, &5_000_101_i64.to_be_bytes()].concat()
    );
}

#[derive(Clone)]
struct Script {
    answer: Option<Result<i64, ErrorCode>>,
    misfire: Option<Moment>,
    repetition: Repetition,
    id: Option<Bytes>,
    decoys: Vec<Result<(), ErrorCode>>,
    expired: i64,
    rows: Vec<Row>,
}

const PLAIN: Script = Script {
    answer: Some(Ok(900)),
    misfire: None,
    repetition: Repetition::Harmful,
    id: None,
    decoys: Vec::new(),
    expired: 0,
    rows: Vec::new(),
};

#[derive(Clone)]
struct Desk {
    bench: Bench,
    script: Rc<RefCell<Script>>,
    diary: Rc<RefCell<Vec<String>>>,
}

fn answered<T: 'static>(outcome: Result<T, ErrorCode>) -> Operation<T> {
    ready(outcome.map_err(Fault::genuine)).boxed_local()
}

impl Desk {
    fn following(script: Script) -> Self {
        Self {
            bench: Bench::new(Dice::seeded(1)),
            script: Rc::new(RefCell::new(script)),
            diary: Rc::default(),
        }
    }

    fn note(&self, entry: impl Into<String>) {
        self.diary.borrow_mut().push(entry.into());
    }

    fn run(self) -> (Result<(), ErrorCode>, Vec<String>) {
        let outcome = block_on(submit(self.clone())).map_err(|fault| fault.code);
        (outcome, self.diary.take())
    }
}

impl Hosted for Desk {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl Decoy for Desk {
    fn commit(&self, retries: i32) -> Operation<()> {
        self.note(format!("decoy {retries}"));
        answered(self.script.borrow_mut().decoys.remove(0))
    }

    fn lament(&self, fault: Fault, retries: i32) {
        self.note(format!("decoy failed {} {retries}", fault.code.0));
    }

    fn recover(&self, _fault: Fault) -> Operation<()> {
        answered(Ok(()))
    }
}

impl Inquest for Desk {
    fn expired_version(&self) -> Operation<i64> {
        answered(Ok(self.script.borrow().expired))
    }

    fn read_version(&self) -> Operation<i64> {
        answered(Ok(1000))
    }

    fn sight(&self, sighting: Sighting) {
        self.note(format!("sight {}", sighting.read));
    }

    fn rows(&self, _keys: &Shard) -> Operation<Rows> {
        answered(Ok(Rows {
            rows: self.script.borrow().rows.clone(),
            more: false,
        }))
    }

    fn conclude(&self, finding: Finding, _retries: i32) {
        self.note(format!("{finding:?}"));
    }

    fn lament(&self, fault: Fault, _retries: i32) {
        self.note(format!("inquest failed {}", fault.code.0));
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        answered(Err(fault.code))
    }
}

impl Submitter for Desk {
    type Decoy = Self;
    type Inquest = Self;

    fn start(&self) -> Operation<()> {
        answered(Ok(()))
    }

    fn misfires(&self, moment: Moment) -> bool {
        self.script.borrow().misfire == Some(moment)
    }

    fn estimate_cost(&self) -> Option<Operation<()>> {
        None
    }

    fn prepare(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn send(&self) -> Operation<i64> {
        let answer = self.script.borrow().answer;
        answer.map_or_else(|| pending().boxed_local(), answered)
    }

    fn proxies_changed(&self) -> Operation<()> {
        match self.script.borrow().answer {
            None => answered(Ok(())),
            Some(_) => pending().boxed_local(),
        }
    }

    fn accept(&self) {
        self.note("accept");
    }

    fn reject(&self) {
        self.note("reject");
    }

    fn lament(&self, fault: Fault) {
        self.note(format!("failed {}", fault.code.0));
    }

    fn repetition(&self) -> Repetition {
        self.script.borrow().repetition
    }

    fn idempotency_id(&self) -> Option<Bytes> {
        self.script.borrow().id.clone()
    }

    fn snapshot(&self) -> i64 {
        500
    }

    fn decoy(&self) -> Self {
        self.clone()
    }

    fn inquest(&self) -> Self {
        self.clone()
    }

    fn stamp(&self, record: CommitRecord) {
        self.note(format!("stamp {} {}", record.version, record.batch));
    }
}

#[test]
fn a_commit_is_accepted_or_rejected() {
    let (outcome, diary) = Desk::following(PLAIN).run();
    assert_eq!((outcome, diary.join("|").as_str()), (Ok(()), "accept"));
    let conflicting = Script {
        answer: Some(Ok(-1)),
        ..PLAIN
    };
    let (outcome, diary) = Desk::following(conflicting).run();
    assert_eq!(outcome, Err(ErrorCode::NOT_COMMITTED));
    assert_eq!(diary, ["reject", "failed 1020"]);
}

#[test]
fn an_unknown_result_is_excluded_by_a_decoy() {
    let script = Script {
        answer: None,
        decoys: vec![Err(ErrorCode::NOT_COMMITTED), Ok(())],
        ..PLAIN
    };
    let (outcome, diary) = Desk::following(script).run();
    assert_eq!(outcome, Err(ErrorCode::COMMIT_UNKNOWN_RESULT));
    assert_eq!(diary, ["decoy 0", "decoy failed 1020 0", "decoy 1"]);
}

#[test]
fn a_harmless_repetition_needs_no_decoy() {
    let script = Script {
        misfire: Some(Moment::AfterCommit),
        repetition: Repetition::Harmless,
        ..PLAIN
    };
    let (outcome, diary) = Desk::following(script).run();
    assert_eq!(outcome, Err(ErrorCode::COMMIT_UNKNOWN_RESULT));
    assert!(diary.is_empty());
}

#[test]
fn a_decoy_without_its_tenant_ends_silently() {
    let script = Script {
        answer: None,
        decoys: vec![Err(ErrorCode::TENANT_NOT_FOUND)],
        ..PLAIN
    };
    let (outcome, diary) = Desk::following(script).run();
    assert_eq!(outcome, Err(ErrorCode::COMMIT_UNKNOWN_RESULT));
    assert_eq!(diary, ["decoy 0"]);
}

fn with_id(expired: i64, rows: Vec<Row>) -> (Result<(), ErrorCode>, Vec<String>) {
    Desk::following(Script {
        answer: Some(Err(ErrorCode::REQUEST_MAYBE_DELIVERED)),
        repetition: Repetition::Harmless,
        id: Some(Bytes::from_static(ID)),
        decoys: vec![Ok(())],
        expired,
        rows,
        ..PLAIN
    })
    .run()
}

#[test]
fn an_idempotency_id_settles_an_unknown_result() {
    let recorded = vec![
        record(PROTOCOL, &[(OTHER_ID, 1)]),
        record(PROTOCOL, &[(ID, 5)]),
    ];
    let (outcome, diary) = with_id(0, recorded);
    assert_eq!(outcome, Ok(()));
    assert_eq!(
        diary,
        ["decoy 0", "sight 1000", "Committed", "stamp 900 517"]
    );
    let (outcome, diary) = with_id(0, Vec::new());
    assert_eq!(outcome, Err(ErrorCode::TRANSACTION_TOO_OLD));
    assert_eq!(diary, ["decoy 0", "sight 1000", "Absent"]);
}

#[test]
fn expired_ids_leave_the_result_unknown_for_good() {
    let (outcome, diary) = with_id(500, Vec::new());
    assert_eq!(outcome, Err(ErrorCode::COMMIT_UNKNOWN_RESULT_FATAL));
    assert_eq!(diary, ["decoy 0", "inquest failed 1022"]);
}

#[test]
fn a_cancelled_commit_is_told() {
    let desk = Desk::following(PLAIN);
    assert!(submit(Waiting(desk.clone())).now_or_never().is_none());
    assert_eq!(desk.diary.take(), ["failed 1101"]);
}

#[derive(Clone)]
struct Waiting(Desk);

impl Hosted for Waiting {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.0.bench
    }
}

impl Submitter for Waiting {
    type Decoy = Desk;
    type Inquest = Desk;

    fn start(&self) -> Operation<()> {
        pending().boxed_local()
    }
    fn misfires(&self, _moment: Moment) -> bool {
        false
    }
    fn estimate_cost(&self) -> Option<Operation<()>> {
        None
    }
    fn prepare(&self) -> Result<(), Fault> {
        Ok(())
    }
    fn send(&self) -> Operation<i64> {
        pending().boxed_local()
    }
    fn proxies_changed(&self) -> Operation<()> {
        pending().boxed_local()
    }
    fn accept(&self) {}
    fn reject(&self) {}
    fn lament(&self, fault: Fault) {
        Submitter::lament(&self.0, fault);
    }
    fn repetition(&self) -> Repetition {
        Repetition::Harmful
    }
    fn idempotency_id(&self) -> Option<Bytes> {
        None
    }
    fn snapshot(&self) -> i64 {
        0
    }
    fn decoy(&self) -> Desk {
        self.0.clone()
    }
    fn inquest(&self) -> Desk {
        self.0.clone()
    }
    fn stamp(&self, _record: CommitRecord) {}
}

#[derive(Clone)]
struct Stuck(Desk);

impl Hosted for Stuck {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.0.bench
    }
}

impl Decoy for Stuck {
    fn commit(&self, _retries: i32) -> Operation<()> {
        pending().boxed_local()
    }

    fn lament(&self, fault: Fault, _retries: i32) {
        self.0.note(format!("told {}", fault.code.0));
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.0.note(format!("recovers {}", fault.code.0));
        pending().boxed_local()
    }
}

impl Inquest for Stuck {
    fn expired_version(&self) -> Operation<i64> {
        pending().boxed_local()
    }

    fn read_version(&self) -> Operation<i64> {
        pending().boxed_local()
    }

    fn sight(&self, _sighting: Sighting) {}

    fn rows(&self, _keys: &Shard) -> Operation<Rows> {
        pending().boxed_local()
    }

    fn conclude(&self, _finding: Finding, _retries: i32) {}

    fn lament(&self, fault: Fault, _retries: i32) {
        self.0.note(format!("told {}", fault.code.0));
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.0.note(format!("recovers {}", fault.code.0));
        pending().boxed_local()
    }
}

#[test]
fn a_cancelled_attempt_still_recovers_its_transaction() {
    let desk = Desk::following(PLAIN);
    let stuck = Stuck(desk.clone());
    assert!(exclude(stuck.clone()).now_or_never().is_none());
    assert_eq!(desk.diary.take(), ["told 1101", "recovers 1101"]);
    let search = find_commit(stuck, Period::since(500), Bytes::from_static(ID));
    assert!(search.now_or_never().is_none());
    assert_eq!(desk.diary.take(), ["told 1101", "recovers 1101"]);
}
