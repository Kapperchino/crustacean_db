use std::fs;

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    mutation::{Mutation, Operation},
    protocol::{CommitRequest, Outcome},
    version::Version,
};
use crustacean_server::{
    engine::Engine,
    wal::{Record, Wal},
};

fn set(key: &'static str, value: &str) -> Mutation {
    Mutation::Set {
        key: Bytes::from(key),
        value: Bytes::copy_from_slice(value.as_bytes()),
    }
}

fn read_then_write(
    read_version: Version,
    read: &'static str,
    write: &'static str,
) -> CommitRequest {
    CommitRequest {
        read_version,
        reads: vec![KeyRange::single(Bytes::from(read))],
        writes: vec![KeyRange::single(Bytes::from(write))],
        operations: vec![Operation::Plain(set(write, "value"))],
    }
}

fn record(version: i64) -> Record {
    Record {
        version: Version(version),
        mutations: vec![set("key", &version.to_string())],
    }
}

#[test]
fn a_log_cut_at_any_byte_recovers_a_prefix_of_commits() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("log");
    let records: Vec<_> = (1..=5).map(record).collect();
    let mut wal = Wal::open(&path).unwrap().wal;
    let ends: Vec<_> = records
        .iter()
        .map(|record| {
            wal.append(record).unwrap();
            wal.len()
        })
        .collect();
    let log = fs::read(&path).unwrap();
    (0..=log.len()).for_each(|cut| {
        fs::write(&path, &log[..cut]).unwrap();
        let survivors = ends.iter().filter(|end| **end <= cut).count();
        assert_eq!(Wal::open(&path).unwrap().records, records[..survivors]);
        let mut resumed = Wal::open(&path).unwrap().wal;
        resumed.append(&record(9)).unwrap();
        assert_eq!(Wal::open(&path).unwrap().records.last(), Some(&record(9)));
    });
}

#[test]
fn damage_before_the_tail_is_refused() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("log");
    let mut wal = Wal::open(&path).unwrap().wal;
    (1..=3).for_each(|version| wal.append(&record(version)).unwrap());
    let mut log = fs::read(&path).unwrap();
    log[10] ^= 1;
    fs::write(&path, &log).unwrap();
    assert!(Wal::open(&path).is_err());
    assert_eq!(fs::read(&path).unwrap(), log);
}

#[test]
fn transactions_in_one_batch_are_serialized_in_order() {
    let directory = tempfile::tempdir().unwrap();
    let mut engine = Engine::open(&directory.path().join("log")).unwrap();
    let start = engine.read_version();
    let outcomes = engine
        .commit(&[
            read_then_write(start, "a", "b").into(),
            read_then_write(start, "b", "a").into(),
            read_then_write(start, "c", "d").into(),
        ])
        .unwrap();
    assert!(matches!(outcomes[0], Outcome::Committed(_)));
    assert_eq!(
        outcomes[1],
        Outcome::Conflicted(vec![KeyRange::single("b".into())])
    );
    assert!(matches!(outcomes[2], Outcome::Committed(stamp) if stamp.batch == 2));
    let latest = engine.view().at(engine.read_version()).ok().unwrap();
    assert_eq!(latest.get(b"a"), None);
    assert_eq!(latest.get(b"b"), Some(&Bytes::from("value")));
    assert!(engine.view().at(start).ok().unwrap().is_empty());
}

#[test]
fn restart_keeps_commits_and_expires_older_transactions() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("log");
    let mut engine = Engine::open(&path).unwrap();
    let before = engine.read_version();
    engine
        .commit(&[read_then_write(before, "a", "a").into()])
        .unwrap();
    drop(engine);
    let mut engine = Engine::open(&path).unwrap();
    let latest = engine.view().at(engine.read_version()).ok().unwrap();
    assert_eq!(latest.get(b"a"), Some(&Bytes::from("value")));
    assert_eq!(
        engine
            .commit(&[read_then_write(before, "z", "z").into()])
            .unwrap(),
        [Outcome::Rejected(ErrorCode::TRANSACTION_TOO_OLD)]
    );
}
