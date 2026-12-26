use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;
use crustacean_shard_movement::{
    database::{Database, Dialect},
    identity::Id,
    jobs::Job,
    keyspace::{SERVER_LIST, TWINS, owned_by},
    twins::{Twins, twin_entry},
};

use crate::trial::{Trial, finish};

const DIALECTS: [Dialect; 2] = [Dialect::Native, Dialect::ReadsItsWrites];

fn load(trial: &Trial, dialect: Dialect) -> Result<(), Fault> {
    let mover = trial.mover.clone();
    let loading = Job::start(async move {
        let transaction = mover.begin(dialect);
        Twins::Unknown.load(&mover, &transaction, dialect).await
    });
    finish(&trial.clock, &loading)
}

fn pair(trial: &Trial, server: Id, twin: Id) -> Bytes {
    let entry = twin_entry(server, twin);
    let listing = Bytes::from(format!("listing of {twin}"));
    trial.mover.write(&entry.key, &entry.value);
    trial.mover.write(&owned_by(SERVER_LIST, twin), &listing);
    listing
}

#[test]
fn a_pair_is_kept_as_tuples() {
    let entry = twin_entry(Id([0x0102, 3]), Id([0x0405, 0]));
    let zeros = |count: usize| [0, 0xff].repeat(count);
    let server = [&[1, 2, 1][..], &zeros(6), &[3], &zeros(7), &[0]].concat();
    let twin = [&[1, 5, 4][..], &zeros(14), &[0]].concat();
    assert_eq!(entry.key, [TWINS, &server].concat());
    assert_eq!(entry.value, twin);
}

#[test]
fn every_pair_is_adopted() {
    DIALECTS.into_iter().for_each(|dialect| {
        let trial = Trial::begin(1);
        let expected: BTreeMap<Id, Bytes> = (1..=3)
            .map(|number| Id([number, 40]))
            .map(|server| (server, pair(&trial, server, Id([server.first(), 41]))))
            .collect();
        assert_eq!(load(&trial, dialect), Ok(()));
        assert_eq!(trial.mover.adopted(), expected);
    });
}

#[test]
fn a_damaged_pair_is_refused() {
    DIALECTS.into_iter().for_each(|dialect| {
        let trial = Trial::begin(1);
        let key = twin_entry(Id([1, 40]), Id::NONE).key;
        trial.mover.write(&key, b"\x01short\x00");
        let refused = load(&trial, dialect).expect_err("the pair is damaged");
        assert_ne!(refused.code, ErrorCode::OPERATION_CANCELLED);
        assert!(trial.mover.adopted().is_empty());
    });
}
