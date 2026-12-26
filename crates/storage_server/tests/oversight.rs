use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_storage_server::oversight::{Holding, Holdings, disagreements};

fn holdings(shards: &[(&'static str, &'static str, &'static str)]) -> Holdings {
    Holdings::coalesced(shards.iter().map(|(begin, end, shard)| Holding {
        range: KeyRange::new(Bytes::from(*begin), Bytes::from(*end)).unwrap(),
        shard: Bytes::from(*shard),
    }))
}

fn names(assigned: &Holdings, stored: &Holdings) -> Vec<String> {
    disagreements(assigned, stored)
        .map(|event| event.kind.to_string_lossy().into_owned())
        .collect()
}

#[test]
fn neighbours_with_the_same_shard_are_one_holding() {
    let split = holdings(&[("", "b", "1"), ("b", "c", "1"), ("c", "d", "")]);
    assert_eq!(split, holdings(&[("", "c", "1"), ("c", "d", "")]));
}

#[test]
fn an_engine_that_agrees_is_not_reported() {
    let assigned = holdings(&[("", "b", "1"), ("b", "c", ""), ("c", "d", "2")]);
    assert!(names(&assigned, &assigned.clone()).is_empty());
}

#[test]
fn shards_that_differ_are_reported_from_both_sides() {
    let assigned = holdings(&[("", "b", "1"), ("b", "c", ""), ("c", "d", "2")]);
    let stored = holdings(&[("", "a", "1"), ("a", "b", ""), ("b", "d", "3")]);
    assert_eq!(
        names(&assigned, &stored),
        ["MissingShardSS", "ShardMismatch", "MissingShardKv"]
    );
}
