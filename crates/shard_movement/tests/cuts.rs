use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_shard_movement::{
    cuts::{Cut, Knowledge, Piece},
    partition::span,
};

fn keys(begin: &'static str, end: &'static str) -> KeyRange {
    span(&Bytes::from(begin), &Bytes::from(end))
}

fn measured(begin: &'static str, end: &'static str) -> Piece {
    Piece {
        keys: keys(begin, end),
        knowledge: Knowledge::Measured,
    }
}

fn lines(cuts: &[Cut]) -> Vec<Vec<&[u8]>> {
    cuts.iter()
        .map(|cut| cut.lines.iter().map(Bytes::as_ref).collect())
        .collect()
}

#[test]
fn a_shard_around_a_tenant_is_cut_on_both_sides() {
    let shard = measured("a", "f");
    let cuts = Cut::isolating(&keys("b", "c"), &shard, &shard);
    assert_eq!(lines(&cuts), [[b"a", b"b", b"c", b"f"]]);
}

#[test]
fn an_aligned_shard_is_not_cut() {
    let shard = measured("b", "c");
    assert!(Cut::isolating(&keys("b", "c"), &shard, &shard).is_empty());
}

#[test]
fn a_shard_aligned_on_one_side_is_cut_on_the_other() {
    let begins_together = measured("b", "f");
    let cuts = Cut::isolating(&keys("b", "c"), &begins_together, &begins_together);
    assert_eq!(lines(&cuts), [[b"b", b"c", b"f"]]);
    let ends_together = measured("a", "c");
    let cuts = Cut::isolating(&keys("b", "c"), &ends_together, &ends_together);
    assert_eq!(lines(&cuts), [[b"a", b"b", b"c"]]);
}

#[test]
fn a_tenant_across_shards_cuts_the_outer_ones() {
    let (first, last) = (measured("a", "c"), measured("c", "f"));
    let cuts = Cut::isolating(&keys("b", "d"), &first, &last);
    assert_eq!(lines(&cuts), [[b"a", b"b", b"c"], [b"c", b"d", b"f"]]);
    let cuts = Cut::isolating(&keys("a", "d"), &first, &last);
    assert_eq!(lines(&cuts), [[b"c", b"d", b"f"]]);
    let cuts = Cut::isolating(&keys("b", "f"), &first, &last);
    assert_eq!(lines(&cuts), [[b"a", b"b", b"c"]]);
}

#[test]
fn unmeasured_shards_are_not_cut() {
    let first = measured("a", "c");
    let last = Piece {
        knowledge: Knowledge::Unmeasured,
        ..measured("c", "f")
    };
    assert!(Cut::isolating(&keys("b", "d"), &first, &last).is_empty());
}
