use bytes::Bytes;
use crustacean_backup::config::Ranges;
use crustacean_core::key::KeyRange;

fn range(begin: &'static str, end: &'static str) -> KeyRange {
    KeyRange::new(Bytes::from(begin), Bytes::from(end)).unwrap()
}

fn merged(ranges: &[KeyRange]) -> Vec<KeyRange> {
    Ranges::merged(ranges).unwrap().0
}

#[test]
fn touching_and_overlapping_ranges_become_one() {
    let ranges = [
        range("m", "p"),
        range("a", "c"),
        range("c", "e"),
        range("b", "d"),
    ];
    assert_eq!(merged(&ranges), [range("a", "e"), range("m", "p")]);
}

#[test]
fn a_contained_range_does_not_shorten_its_container() {
    let ranges = [range("a", "z"), range("b", "c")];
    assert_eq!(merged(&ranges), [range("a", "z")]);
}

#[test]
fn an_empty_range_covers_nothing() {
    let ranges = [range("c", "c"), range("a", "b")];
    assert_eq!(merged(&ranges), [range("a", "b")]);
}
