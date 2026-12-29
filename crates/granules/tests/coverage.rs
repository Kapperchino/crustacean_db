use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_granules::fetching::covers;

fn range(begin: &'static str, end: &'static str) -> KeyRange {
    KeyRange::new(
        Bytes::from_static(begin.as_bytes()),
        Bytes::from_static(end.as_bytes()),
    )
    .expect("the range is ordered")
}

#[test]
fn nothing_covers_no_range() {
    assert!(!covers(&[], &range("a", "b")));
}

#[test]
fn adjoining_ranges_cover_together() {
    let granules = [range("a", "c"), range("c", "f")];
    assert!(covers(&granules, &range("a", "f")));
    assert!(covers(&granules, &range("b", "d")));
    assert!(!covers(&granules, &range("b", "g")));
}

#[test]
fn a_gap_is_not_covered() {
    let granules = [range("a", "c"), range("d", "f")];
    assert!(covers(&granules, &range("a", "b")));
    assert!(covers(&granules, &range("d", "e")));
    assert!(!covers(&granules, &range("a", "e")));
}

#[test]
fn ranges_before_the_wanted_one_do_not_matter() {
    let granules = [range("a", "b"), range("k", "p")];
    assert!(covers(&granules, &range("m", "n")));
}
