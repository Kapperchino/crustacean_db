use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_storage::table::Extent;
use crustacean_storage_server::{
    audit::{Comparison, Mismatch, Verdict, joined},
    scan::Stored,
    visit::Rows,
};

fn range(begin: &'static str, end: &'static str) -> KeyRange {
    KeyRange::new(begin.into(), end.into()).unwrap()
}

fn mismatch(left: &[KeyRange], right: &[KeyRange]) -> Option<(Option<KeyRange>, Option<KeyRange>)> {
    Mismatch::find(left.to_vec(), right.to_vec()).map(|found| (found.left, found.right))
}

#[test]
fn touching_ranges_are_joined() {
    assert_eq!(
        joined(vec![
            range("m", "p"),
            range("a", "c"),
            range("c", "d"),
            range("b", "c")
        ]),
        [range("a", "d"), range("m", "p")]
    );
    assert_eq!(
        joined(vec![range("a", "z"), range("b", "c")]),
        [range("a", "z")]
    );
    assert!(joined(vec![]).is_empty());
}

#[test]
fn differently_cut_ranges_agree() {
    assert_eq!(mismatch(&[], &[]), None);
    assert_eq!(
        mismatch(&[range("a", "z")], &[range("m", "z"), range("a", "m")]),
        None
    );
    assert_eq!(
        mismatch(
            &[range("a", "c"), range("c", "f"), range("x", "z")],
            &[range("a", "b"), range("b", "f"), range("x", "z")]
        ),
        None
    );
}

#[test]
fn the_first_difference_is_named() {
    assert_eq!(
        mismatch(&[range("a", "b")], &[]),
        Some((Some(range("a", "b")), None))
    );
    assert_eq!(
        mismatch(&[], &[range("a", "b")]),
        Some((None, Some(range("a", "b"))))
    );
    assert_eq!(
        mismatch(&[range("a", "z")], &[range("b", "z")]),
        Some((Some(range("a", "z")), Some(range("b", "z"))))
    );
    assert_eq!(
        mismatch(
            &[range("a", "b"), range("c", "y")],
            &[range("a", "b"), range("c", "z")]
        ),
        Some((Some(range("c", "y")), Some(range("c", "z"))))
    );
    assert_eq!(
        mismatch(&[range("a", "z")], &[range("a", "c"), range("d", "z")]),
        Some((Some(range("a", "z")), Some(range("d", "z"))))
    );
}

struct Row(&'static str, &'static str);

impl Stored for Row {
    fn key(&self) -> &[u8] {
        self.0.as_bytes()
    }
    fn value(&self) -> &[u8] {
        self.1.as_bytes()
    }
}

struct Copy(Vec<Row>, Extent);

impl Rows for Copy {
    type Row = Row;
    fn rows(&self) -> &[Row] {
        &self.0
    }
    fn extent(&self) -> Extent {
        self.1
    }
}

fn copy(rows: &[(&'static str, &'static str)], extent: Extent) -> Copy {
    Copy(
        rows.iter().map(|&(key, value)| Row(key, value)).collect(),
        extent,
    )
}

fn compared(local: &Copy, remote: &Copy) -> (Verdict, usize, Bytes) {
    let found = Comparison::between(&range("a", "m"), &"a".into(), local, remote);
    (found.verdict, found.agreed, found.covered)
}

#[test]
fn copies_are_compared_row_by_row() {
    use Extent::{Exhausted, Limited};
    let whole = copy(&[("b", "1"), ("c", "2")], Exhausted);
    let begun = copy(&[("b", "1")], Limited);
    let short = copy(&[("b", "1")], Exhausted);
    assert_eq!(
        compared(&whole, &whole),
        (Verdict::Agreeing, 2, "c\0".into())
    );
    assert_eq!(
        compared(&whole, &begun),
        (Verdict::Agreeing, 1, "b\0".into())
    );
    assert_eq!(
        compared(&begun, &whole),
        (Verdict::Agreeing, 1, "b\0".into())
    );
    assert_eq!(
        compared(&whole, &short),
        (Verdict::MissingRemotely, 1, "b\0".into())
    );
    assert_eq!(
        compared(&short, &whole),
        (Verdict::MissingLocally, 1, "b\0".into())
    );
    assert_eq!(
        compared(&whole, &copy(&[("b", "1"), ("d", "2")], Exhausted)),
        (Verdict::DifferentKeys, 1, "b\0".into())
    );
    assert_eq!(
        compared(&whole, &copy(&[("b", "3")], Exhausted)),
        (Verdict::DifferentValues, 0, "a\0".into())
    );
    assert_eq!(
        compared(&whole, &copy(&[("b", "1"), ("x", "2")], Exhausted)),
        (Verdict::OutOfRange, 1, "b\0".into())
    );
}
