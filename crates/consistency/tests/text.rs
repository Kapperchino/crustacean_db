use crustacean_consistency::text::printable;

#[test]
fn unprintable_bytes_and_backslashes_are_escaped() {
    assert_eq!(printable(b"\xff/a'\\\n"), "\\xff/a'\\\\\\x0a");
}
