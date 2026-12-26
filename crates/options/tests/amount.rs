use crustacean_options::amount::{ByteCount, Scanned, suffix_of};

#[test]
fn scans_leading_numbers() {
    assert_eq!(Scanned::wide(" 12abc"), Scanned::Number(12));
    assert_eq!(Scanned::wide("-3"), Scanned::Number(-3));
    assert_eq!(Scanned::wide(""), Scanned::Blank);
    assert_eq!(Scanned::wide("abc"), Scanned::Nothing);
    assert_eq!(
        Scanned::wide("99999999999999999999"),
        Scanned::Number(i64::MAX)
    );
    assert_eq!(Scanned::narrow("4294967297"), Scanned::Number(1));
}

#[test]
fn reads_sizes_with_units() {
    let bytes = |text| ByteCount::parse(text, "MiB").map(|ByteCount(bytes)| bytes);
    assert_eq!(bytes("8"), Some(8 << 20));
    assert_eq!(bytes("8GiB"), Some(8 << 30));
    assert_eq!(bytes("2KB"), Some(2_000));
    assert_eq!(bytes("8 GiB"), None);
    assert_eq!(bytes("GiB"), None);
}

#[test]
fn takes_the_name_behind_an_option() {
    assert_eq!(
        suffix_of("--knob", "--knob-min-trace").as_deref(),
        Some("min_trace")
    );
    assert_eq!(suffix_of("--knob", "--knob"), None);
}
