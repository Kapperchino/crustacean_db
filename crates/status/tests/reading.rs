use crustacean_core::error::ErrorCode;
use crustacean_runtime::event::{Repetition, Value};
use crustacean_status::{
    counter::Counter,
    reading::{Cause, Field, Fields},
    scan::Numeric,
};

fn fields(pairs: &[(&'static str, &'static str)]) -> Fields {
    pairs
        .iter()
        .map(|(name, value)| Field {
            name: (*name).into(),
            value: (*value).into(),
        })
        .collect()
}

#[test]
fn whole_numbers_fill_the_text_and_stop_at_their_limits() {
    let cases = [
        ("12", Ok(12)),
        (" -7", Ok(-7)),
        ("+3", Ok(3)),
        ("99999999999999999999", Ok(i64::MAX)),
        ("-99999999999999999999", Ok(i64::MIN)),
        ("-9223372036854775808", Ok(i64::MIN)),
        ("", Err(ErrorCode::ATTRIBUTE_NOT_FOUND)),
        ("-", Err(ErrorCode::ATTRIBUTE_NOT_FOUND)),
        ("12 ", Err(ErrorCode::ATTRIBUTE_NOT_FOUND)),
        ("1.5", Err(ErrorCode::ATTRIBUTE_NOT_FOUND)),
    ];
    cases
        .into_iter()
        .for_each(|(text, expected)| assert_eq!(i64::parse(text.as_bytes()), expected, "{text}"));
    assert_eq!(i32::parse(b"2147483647"), Ok(i32::MAX));
    assert_eq!(
        i32::parse(b"2147483648"),
        Err(ErrorCode::ATTRIBUTE_TOO_LARGE)
    );
}

#[test]
fn decimals_are_read_in_every_printed_form() {
    let cases = [
        ("1.5", 1.5),
        ("-2", -2.0),
        (".5", 0.5),
        ("5.", 5.0),
        ("1e+06", 1e6),
        ("inf", f64::INFINITY),
        ("-inf", f64::NEG_INFINITY),
    ];
    cases
        .into_iter()
        .for_each(|(text, expected)| assert_eq!(f64::parse(text.as_bytes()), Ok(expected)));
    assert!(f64::parse(b"nan").expect("a number").is_nan());
    ["", ".", "x", "1.5x", "1 "].into_iter().for_each(|text| {
        assert_eq!(
            f64::parse(text.as_bytes()),
            Err(ErrorCode::ATTRIBUTE_NOT_FOUND)
        );
    });
}

#[test]
fn counters_read_what_is_there_and_weigh_their_roughness() {
    let whole = Counter::from(&b"10 2.5 700"[..]);
    assert_eq!((whole.rate, whole.roughness, whole.total), (10.0, 2.5, 700));
    assert_eq!(Counter::from(&b"3"[..]).total, 0);
    let sum: Counter = [&b"10 2 1"[..], &b"30 4 2"[..]]
        .into_iter()
        .map(Counter::from)
        .sum();
    assert_eq!((sum.rate, sum.roughness, sum.total), (40.0, 3.5, 3));
    assert_eq!(
        sum.to_object().to_text(),
        b"{\"hz\":40,\"roughness\":3.5,\"counter\":3}"
    );
}

#[test]
fn a_missing_field_is_reported_with_its_event() {
    let failure = fields(&[("Type", "Moving"), ("A", "1")])
        .text("B")
        .expect_err("the field is missing");
    assert_eq!(failure.cause(), Cause::Missing("B"));
    assert_eq!(failure.code(), ErrorCode::ATTRIBUTE_NOT_FOUND);
    let notice = failure.into_notice().unwrap();
    assert_eq!(notice.kind, c"TraceEventFieldNotFound");
    assert_eq!(notice.repetition, Repetition::OncePerSecond);
    let details: Vec<Value> = notice.details.into_iter().map(|one| one.value).collect();
    assert_eq!(details, [Value::from("Moving"), Value::from("B")]);
}

#[test]
fn a_malformed_field_is_reported_with_its_value() {
    let failure = fields(&[("A", "many")])
        .number::<i64>("A")
        .expect_err("the field is no number");
    let notice = failure.into_notice().unwrap();
    assert_eq!(notice.kind, c"ErrorParsingNumericTraceEventField");
    assert_eq!(notice.repetition, Repetition::Every);
    assert!(notice.fault.is_some());
    let details: Vec<Value> = notice.details.into_iter().map(|one| one.value).collect();
    assert_eq!(details, [Value::from("A"), Value::from("many")]);
}
