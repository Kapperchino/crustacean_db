use crustacean_status::json::{Array, Object, Verbatim};

fn text(object: &Object) -> String {
    String::from_utf8(object.to_text()).expect("the document is text")
}

fn rewritten(number: &str) -> String {
    let document = text(&Object::default().with("n", Verbatim(number.as_bytes())));
    document
        .strip_prefix("{\"n\":")
        .and_then(|rest| rest.strip_suffix('}'))
        .expect("the document holds one number")
        .to_owned()
}

fn written(number: f64) -> String {
    let mut array = Array::default();
    array.push(number);
    String::from_utf8(array.to_text()).expect("the array is text")
}

#[test]
fn an_object_grows_in_the_order_of_its_keys_and_keeps_repeated_ones() {
    let mut array = Array::default();
    assert_eq!(array.to_text(), b"[]");
    array.push(1);
    array.push(2);
    array.push("test");
    assert_eq!(array.to_text(), b"[1,2,\"test\"]");

    let object = Object::default()
        .with("a", 5)
        .with("b", "hi")
        .with("c", &array)
        .with("a", true);
    assert_eq!(
        text(&object),
        "{\"a\":5,\"b\":\"hi\",\"c\":[1,2,\"test\"],\"a\":true}"
    );
}

#[test]
fn absorbing_adds_the_other_elements_and_nothing_for_an_empty_one() {
    let mut object = Object::default().with("x", 1);
    object.absorb(&Object::default());
    object.absorb(&Object::default().with("y", "why").with("z", "zee"));
    assert_eq!(text(&object), "{\"x\":1,\"y\":\"why\",\"z\":\"zee\"}");
    assert_eq!(object.body().elements(), 3);

    let mut empty = Object::default();
    empty.absorb(&Object::default().with("y", 1));
    assert_eq!(text(&empty), "{\"y\":1}");
    assert_eq!(empty.body().measured(), 5);

    let mut array: Array = [1, 2].into_iter().collect();
    array.absorb(&[3].into_iter().collect());
    assert_eq!(array.to_text(), b"[1,2,3]");
}

#[test]
fn the_measured_length_leaves_out_numbers_and_the_bodies_of_texts() {
    assert_eq!(Object::default().body().measured(), 1);
    assert_eq!(Object::default().with("a", 12345).body().measured(), 5);
    assert_eq!(Object::default().with("a", "long").body().measured(), 7);
    assert_eq!(Object::default().with("a", "l\"g").body().measured(), 9);
    assert_eq!(Object::default().with("a", true).body().measured(), 9);
    assert_eq!(Object::default().with("a", f64::NAN).body().measured(), 9);
    let nested = Object::default().with("a", Object::default().with("b", 1));
    assert_eq!(nested.body().measured(), 11);
}

#[test]
fn escaped_characters_keep_their_raw_form_behind_a_backslash() {
    let object = Object::default().with("t", "a\"b\\c\nd\te\u{1}");
    assert_eq!(text(&object), "{\"t\":\"a\\\"b\\\\c\\\nd\\\te\u{1}\"}");
}

#[test]
fn decimals_have_six_significant_digits() {
    let cases = [
        (0.0, "[0]"),
        (-0.0, "[-0]"),
        (1.0, "[1]"),
        (100000.0, "[100000]"),
        (999999.5, "[1e+06]"),
        (999999.4, "[999999]"),
        (1234567.0, "[1.23457e+06]"),
        (0.0001, "[0.0001]"),
        (0.00001234, "[1.234e-05]"),
        (0.1 + 0.2, "[0.3]"),
        (1e100, "[1e+100]"),
        (-2.5, "[-2.5]"),
        (f64::INFINITY, "[1e99]"),
        (f64::NEG_INFINITY, "[1e99]"),
        (f64::NAN, "[-999]"),
    ];
    cases
        .into_iter()
        .for_each(|(number, expected)| assert_eq!(written(number), expected));
}

#[test]
fn verbatim_numbers_are_repaired_as_upstream_does() {
    let cases = [
        ("", "-999"),
        ("-", "-999"),
        ("inf", "1e99"),
        ("infA", "1e99"),
        ("in", "-999"),
        ("-inf", "-1e99"),
        ("-in", "-999"),
        ("a", "-999"),
        ("-a", "-"),
        ("0a", "-999"),
        ("0e5", "e5"),
        ("-1a.0", "-1"),
        ("01.0a", "1.0"),
        ("-001", "-1"),
        ("000", "0"),
        ("000.", "0.0"),
        ("-0001.e-", "-1.0e-0"),
        ("-0001.0e-01", "-1.0e-01"),
        ("-000123e-234", "-123e-234"),
        ("-00111.e-01", "-111.0e-01"),
        ("-.e", "-0.0e0"),
        ("-.ea", "-0.0e0"),
        ("-.e+", "-0.0e+0"),
        ("-.0e+1", "-0.0e+1"),
        (".5.7", "0.5"),
        ("1.5.7", "1.5"),
        ("12e", "12e0"),
    ];
    cases
        .into_iter()
        .for_each(|(number, expected)| assert_eq!(rewritten(number), expected, "{number}"));
}
