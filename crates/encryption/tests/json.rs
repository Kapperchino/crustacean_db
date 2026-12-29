use crustacean_encryption::json::{Flaw, Json, Malformed, Spelling};

fn read(text: &[u8]) -> Result<Json, Malformed> {
    Json::try_from(text)
}

#[test]
fn a_document_survives_a_round_trip() {
    let every_byte = Json::Text((0..=255).collect());
    let document = Json::object([
        ("version", Json::Integer(1)),
        ("key", every_byte),
        ("largest", Json::Integer(u64::MAX.into())),
        ("smallest", Json::Integer(i64::MIN.into())),
        ("real", Json::Real(-2.5)),
        (
            "nested",
            Json::Array(vec![Json::Null, Json::Array(Vec::new())]),
        ),
        ("empty", Json::object([])),
        ("truth", Json::Boolean(true)),
    ]);
    assert_eq!(read(&document.to_bytes()), Ok(document));
}

#[test]
fn text_is_escaped_like_the_original_writer() {
    let text = Json::Text(b"a\"\\/\x08\x0c\n\r\t\x01\x1f\x7f\xff".to_vec());
    let expected = b"\"a\\\"\\\\/\\b\\f\\n\\r\\t\\u0001\\u001F\x7f\xff\"";
    assert_eq!(text.to_bytes(), expected);
}

#[test]
fn unicode_escapes_become_utf_8() {
    let text = |escaped: &str| read(format!("\"{escaped}\"").as_bytes());
    let utf_8 = |text: &str| Ok(Json::Text(text.as_bytes().to_vec()));
    assert_eq!(text("\\u0041\\u00e9\\u20AC"), utf_8("Aé€"));
    assert_eq!(text("\\ud83d\\ude00"), utf_8("😀"));
    let broken = ["\\ud83d", "\\ud83d\\u0041", "\\u12g4", "\\u12", "\\x", "\\"];
    assert!(broken.iter().all(|escaped| text(escaped).is_err()));
}

#[test]
fn numbers_keep_their_kind() {
    assert_eq!(read(b" -0 "), Ok(Json::Integer(0)));
    assert_eq!(
        read(b"18446744073709551615"),
        Ok(Json::Integer(u64::MAX.into()))
    );
    assert_eq!(read(b"18446744073709551616"), Ok(Json::Real(2f64.powi(64))));
    assert_eq!(read(b"1.0"), Ok(Json::Real(1.0)));
    assert_eq!(read(b"1E+2"), Ok(Json::Real(100.0)));
    assert_eq!(read(b"1").map(|json| json.as_integer::<i32>()), Ok(Some(1)));
    assert_eq!(read(b"-1").map(|json| json.as_integer::<u64>()), Ok(None));
}

#[test]
fn malformed_documents_are_refused_where_the_original_reader_stops() {
    let broken = [
        ("", Flaw::Empty, 0),
        (" ", Flaw::Empty, 1),
        ("nul", Flaw::Value, 3),
        ("[1,]", Flaw::Value, 3),
        ("[1", Flaw::ItemEnd, 2),
        ("[1 2]", Flaw::ItemEnd, 3),
        ("{\"a\"}", Flaw::Colon, 4),
        ("{\"a\":1,}", Flaw::MemberName, 7),
        ("{\"a\":1]", Flaw::MemberEnd, 6),
        ("{a:1}", Flaw::MemberName, 1),
        ("01", Flaw::Continued, 1),
        ("-", Flaw::Value, 1),
        ("1.", Flaw::Fraction, 2),
        (".5", Flaw::Value, 0),
        ("1e", Flaw::Exponent, 2),
        ("[1e999]", Flaw::Magnitude, 1),
        ("\"a", Flaw::Quotation, 2),
        ("\"\n\"", Flaw::Escape, 1),
        ("\"a\\x\"", Flaw::Escape, 2),
        ("\"a\\", Flaw::Escape, 2),
        ("\"a\\u12g4\"", Flaw::HexDigit, 2),
        ("\"\\ud83d\\u0041\"", Flaw::Surrogate, 1),
        ("{} {}", Flaw::Continued, 3),
        ("+1", Flaw::Value, 0),
        ("[,1]", Flaw::Value, 1),
    ];
    broken.iter().for_each(|(text, flaw, offset)| {
        let malformed = Malformed {
            flaw: *flaw,
            offset: *offset,
        };
        assert_eq!(read(text.as_bytes()), Err(malformed), "{text}");
    });
}

#[test]
fn the_first_of_two_equal_names_counts() {
    let document = read(b"{\"a\":1,\"a\":2}").expect("well formed");
    assert_eq!(document.member("a"), Some(&Json::Integer(1)));
    assert_eq!(document.member("b"), None);
    assert_eq!(Json::Null.member("a"), None);
}

#[test]
fn reals_in_the_byte_spelling_are_summed_digit_by_digit() {
    let read = |text: &[u8]| Json::read(text, Spelling::Bytes);
    assert_eq!(
        read(b"0.06951537853084733"),
        Ok(Json::Real(0.069_515_378_530_847_34))
    );
    assert_eq!(read(b"-2.5e2"), Ok(Json::Real(-250.0)));
    assert_eq!(read(b"5E-1"), Ok(Json::Real(0.5)));
}
