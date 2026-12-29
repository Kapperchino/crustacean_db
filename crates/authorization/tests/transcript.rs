use crustacean_authorization::transcript::Dialect;

fn decoded(dialect: Dialect, code: &str) -> Option<Vec<u8>> {
    dialect.decode(code.as_bytes())
}

#[test]
fn every_length_survives_a_round_trip() {
    let plain: Vec<u8> = (0..=255).rev().collect();
    [Dialect::Standard, Dialect::Link]
        .into_iter()
        .flat_map(|dialect| (0..plain.len()).map(move |length| (dialect, length)))
        .for_each(|(dialect, length)| {
            let plain = &plain[..length];
            let code = dialect.encode(plain);
            assert_eq!(code.len(), dialect.encoded_length(length));
            assert_eq!(decoded(dialect, &code).as_deref(), Some(plain));
            let room = dialect.decoded_length(code.len());
            assert!(room.is_some_and(|room| room >= length));
        });
}

#[test]
fn the_dialects_differ_in_two_letters_and_padding() {
    let plain = [0xfb, 0xff, 0xfe, 0xff];
    assert_eq!(Dialect::Standard.encode(&plain), "+//+/w==");
    assert_eq!(Dialect::Link.encode(&plain), "-__-_w");
    assert_eq!(decoded(Dialect::Link, "+//+/w"), None);
    assert_eq!(decoded(Dialect::Standard, "-__-_w=="), None);
}

#[test]
fn broken_codes_are_refused() {
    ["A", "AB", "ABC", "A===", "====", "AB=C", "AAAA====", "AB C"]
        .iter()
        .for_each(|code| assert_eq!(decoded(Dialect::Standard, code), None, "{code}"));
    ["A", "ABCDE", "AB==", "AB#D"]
        .iter()
        .for_each(|code| assert_eq!(decoded(Dialect::Link, code), None, "{code}"));
    assert_eq!(Dialect::Link.decoded_length(5), None);
}

#[test]
fn surplus_bits_are_ignored() {
    assert_eq!(decoded(Dialect::Link, "Zh"), Some(b"f".to_vec()));
    assert_eq!(decoded(Dialect::Standard, "Zh=="), Some(b"f".to_vec()));
    assert_eq!(decoded(Dialect::Standard, ""), Some(Vec::new()));
}
