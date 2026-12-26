use bytes::Bytes;
use crustacean_core::{error::ErrorCode, tuple};
use crustacean_runtime::fault::Fault;
use crustacean_telemetry::{
    layout::{Layout, Topic, compressed},
    rules::{Identity, Recording, Rule, Rulebook},
};

fn rule(words: &[&str], numbers: &[i64]) -> Rule {
    let words = words.iter().map(|word| tuple::bytes(word.as_bytes()));
    let numbers = numbers.iter().map(|number| tuple::of_integer(*number));
    let packed = words.chain(numbers).collect::<Vec<_>>().concat();
    Rule::parsed(&tuple::of_integer(3), &packed.into()).unwrap()
}

fn meter() -> Identity {
    let [name, kind, id] = ["Reads", "Int64", "77"].map(|text| Bytes::from_static(text.as_bytes()));
    Identity { name, kind, id }
}

fn ruling<const N: usize>(rules: [Rule; N]) -> Recording {
    Rulebook::from(Vec::from(rules)).ruling(&meter(), b"1.2.3.4:5")
}

#[test]
fn the_last_covering_rule_decides() {
    let every = || rule(&["", "", "", ""], &[1, 10]);
    assert_eq!(ruling([]), Recording::Off);
    assert_eq!(ruling([every()]), Recording::From(10));
    let off = rule(&["ead", "Int64", "3.4", "7"], &[0, 5]);
    assert_eq!(ruling([every(), off.clone()]), Recording::Off);
    assert_eq!(ruling([off, every()]), Recording::From(10));
    let others = [
        ["Writes", "", "", ""],
        ["", "Int64x", "", ""],
        ["", "", "9", ""],
        ["", "", "", "777"],
    ];
    others.iter().for_each(|words| {
        assert_eq!(ruling([rule(words, &[1, 0])]), Recording::Off);
    });
}

#[test]
fn a_short_rule_records_nothing() {
    assert_eq!(ruling([rule(&[], &[])]), Recording::Off);
    assert_eq!(ruling([rule(&["", "", "", ""], &[7])]), Recording::From(0));
}

#[test]
fn unreadable_rules_are_refused() {
    let refused = Err(Fault::genuine(ErrorCode::INVALID_TUPLE_TYPE));
    let [number, text] = [tuple::of_integer(1), tuple::bytes(b"a")];
    assert_eq!(Rule::parsed(&number, &number), refused);
    assert_eq!(Rule::parsed(&text, &text), refused);
    assert_eq!(Rule::parsed(&number, &Bytes::from_static(b"\x7f")), refused);
}

#[test]
fn keys_follow_the_layout() {
    let layout = Layout::new(Bytes::from_static(b"m/"));
    let rules = layout.rules();
    assert_eq!(rules.begin(), &b"m/\x01Rules\0\x14"[..]);
    assert_eq!(rules.end(), &b"m/\x01Rules\x01"[..]);
    let key = Bytes::from_static(b"m/\x01Rules\0\x15\x07");
    assert_eq!(layout.rule_number(&key), &b"\x15\x07"[..]);
    assert_eq!(
        layout.address(b"h"),
        &b"m/\x01Enum\0\x01Address\0\x01h\0"[..]
    );
    let kind = &b"m/\x01Enum\0\x01NameType\0\x01Reads\0\x01Int64\0"[..];
    assert_eq!(layout.kind(&meter()), kind);
    let topics = [Topic::Rules, Topic::Enumerations, Topic::Fields];
    let changed = topics.map(|topic| layout.changed(topic));
    let expected = ["RulesChanged", "EnumsChanged", "FieldsChanged"];
    assert_eq!(changed, expected.map(|name| format!("m/\x01{name}\0")));
}

#[test]
fn numbers_are_compressed() {
    let cases: [(i64, &[u8]); 9] = [
        (0, &[0x80]),
        (63, &[0xbf]),
        (64, &[0xc0, 0x40]),
        (8191, &[0xdf, 0xff]),
        (8192, &[0xe0, 0x20, 0x00]),
        (-1, &[0x7f]),
        (-64, &[0x40]),
        (-65, &[0x3f, 0xbf]),
        (
            i64::MAX,
            &[0xff, 0xc0, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
        ),
    ];
    cases.iter().for_each(|(number, expected)| {
        assert_eq!(compressed(*number), *expected, "{number}");
    });
}
