use crustacean_commit_proxy::stamp;
use crustacean_core::version::{Version, Versionstamp};

const STAMP: Versionstamp = Versionstamp {
    version: Version(0x0102030405060708),
    batch: 0x090a,
};

fn filled(body: &[u8], offset: i32) -> Vec<u8> {
    let mut stamped = [body, &offset.to_le_bytes()].concat();
    let length = stamp::fill(&mut stamped, STAMP);
    stamped.truncate(length);
    stamped
}

#[test]
fn a_stamp_replaces_its_placeholder() {
    assert_eq!(
        filled(b"ab0123456789z", 2),
        b"ab\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0az"
    );
}

#[test]
fn a_placeholder_that_does_not_fit_is_left_alone() {
    assert_eq!(filled(b"0123456789", 1), b"0123456789");
    assert_eq!(filled(b"0123456789", -1), b"0123456789");
    assert_eq!(filled(b"0123456789", i32::MAX), b"0123456789");
}

#[test]
fn a_parameter_without_a_position_keeps_its_length() {
    let mut short = *b"abc";
    assert_eq!(stamp::fill(&mut short, STAMP), 3);
    assert_eq!(&short, b"abc");
}
