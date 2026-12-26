mod bench;

use bench::{Bench, Dice};
use bytes::Bytes;
use crustacean_backup::{
    change::{Change, Decoded, Flaw, Kind, Seal},
    wire::Writer,
};
use crustacean_runtime::fault::Fault;

const SET_CHECKSUM: u32 = 0xe800_8944;
const CLEAR_CHECKSUM: u32 = 0x2ed5_e224;
const CHECKSUM: u8 = 0x80;
const INDEXED_CHECKSUM: u8 = 0xc0;

fn stored(kind: u8, first: &[u8], second: &[u8]) -> Bytes {
    Writer::default()
        .bytes(&[kind])
        .text(first)
        .text(second)
        .finish()
}

fn set() -> Change {
    Change {
        kind: Kind::SET,
        first: Bytes::from_static(b"key"),
        second: Bytes::from_static(b"value"),
    }
}

fn decoded(stored: Bytes) -> Decoded {
    Decoded::try_from(&stored).expect("the text is whole")
}

#[test]
fn a_matching_checksum_is_removed() {
    let checksum = SET_CHECKSUM.to_le_bytes();
    let plain = [b"value".as_slice(), &checksum].concat();
    let indexed = [plain.as_slice(), &[7, 0]].concat();
    let intact = |seal| Decoded {
        change: set(),
        seal,
        flaw: None,
    };
    let sealed = |index| {
        Some(Seal {
            checksum: SET_CHECKSUM,
            index,
        })
    };
    assert_eq!(
        decoded(stored(CHECKSUM, b"key", &plain)),
        intact(sealed(None))
    );
    assert_eq!(
        decoded(stored(INDEXED_CHECKSUM, b"key", &indexed)),
        intact(sealed(Some(7)))
    );
    assert_eq!(decoded(stored(0, b"key", b"value")), intact(None));
}

#[test]
fn a_single_key_clear_is_checked_in_its_full_form() {
    let checksum = CLEAR_CHECKSUM.to_le_bytes();
    let decoded = decoded(stored(CHECKSUM | 1, b"key\0", &checksum));
    let change = Change {
        kind: Kind::CLEAR_RANGE,
        first: Bytes::from_static(b"key"),
        second: Bytes::from_static(b"key\0"),
    };
    let seal = Some(Seal {
        checksum: CLEAR_CHECKSUM,
        index: None,
    });
    let flaw = None;
    assert_eq!(decoded, Decoded { change, seal, flaw });
}

#[test]
fn a_flaw_is_reported_and_the_change_is_kept() {
    let bench = Bench::new(&Dice::seeded(1));
    let wrong = [b"value".as_slice(), &9_u32.to_le_bytes()].concat();
    let mismatched = decoded(stored(CHECKSUM, b"key", &wrong));
    let flaw = Flaw::Mismatched {
        stored: 9,
        computed: SET_CHECKSUM,
    };
    assert_eq!(mismatched.flaw, Some(flaw));
    assert_eq!(mismatched.checked(&bench), set());
    let unterminated = decoded(stored(1, b"key", b""));
    assert_eq!(unterminated.flaw, Some(Flaw::Unterminated));
    unterminated.checked(&bench);
    let kinds: Vec<_> = bench.errors().iter().map(|event| event.kind).collect();
    let pair = [
        c"MutationRefUnexpectedError",
        c"MutationRefCorruptionDetected",
    ];
    assert_eq!(kinds, [pair, pair].concat());
}

#[test]
fn a_text_shorter_than_its_checksum_is_refused() {
    let short = stored(INDEXED_CHECKSUM, b"key", b"abcde");
    assert_eq!(Decoded::try_from(&short), Err(Fault::INTERNAL));
}
