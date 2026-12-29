use bytes::Bytes;
use crustacean_backup::{database::Row, uid::Uid};
use crustacean_blob::{
    evaluation::Stamp,
    inheritance::Stage,
    lineage::{Ancestor, GranuleId},
};
use crustacean_cipher::key::{Details, Salt, Seal};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_encryption::key::{CheckValue, DomainId, KeyId};
use crustacean_granules::{
    manager::ledger::Affinity,
    records::{
        CipherNote, FileKey, Inheritance, Kind, Lease, Sizing, SplitKey, StoredFile, affinity_key,
        decoded_history, decoded_history_key, encoded_history, encoded_stage, history_key,
        history_of,
    },
};
use crustacean_tenancy::stored::storable;
use crustacean_wire::uid;

const GRANULE: GranuleId = GranuleId([0x0102_0304_0506_0708, 0x1112_1314_1516_1718]);
const OTHER: GranuleId = GranuleId([7, 9]);
const PROTOCOL: [u8; 8] = 0x0FDB_00B0_7101_0000_u64.to_le_bytes();
const SIZED: [u8; 8] = 0x0FDB_00B0_7200_0000_u64.to_le_bytes();

fn range(begin: &'static [u8], end: &'static [u8]) -> KeyRange {
    KeyRange::new(Bytes::from_static(begin), Bytes::from_static(end)).expect("an ordered range")
}

fn seal(domain: i64) -> Seal {
    Seal {
        details: Details {
            domain: DomainId(domain),
            key: KeyId(5),
            salt: Salt(6),
        },
        check: CheckValue(7),
    }
}

fn file(cipher: Option<CipherNote>) -> StoredFile {
    StoredFile::whole(Version(40), Bytes::from_static(b"name"), 100, 250, cipher)
}

#[test]
fn a_file_key_orders_by_version_and_ends_with_its_kind() {
    let key = FileKey {
        granule: GRANULE,
        version: Version(0x0102),
        kind: Kind::Snapshot,
    };
    let expected = [
        &b"\xff\x02/bgf/"[..],
        &GRANULE.0[0].to_le_bytes(),
        &GRANULE.0[1].to_le_bytes(),
        &[0, 0, 0, 0, 0, 0, 1, 2],
        b"S",
    ]
    .concat();
    assert_eq!(key.encoded(), expected);
    assert_eq!(FileKey::decoded(&expected).ok(), Some(key));
    assert!(FileKey::all_of(GRANULE).contains(&key.encoded()));
    assert!(!FileKey::all_of(OTHER).contains(&key.encoded()));
}

#[test]
fn a_file_value_has_the_layout_of_its_protocol() {
    let plain = [
        &PROTOCOL[..],
        &4_i32.to_le_bytes(),
        b"name",
        &0_i64.to_le_bytes(),
        &100_i64.to_le_bytes(),
        &100_i64.to_le_bytes(),
        &[0],
    ]
    .concat();
    assert_eq!(file(None).encoded(Sizing::Stored), plain);
    let read = StoredFile::decoded(Version(40), &plain).expect("a readable file");
    assert_eq!(read.logical_bytes, 100);
    let sized = file(None).encoded(Sizing::Logical);
    assert_eq!(sized[..8], SIZED);
    assert_eq!(sized[sized.len() - 8..], 250_i64.to_le_bytes());
    assert_eq!(
        StoredFile::decoded(Version(40), &sized).ok(),
        Some(file(None))
    );
}

#[test]
fn an_encrypted_file_keeps_its_note() {
    let note = CipherNote {
        text: seal(3),
        header: seal(-3),
        vector: Bytes::from_static(&[9; 16]),
    };
    let stored = file(Some(note)).encoded(Sizing::Logical);
    let note_starts = 8 + 4 + 4 + 24 + 1;
    let first = [
        &3_i64.to_le_bytes()[..],
        &5_u64.to_le_bytes(),
        &7_u32.to_le_bytes(),
        &6_u64.to_le_bytes(),
    ]
    .concat();
    assert_eq!(stored[note_starts..note_starts + first.len()], first);
    let read = StoredFile::decoded(Version(40), &stored).expect("a readable file");
    assert_eq!(read.encoded(Sizing::Logical), stored);
    assert_eq!(read.cipher.map(|note| note.header), Some(seal(-3)));
}

#[test]
fn a_truncated_or_foreign_record_is_an_error() {
    let stored = file(None).encoded(Sizing::Logical);
    assert!((0..stored.len()).all(|end| StoredFile::decoded(Version(1), &stored[..end]).is_err()));
    assert!(FileKey::decoded(b"\xff\x02/bgl/").is_err());
    assert!(SplitKey::decoded(b"\xff\x02/bgs/short").is_err());
}

#[test]
fn a_lease_survives_its_encoding() {
    let lease = Lease {
        stamp: Stamp { epoch: 3, seqno: 8 },
        granule: GRANULE,
    };
    let stored = lease.encoded();
    assert_eq!(stored[8..16], 3_i64.to_le_bytes());
    assert_eq!(stored[16..24], 8_i64.to_le_bytes());
    assert_eq!(Lease::decoded(&stored).ok(), Some(lease));
}

#[test]
fn a_split_state_leaves_room_for_its_version() {
    let stored = encoded_stage(2);
    assert_eq!(stored[..12], [&PROTOCOL[..], &2_i32.to_le_bytes()].concat());
    assert_eq!(stored.len(), 12 + 10 + 4);
    assert_eq!(stored[22..], 12_i32.to_le_bytes());
    let committed = [&stored[..12], &77_i64.to_be_bytes(), &[0, 0]].concat();
    let read = Inheritance::decoded(&committed).expect("a readable state");
    assert_eq!((read.stage, read.since), (Stage::Assigned, Version(77)));
}

#[test]
fn a_history_entry_lists_its_parents() {
    let parents = [(b"a", b"c", 5), (b"c", b"m", 6)].map(|(begin, end, since)| Ancestor {
        range: range(begin, end),
        since: Version(since),
    });
    let place = range(b"a", b"m");
    let key = history_key(&place, Version(9));
    let born = decoded_history_key(&key).expect("a readable key");
    assert_eq!((&born.range, born.since), (&place, Version(9)));
    assert!(history_of(&place).expect("a section").contains(&key));
    let record = decoded_history(born, &encoded_history(GRANULE, &parents)).expect("a record");
    assert_eq!(record.id, GRANULE);
    assert_eq!(record.parents(), parents);
}

#[test]
fn a_first_granule_has_no_parents() {
    let stored = encoded_history(OTHER, &[]);
    assert_eq!(stored.len(), 8 + 16 + 4 + 4);
    let born = Ancestor {
        range: range(b"", b"\xff"),
        since: Version(1),
    };
    let record = decoded_history(born, &stored).expect("a record");
    assert!(record.parents().is_empty());
}

#[test]
fn a_restarted_worker_names_its_predecessor() {
    let predecessor = uid::Uid {
        first: 7,
        second: 9,
    };
    let row = Row {
        key: affinity_key(Uid([1, 2])),
        value: storable(&predecessor),
    };
    let expected = Affinity {
        worker: Uid([1, 2]),
        predecessor: Uid([7, 9]),
    };
    assert_eq!(Affinity::decoded(&row), Ok(expected));
}
