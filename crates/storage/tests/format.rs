use crustacean_storage::{
    checksum::{Checksum, Digest, lookup3},
    location::Location,
    page::{HEADER_SIZE, PAGE_SIZE, PAYLOAD_SIZE, Page},
};

const WRITTEN_BY_FOUNDATIONDB: [(Checksum, &[u8; PAGE_SIZE]); 3] = [
    (Checksum::Lookup3, include_bytes!("pages/version-0.page")),
    (Checksum::Crc32c, include_bytes!("pages/version-1.page")),
    (Checksum::Xxh3, include_bytes!("pages/version-2.page")),
];

#[test]
fn pages_match_the_bytes_foundationdb_writes() {
    WRITTEN_BY_FOUNDATIONDB
        .into_iter()
        .for_each(|(checksum, expected)| {
            let original = Page::from(*expected);
            assert!(original.is_intact(), "{checksum:?} is accepted");
            let mut page = Page::empty(checksum, original.sequence(), Location::START);
            assert!(page.append(original.payload()).is_empty());
            page.seal_popped(original.popped());
            assert!(page.as_bytes() == expected, "{checksum:?} is reproduced");
        });
}

#[test]
fn any_flipped_bit_is_detected() {
    WRITTEN_BY_FOUNDATIONDB
        .into_iter()
        .for_each(|(checksum, original)| {
            (0..PAGE_SIZE).for_each(|at| {
                let mut bytes = *original;
                bytes[at] ^= 1 << (at % 8);
                assert!(!Page::from(bytes).is_intact(), "{checksum:?} byte {at}");
            });
        });
}

#[test]
fn a_full_page_ends_where_the_next_begins() {
    let mut page = Page::empty(Checksum::Xxh3, Location(8192), Location::START);
    let contents = vec![7; PAYLOAD_SIZE + 5];
    assert_eq!(page.append(&contents).len(), 5);
    assert_eq!(page.room(), 0);
    assert_eq!(
        page.end(),
        Location(8192 + (HEADER_SIZE + PAYLOAD_SIZE) as i64)
    );
    assert_eq!(page.end(), page.sequence().next_page());
}

const HASHED_BY_LOOKUP3: [(usize, Digest); 10] = [
    (
        0,
        Digest {
            primary: 0xdead_beef,
            secondary: 0xdead_beef,
        },
    ),
    (
        1,
        Digest {
            primary: 0x789c_5f5c,
            secondary: 0xadb6_1076,
        },
    ),
    (
        3,
        Digest {
            primary: 0x2c59_3e84,
            secondary: 0x22ea_77ae,
        },
    ),
    (
        4,
        Digest {
            primary: 0x5e41_18a1,
            secondary: 0x9386_5ee6,
        },
    ),
    (
        11,
        Digest {
            primary: 0xff68_cc58,
            secondary: 0x5196_2045,
        },
    ),
    (
        12,
        Digest {
            primary: 0xcc85_fa9a,
            secondary: 0x68d6_c33d,
        },
    ),
    (
        13,
        Digest {
            primary: 0xe287_c4cd,
            secondary: 0xce15_c84c,
        },
    ),
    (
        24,
        Digest {
            primary: 0xe6ae_ab3d,
            secondary: 0x8db5_8a80,
        },
    ),
    (
        25,
        Digest {
            primary: 0x9d27_9883,
            secondary: 0x704a_8a50,
        },
    ),
    (
        43,
        Digest {
            primary: 0x64a2_cd46,
            secondary: 0x627c_4e79,
        },
    ),
];

#[test]
fn every_tail_length_hashes_like_the_c_source() {
    let text = b"The quick brown fox jumps over the lazy dog";
    HASHED_BY_LOOKUP3.into_iter().for_each(|(length, digest)| {
        assert_eq!(lookup3(&text[..length], Digest::default()), digest);
    });
}
