use crustacean_storage::{
    checksum::Checksum,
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
