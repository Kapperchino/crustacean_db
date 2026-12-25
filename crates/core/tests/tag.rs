use crustacean_core::tag::{Locality, Tag};

#[test]
fn tags_keep_their_wire_bytes_and_order() {
    let tags = [
        Tag {
            locality: Locality::LOG_ROUTER,
            id: 0x0102,
        },
        Tag::INVALID,
        Tag::TRANSACTION_STATE,
        Tag {
            locality: Locality(3),
            id: 7,
        },
    ];
    assert_eq!(tags[0].encoded(), [0xfe, 0x02, 0x01]);
    assert!(tags.is_sorted());
    assert_eq!(tags.map(|tag| Tag::from(tag.encoded())), tags);
    assert_eq!(tags.map(|tag| tag.locality.table_index()), [5, 3, 3, 6]);
    assert_eq!(tags[3].to_string(), "3:7");
}
