use bytes::Bytes;
use crustacean_core::tag::{Locality, Tag};
use crustacean_runtime::fault::Fault;
use crustacean_shard_movement::{
    identity::Id,
    keyspace::{SERVER_TAGS, owned_by},
    mover::read_holding,
    placement::{Holding, Naming, Placement, TagBook, decode_tag, encode_tag},
    reasons::INCOMPATIBLE_RELEASE,
    records,
    region_map::Boundary,
    scrub::record,
};

use crate::{clock::Clock, dice::Dice};

const SERVERS: u64 = 9;

fn tag(server: u64) -> Tag {
    Tag {
        locality: Locality((server % 3) as i8),
        id: server as u16,
    }
}

fn book(naming: Naming, odd: Option<Tag>) -> TagBook {
    let rows: Vec<Boundary> = (1..=SERVERS)
        .map(|server| Boundary {
            key: owned_by(SERVER_TAGS, Id([server, 5])),
            value: encode_tag(odd.filter(|_| server == 3).unwrap_or(tag(server))),
        })
        .collect();
    TagBook::new(naming, &rows)
}

fn some_servers(dice: &Dice, least: u64) -> Vec<Id> {
    let mut servers: Vec<Id> = (1..=SERVERS).map(|server| Id([server, 5])).collect();
    let count = least + dice.below(4);
    while servers.len() as u64 > count {
        servers.remove(dice.below(servers.len() as u64) as usize);
    }
    servers
}

#[test]
fn placements_survive_every_encoding() {
    (1..=300).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let (sources, destinations) = (some_servers(&dice, 1), some_servers(&dice, 0));
        let anonymous = Placement::anonymous(sources.clone(), destinations.clone());
        let books = [
            book(Naming::Servers, None),
            book(Naming::Tags, None),
            book(
                Naming::Tags,
                Some(Tag {
                    locality: Locality::UPGRADED,
                    id: 3,
                }),
            ),
        ];
        books.iter().for_each(|book| {
            assert_eq!(
                book.encode(&sources, &destinations)
                    .and_then(|value| book.decode(&value)),
                Ok(anonymous.clone())
            );
        });
        let destination_move = match destinations.is_empty() {
            true => Id::NONE,
            false => Id([seed, 1]),
        };
        let located = Placement {
            source_move: Id([seed, 2]),
            destination_move,
            ..anonymous
        };
        assert_eq!(books[0].decode(&located.encode_located()), Ok(located));
    });
}

#[test]
fn an_empty_value_places_nothing() {
    let placement = book(Naming::Servers, None).decode(&Bytes::new());
    assert_eq!(placement, Ok(Placement::default()));
}

#[test]
fn old_tags_are_read() {
    let old = |id: i16| {
        let release = 0x0fdb_00a5_5000_0000_u64.to_le_bytes();
        Bytes::from([release.as_slice(), &id.to_le_bytes()].concat())
    };
    assert_eq!(decode_tag(&old(-100)), Ok(Tag::INVALID));
    assert_eq!(decode_tag(&old(-1)), Ok(Tag::TRANSACTION_STATE));
    assert_eq!(
        decode_tag(&old(4)).map(|tag| tag.locality),
        Ok(Locality::UPGRADED)
    );
}

#[test]
fn values_of_unreadable_releases_are_refused() {
    let refusal = Fault::genuine(INCOMPATIBLE_RELEASE);
    let stamped = |release: u64| {
        let body = [7_u8; 64];
        Bytes::from([release.to_le_bytes().as_slice(), &body].concat())
    };
    let book = book(Naming::Servers, None);
    [
        0,
        0x0fdb_00a2_0006_0000,
        0x0fdb_00b0_7500_0000,
        0x1fdb_00b0_7500_0000,
        u64::MAX,
    ]
    .into_iter()
    .for_each(|release| {
        let value = stamped(release);
        assert_eq!(decode_tag(&value), Err(refusal), "{release:x}");
        assert_eq!(book.decode(&value), Err(refusal), "{release:x}");
        assert_eq!(Holding::decode(&value), Err(refusal), "{release:x}");
    });
    [
        0x0fdb_00a2_0006_0001,
        0x0fdb_00b0_74ff_ffff,
        0x1fdb_00b0_7300_0000,
    ]
    .into_iter()
    .for_each(|release| assert!(decode_tag(&stamped(release)).is_ok(), "{release:x}"));
}

#[test]
fn an_unreadable_tag_only_spoils_tagged_placements() {
    let rows = [Boundary {
        key: owned_by(SERVER_TAGS, Id([1, 5])),
        value: Bytes::from_static(&[0; 11]),
    }];
    let refusal = Fault::genuine(INCOMPATIBLE_RELEASE);
    let [named, tagged] = [Naming::Servers, Naming::Tags].map(|naming| TagBook::new(naming, &rows));
    let plain = named
        .encode(&[Id([1, 5])], &[])
        .expect("names need no tags");
    assert!(tagged.decode(&plain).is_ok());
    assert_eq!(tagged.encode(&[Id([1, 5])], &[]), Err(refusal));
    let written = book(Naming::Tags, None);
    let written = written
        .encode(&[Id([1, 5])], &[])
        .expect("tags are readable");
    assert_eq!(named.decode(&written), Err(refusal));
}

#[test]
fn unknown_phases_keep_their_numbers() {
    (-3..9).for_each(|number| {
        assert_eq!(i32::from(records::Phase::from(number)), number);
        assert_eq!(i32::from(record::Phase::from(number)), number);
    });
    assert_eq!(records::Phase::from(5), records::Phase::Unknown(5));
    assert_eq!(record::Phase::from(5), record::Phase::Unknown(5));
}

#[test]
fn holdings_survive_encoding() {
    let holdings = [
        Holding::Nothing,
        Holding::Assigned,
        Holding::Empty,
        Holding::Located(Id([4, 8])),
    ];
    holdings
        .into_iter()
        .for_each(|holding| assert_eq!(Holding::decode(&holding.encode()), Ok(holding)));
    assert!(!Holding::Nothing.is_assigned());
    assert!(!Holding::Located(Id([4, 0])).is_assigned());
    assert!(Holding::Empty.is_assigned());
}

#[test]
fn a_holding_of_an_unknown_kind_of_move_raises_an_alarm() {
    let clock = Clock::new(Dice::seeded(1));
    let read = |holding: Holding| {
        assert_eq!(read_holding(&clock, &holding.encode()), Ok(holding));
        clock.faults().len()
    };
    let alarms = (0..3).map(|kind| read(Holding::Located(Id([4, 0x100 | kind]))));
    assert_eq!(alarms.max(), Some(0));
    assert_eq!(read(Holding::Located(Id([4, 0]))), 0);
    assert_eq!(read(Holding::Located(Id([4, 0x103]))), 1);
}
