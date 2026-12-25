use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_core::{
    key::{KeyRange, successor},
    selector::{Anchor, KeySelector},
};
use crustacean_storage::table::{Extent, Order};
use crustacean_storage_server::{
    scan::Stored,
    seek::{Landing, Room, Seek},
};

const EDGES: [&str; 5] = ["", "10", "25", "26", "\u{7f}"];

struct Random(u64);

impl Random {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 16) % bound
    }
}

struct Key(Bytes);

impl Stored for Key {
    fn key(&self) -> &[u8] {
        &self.0
    }

    fn value(&self) -> &[u8] {
        &[]
    }
}

struct Read {
    rows: Vec<Key>,
    extent: Extent,
}

fn read(keys: &BTreeSet<Bytes>, seek: &Seek, room: usize) -> Read {
    let most = match seek.room() {
        Room::Unlimited => seek.rows(),
        Room::Limited => seek.rows().min(room),
    };
    let within = keys.range(seek.range().begin().clone()..seek.range().end().clone());
    let found: Vec<_> = match seek.order() {
        Order::Ascending => within.cloned().map(Key).collect(),
        Order::Descending => within.rev().cloned().map(Key).collect(),
    };
    let extent = match found.len() > most {
        true => Extent::Limited,
        false => Extent::Exhausted,
    };
    Read {
        rows: found.into_iter().take(most).collect(),
        extent,
    }
}

fn is_backward(selector: &KeySelector) -> bool {
    selector.anchor == Anchor::BeforeKey && selector.offset <= 0
}

fn shard(selector: &KeySelector) -> KeyRange {
    EDGES
        .windows(2)
        .map(|edge| KeyRange::new(edge[0].into(), edge[1].into()).expect("ordered"))
        .find(|range| match is_backward(selector) {
            true => selector.key > range.begin() && selector.key <= range.end(),
            false => range.contains(&selector.key),
        })
        .expect("the shards cover every selector")
}

fn land(keys: &BTreeSet<Bytes>, selector: KeySelector, random: &mut Random) -> Found {
    let within = shard(&selector);
    let mut seek = Seek::new(selector, within);
    let room = 1 + random.below(4) as usize;
    let first = read(keys, &seek, room);
    let (rows, landing) = match seek.settle(&first.rows, first.extent) {
        Landing::ReadAgain => {
            let second = read(keys, &seek, room);
            let landing = seek.settle(&second.rows, second.extent);
            (second.rows, landing)
        }
        landing => (first.rows, landing),
    };
    match landing {
        Landing::At(index) => Found::Key(rows[index].0.clone()),
        Landing::Beyond { offset, from } => Found::Further(KeySelector {
            key: from,
            anchor: Anchor::BeforeKey,
            offset: offset + i32::from(offset < 0),
        }),
        Landing::ReadAgain => unreachable!("a pair of rows is enough"),
    }
}

#[derive(Debug, PartialEq)]
enum Found {
    Key(Bytes),
    Further(KeySelector),
    BeforeFirst,
    AfterLast,
}

fn follow(keys: &BTreeSet<Bytes>, selector: KeySelector, random: &mut Random) -> Found {
    let first: Bytes = EDGES[0].into();
    let last: Bytes = EDGES[EDGES.len() - 1].into();
    let mut found = Found::Further(selector);
    while let Found::Further(selector) = found {
        let backward = is_backward(&selector);
        found = match (backward, &selector.key) {
            (true, key) if *key == first => Found::BeforeFirst,
            (false, key) if *key == last => Found::AfterLast,
            _ => land(keys, selector, random),
        };
    }
    found
}

fn expected(keys: &BTreeSet<Bytes>, selector: &KeySelector) -> Found {
    let edge = match selector.anchor {
        Anchor::BeforeKey => selector.key.clone(),
        Anchor::AfterKey => successor(&selector.key),
    };
    let position = keys.range(..edge).count() as i64 + i64::from(selector.offset) - 1;
    usize::try_from(position).map_or(Found::BeforeFirst, |index| {
        keys.iter()
            .nth(index)
            .map_or(Found::AfterLast, |key| Found::Key(key.clone()))
    })
}

#[test]
fn following_every_landing_reaches_the_selected_key() {
    (1..400).for_each(|seed| {
        let mut random = Random(seed);
        let keys: BTreeSet<Bytes> = (0..random.below(40))
            .map(|_| format!("{:02}", random.below(50)).into())
            .collect();
        (0..100).for_each(|_| {
            let selector = KeySelector {
                key: format!("{:02}", random.below(50)).into(),
                anchor: [Anchor::BeforeKey, Anchor::AfterKey][random.below(2) as usize],
                offset: random.below(16) as i32 - 7,
            };
            assert_eq!(
                follow(&keys, selector.clone(), &mut random),
                expected(&keys, &selector),
                "{selector:?} over {keys:?}"
            );
        });
    });
}

#[test]
fn a_single_oversized_row_is_read_again_with_its_neighbour() {
    let keys = BTreeSet::from(["11".into(), "12".into(), "13".into()]);
    let selector = KeySelector {
        key: "13".into(),
        anchor: Anchor::BeforeKey,
        offset: -1,
    };
    let mut seek = Seek::new(selector.clone(), shard(&selector));
    assert_eq!((seek.rows(), seek.room()), (3, Room::Limited));
    let first = read(&keys, &seek, 1);
    assert_eq!(seek.settle(&first.rows, first.extent), Landing::ReadAgain);
    assert_eq!((seek.rows(), seek.room()), (2, Room::Unlimited));
    let second = read(&keys, &seek, 1);
    let landing = Landing::Beyond {
        offset: -1,
        from: "12".into(),
    };
    assert_eq!(seek.settle(&second.rows, second.extent), landing);
}

#[test]
fn any_offset_a_client_sends_asks_for_a_readable_number_of_rows() {
    let within = KeyRange::new(Bytes::from_static(b"a"), Bytes::from_static(b"z")).unwrap();
    let rows = || ["m", "k"].map(|key| Key(Bytes::from_static(key.as_bytes())));
    [i32::MIN, i32::MIN + 1, i32::MAX - 1, i32::MAX]
        .into_iter()
        .flat_map(|offset| [Anchor::BeforeKey, Anchor::AfterKey].map(|anchor| (offset, anchor)))
        .for_each(|(offset, anchor)| {
            let selector = KeySelector {
                key: Bytes::from_static(b"m"),
                anchor,
                offset,
            };
            let mut seek = Seek::new(selector, within.clone());
            assert!(i32::try_from(seek.rows()).is_ok());
            let Landing::Beyond { offset: left, .. } = seek.settle(&rows(), Extent::Exhausted)
            else {
                panic!("two rows cannot satisfy offset {offset}");
            };
            assert_eq!(left.signum(), offset.signum());
            assert!(left.unsigned_abs() >= offset.unsigned_abs() - 3);
        });
}
