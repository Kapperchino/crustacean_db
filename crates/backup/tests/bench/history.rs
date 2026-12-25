use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_backup::{
    change::{Change, Kind},
    messages::Moment,
};
use crustacean_core::{atomic::AtomicOp, key::KeyRange, version::Version};

use super::Dice;

const ATOMIC: [(u8, AtomicOp); 12] = [
    (2, AtomicOp::Add),
    (6, AtomicOp::And),
    (7, AtomicOp::Or),
    (8, AtomicOp::Xor),
    (9, AtomicOp::AppendIfFits),
    (12, AtomicOp::Max),
    (13, AtomicOp::Min),
    (16, AtomicOp::ByteMin),
    (17, AtomicOp::ByteMax),
    (18, AtomicOp::Min),
    (19, AtomicOp::And),
    (20, AtomicOp::CompareAndClear),
];

pub type Rows = BTreeMap<Bytes, Bytes>;

pub fn at(version: i64, sub: u32) -> Moment {
    Moment {
        version: Version(version),
        sub,
    }
}

pub fn change(kind: u8, first: &'static [u8], second: &'static [u8]) -> Change {
    Change {
        kind: Kind(kind),
        first: Bytes::from_static(first),
        second: Bytes::from_static(second),
    }
}

pub fn key(dice: &Dice) -> Bytes {
    format!("k{:02}", dice.below(30)).into()
}

pub fn value(dice: &Dice) -> Bytes {
    (0..1 + dice.below(4))
        .map(|_| dice.below(4) as u8)
        .collect()
}

pub fn rolled(dice: &Dice) -> Change {
    match dice.below(6) {
        0 => Change::clearing(&KeyRange::covering(key(dice), [key(dice)])),
        1 | 2 => Change {
            kind: Kind::SET,
            first: key(dice),
            second: value(dice),
        },
        _ => Change {
            kind: Kind(ATOMIC[dice.below(12) as usize].0),
            first: key(dice),
            second: value(dice),
        },
    }
}

pub fn replayed(rows: &Rows, history: &[(Moment, Change)], longest_value: usize) -> Rows {
    let mut cleared = BTreeMap::new();
    let mut rows = rows.clone();
    history.iter().for_each(|(_, change)| match change.kind {
        Kind::CLEAR_RANGE => {
            let within = change.first.clone()..change.second.clone();
            (0..30)
                .map(|number| Bytes::from(format!("k{number:02}")))
                .filter(|key| within.contains(key))
                .for_each(|key| {
                    rows.remove(&key);
                    cleared.insert(key, ());
                });
        }
        Kind::SET => {
            cleared.remove(&change.first);
            rows.insert(change.first.clone(), change.second.clone());
        }
        kind => {
            let op = ATOMIC.iter().find(|(number, _)| *number == kind.0);
            let key = &change.first;
            let known = cleared.remove(key).map(|()| key.clone());
            let existing = known.or_else(|| rows.get(key).cloned());
            let is_kept = |result: &Bytes| {
                kind.0 != 20 || rows.contains_key(key) || Some(result) != existing.as_ref()
            };
            let result =
                op.expect("a known kind")
                    .1
                    .apply(existing.as_ref(), &change.second, longest_value);
            match result.filter(is_kept) {
                Some(result) => {
                    rows.insert(key.clone(), result);
                }
                None => {
                    rows.remove(key);
                    cleared.insert(key.clone(), ());
                }
            }
        }
    });
    rows
}

pub fn shuffled<T>(dice: &Dice, mut items: Vec<T>) -> Vec<T> {
    (1..items.len())
        .rev()
        .for_each(|last| items.swap(last, dice.below(last as u64 + 1) as usize));
    items
}
