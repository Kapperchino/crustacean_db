use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
};

use bytes::Bytes;
use crustacean_bench::{bench::Bench, dice::Dice as Seeded};
use crustacean_core::{
    atomic::{AtomicOp, VALUE_SIZE_LIMIT},
    key::{KeyRange, successor},
    protocol::Row,
    selector::{Anchor, KeySelector},
};
use crustacean_read_your_writes::{
    change::{Change, Changes},
    known::Known,
    ledger::{Ledger, Step},
    page::{Limits, Page, Query, Rest},
    scan::{Reader, Source},
    selector::{Extremes, KeyLimits},
    view::{Sight, View},
    written::{Claim, Written},
};
use crustacean_runtime::host::Operation;
use futures::{FutureExt, executor::block_on};

type Table = BTreeMap<Bytes, Bytes>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Subject {
    Offsets,
    Removals,
}

struct Dice {
    state: u64,
    subject: Subject,
}

impl Dice {
    fn below(&mut self, limit: u64) -> u64 {
        self.state ^= self.state << 13;
        self.state ^= self.state >> 7;
        self.state ^= self.state << 17;
        self.state % limit
    }

    fn key(&mut self) -> Bytes {
        let letter = b'a' + self.below(6) as u8;
        let tail = [b"".as_slice(), b"\0", b"\0\0", b"m"][self.below(4) as usize];
        [&[letter], tail].concat().into()
    }

    fn range(&mut self) -> KeyRange {
        let (left, right) = (self.key(), self.key());
        KeyRange::new(left.clone().min(right.clone()), left.max(right)).unwrap()
    }

    fn selector(&mut self) -> KeySelector {
        KeySelector {
            key: self.key(),
            anchor: [Anchor::BeforeKey, Anchor::AfterKey][self.below(2) as usize],
            offset: match (self.below(2), self.subject) {
                (0, _) | (_, Subject::Removals) => 1,
                (_, Subject::Offsets) => self.below(9) as i32 - 4,
            },
        }
    }

    fn limits(&mut self) -> Limits {
        let rows = self.below(6) as i32 + 1;
        let bytes = self.below(60) as i32 + 1;
        let (rows, bytes) = match self.below(4) {
            0 => (Some(1000), None),
            1 => (Some(rows), None),
            2 => (None, Some(bytes)),
            _ => (Some(rows), Some(bytes)),
        };
        Limits {
            rows,
            least_rows: 1,
            bytes,
        }
    }
}

fn last() -> Bytes {
    Bytes::from_static(b"\xff")
}

fn position(table: &Table, selector: &KeySelector) -> i64 {
    let before = match selector.anchor {
        Anchor::BeforeKey => table.range(..selector.key.clone()).count(),
        Anchor::AfterKey => table.range(..=selector.key.clone()).count(),
    };
    before as i64 + i64::from(selector.offset) - 1
}

fn found(table: &Table, selector: &KeySelector) -> Bytes {
    usize::try_from(position(table, selector)).map_or(Bytes::new(), |index| {
        table.keys().nth(index).cloned().unwrap_or_else(last)
    })
}

fn selected(table: &Table, query: &Query) -> Vec<Row> {
    let begin = found(table, &query.begin);
    let end = found(table, &query.end);
    table
        .iter()
        .filter(|(key, _)| begin <= **key && **key < end)
        .map(|(key, value)| Row {
            key: key.clone(),
            value: value.clone(),
        })
        .collect()
}

fn limited(rows: Vec<Row>, mut limits: Limits) -> (Vec<Row>, Rest) {
    let total = rows.len();
    let mut kept = Vec::new();
    for row in rows {
        if !limits.is_reached() {
            limits = limits.after(&row);
            kept.push(row);
        }
    }
    let rest = Rest::from(kept.len() < total || limits.is_reached());
    (kept, rest)
}

struct Store {
    table: Table,
    asked: RefCell<usize>,
}

impl Store {
    fn page(&self, query: &Query, rows: Vec<Row>) -> Operation<Page> {
        *self.asked.borrow_mut() += 1;
        let count = self.table.len() as i64;
        let (rows, rest) = limited(rows, query.limits);
        let page = Page {
            rows: rows.into(),
            rest,
            extremes: Extremes {
                begin: position(&self.table, &query.begin) < 0,
                end: position(&self.table, &query.end) >= count && query.end.offset > 1,
            },
            through: None,
        };
        async move { Ok(page) }.boxed_local()
    }
}

impl Source for Store {
    fn value(&self, key: &Bytes) -> Operation<Option<Bytes>> {
        let value = self.table.get(key).cloned();
        async move { Ok(value) }.boxed_local()
    }

    fn forward(&self, query: &Query) -> Operation<Page> {
        self.page(query, selected(&self.table, query))
    }

    fn backward(&self, query: &Query) -> Operation<Page> {
        let mut rows = selected(&self.table, query);
        rows.reverse();
        self.page(query, rows)
    }
}

fn write(dice: &mut Dice, written: &mut Written, table: &mut Table) {
    let claim = [Claim::Free, Claim::Conflicting][dice.below(2) as usize];
    let key = dice.key();
    match dice.below(5) {
        0 => {
            let range = dice.range();
            if !range.is_empty() {
                written.clear(&range, claim).unwrap();
                table.retain(|key, _| !range.contains(key));
            }
        }
        1 => {
            written.claim(&KeyRange::single(key)).unwrap();
        }
        2 => {
            let value: Bytes = vec![b'v'; dice.below(5) as usize].into();
            let change = Change::Set(Some(value.clone()));
            written.mutate(key.clone(), change, claim).unwrap();
            table.insert(key, value);
        }
        _ => {
            let op = [
                AtomicOp::Add,
                AtomicOp::AppendIfFits,
                AtomicOp::ByteMax,
                match dice.subject {
                    Subject::Offsets => AtomicOp::Or,
                    Subject::Removals => AtomicOp::CompareAndClear,
                },
                AtomicOp::Xor,
                AtomicOp::Min,
            ][dice.below(6) as usize];
            let operand: Bytes = vec![dice.below(3) as u8; dice.below(4) as usize + 1].into();
            let change = Change::Atomic {
                op,
                operand: operand.clone(),
            };
            written.mutate(key.clone(), change, claim).unwrap();
            match op.apply(table.get(&key), &operand, VALUE_SIZE_LIMIT) {
                Some(value) => table.insert(key, value),
                None => table.remove(&key),
            };
        }
    }
}

#[test]
fn reads_with_offsets_agree_with_a_plain_table() {
    compare_reads(Subject::Offsets);
}

#[test]
fn reads_of_removed_keys_agree_with_a_plain_table() {
    compare_reads(Subject::Removals);
}

fn compare_reads(subject: Subject) {
    let key_limits = KeyLimits {
        ordinary: 10_000,
        system: 30_000,
        last: last(),
    };
    for seed in 1..3000 {
        let host = Bench::new(Seeded::seeded(seed));
        let mut dice = Dice {
            state: seed.wrapping_mul(0x9e37_79b9_7f4a_7c15),
            subject,
        };
        let table: Table = (0..dice.below(12))
            .map(|_| (dice.key(), Bytes::from(vec![b'd'; dice.below(4) as usize])))
            .collect();
        let store = Store {
            table: table.clone(),
            asked: RefCell::default(),
        };
        let mut merged = table;
        let mut written = Written::default();
        let known = RefCell::new(Known::default());
        let reader = Reader {
            source: &store,
            host: &host,
            known: &known,
            limits: &key_limits,
            most_bytes: 80_000,
        };
        for step in 0..12 {
            (0..dice.below(4)).for_each(|_| write(&mut dice, &mut written, &mut merged));
            let view = View::new(&known.borrow(), &written, Sight::Guarded, &Bytes::new()).unwrap();
            let query = Query {
                begin: dice.selector(),
                end: dice.selector(),
                limits: dice.limits(),
            };
            let story = format!("seed {seed} step {step} {query:?}");
            let expected = selected(&merged, &query);
            match dice.below(4) {
                0 => {
                    let key = dice.key();
                    let mut view = view.clone();
                    reader.view_at(&mut view, &key).unwrap();
                    let value = block_on(reader.value(&key, view.clone())).unwrap();
                    assert_eq!(value.as_ref(), merged.get(&key), "{story} {key:?}");
                }
                1 => {
                    let resolved = block_on(reader.key(query.begin.clone(), &view))
                        .unwrap_or_else(|fault| panic!("{story} {fault:?}"));
                    assert_eq!(resolved, found(&merged, &query.begin), "{story}");
                }
                2 => {
                    let page = block_on(reader.forward(query.clone(), &view)).expect(&story);
                    check(&page, expected, query.limits, &story);
                }
                _ => {
                    let page = block_on(reader.backward(query.clone(), &view)).expect(&story);
                    let expected = expected.into_iter().rev().collect();
                    check(&page, expected, query.limits, &story);
                }
            }
        }
        assert!(*store.asked.borrow() <= 60);
    }
}

fn check(page: &Page, expected: Vec<Row>, limits: Limits, story: &str) {
    let rows = page.rows.to_vec();
    match limits.bytes {
        None => {
            let (expected, _) = limited(expected, limits);
            assert_eq!(rows, expected, "{story}");
        }
        Some(_) => {
            assert!(expected.starts_with(&rows), "{story} {rows:?} {expected:?}");
            assert!(rows.is_empty() == expected.is_empty(), "{story}");
            assert!(page.rest == Rest::More || rows == expected, "{story}");
        }
    }
}

#[test]
fn every_mutation_costs_one_node() {
    let key = Bytes::from_static(b"k");
    let set = || Change::Set(Some(Bytes::from_static(b"v")));
    let mut written = Written::default();
    assert!(written.is_empty());
    assert_eq!(written.mutate(key.clone(), set(), Claim::Free).unwrap(), 1);
    assert_eq!(written.mutate(key.clone(), set(), Claim::Free).unwrap(), 1);
    let single = KeyRange::single(key.clone());
    assert_eq!(written.clear(&single, Claim::Conflicting).unwrap(), 2);
    assert_eq!(written.cursor(&key).unwrap().end(), successor(&key));
    assert!(!written.is_empty());
}

#[test]
fn replayed_steps_reproduce_the_merged_table() {
    for seed in 1..3000_u64 {
        let mut dice = Dice {
            state: seed.wrapping_mul(0x9e37_79b9_7f4a_7c15),
            subject: Subject::Removals,
        };
        let mut table: Table = (0..dice.below(12))
            .map(|_| (dice.key(), Bytes::from(vec![b'd'; dice.below(4) as usize])))
            .collect();
        let mut merged = table.clone();
        let mut claimed = BTreeSet::new();
        let ledger = Ledger::default();
        let keys: Vec<Bytes> = every_key();
        for _ in 0..dice.below(12) {
            let claim = [Claim::Free, Claim::Conflicting][dice.below(2) as usize];
            let range = match dice.below(2) {
                0 => dice.range(),
                _ => KeyRange::single(dice.key()),
            };
            let operand: Bytes = vec![b'v'; dice.below(4) as usize + 1].into();
            let single = KeyRange::single(range.begin().clone());
            let touched = match dice.below(4) {
                0 if !range.is_empty() => {
                    ledger.clear(&range, claim).unwrap();
                    merged.retain(|key, _| !range.contains(key));
                    (range, claim)
                }
                1 if !range.is_empty() => {
                    ledger.claim(&range).unwrap();
                    (range, Claim::Conflicting)
                }
                2 => {
                    let key = single.begin().clone();
                    let change = Change::Set(Some(operand.clone()));
                    ledger.mutate(key.clone(), change, claim).unwrap();
                    merged.insert(key, operand);
                    (single, claim)
                }
                _ => {
                    let key = single.begin().clone();
                    let op = [AtomicOp::Add, AtomicOp::CompareAndClear][dice.below(2) as usize];
                    let change = Change::Atomic {
                        op,
                        operand: operand.clone(),
                    };
                    ledger.mutate(key.clone(), change, claim).unwrap();
                    match op.apply(merged.get(&key), &operand, VALUE_SIZE_LIMIT) {
                        Some(value) => merged.insert(key, value),
                        None => merged.remove(&key),
                    };
                    (single, claim)
                }
            };
            if let (range, Claim::Conflicting) = touched {
                claimed.extend(keys.iter().filter(|key| range.contains(key)).cloned());
            }
        }
        let everything = KeyRange::new(Bytes::new(), Bytes::from_static(b"\xff\xff")).unwrap();
        let mut replayed = BTreeSet::new();
        for step in ledger.replay(&everything).unwrap() {
            match step {
                Step::Clear(range) => table.retain(|key, _| !range.contains(key)),
                Step::Claim(range) => {
                    replayed.extend(keys.iter().filter(|key| range.contains(key)).cloned());
                }
                Step::Apply { key, change } => {
                    let changed = Changes::from(change).resolve(table.get(&key)).unwrap();
                    match changed {
                        Some(value) => table.insert(key, value),
                        None => table.remove(&key),
                    };
                }
            }
        }
        assert_eq!(table, merged, "seed {seed}");
        assert_eq!(replayed, claimed, "seed {seed}");
    }
}

fn every_key() -> Vec<Bytes> {
    let tails = [b"".as_slice(), b"\0", b"\0\0", b"m"];
    (b'a'..b'g')
        .flat_map(|letter| tails.map(|tail| [&[letter], tail].concat().into()))
        .collect()
}
