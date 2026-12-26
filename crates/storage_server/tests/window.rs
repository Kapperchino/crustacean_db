use std::{cell::Cell, collections::BTreeMap, ops::ControlFlow};

use bytes::Bytes;
use crustacean_core::{
    atomic::{AtomicOp, VALUE_SIZE_LIMIT},
    key::{KeyRange, successor},
    mutation::Mutation,
    version::Version,
};
use crustacean_runtime::fault::Fault;
use crustacean_storage::table::{Change as Write, Extent, Limits, Order, Row as StoredRow, Table};
use crustacean_storage_server::{
    foresight::{Backing, ClearPolicy, Effect, Foresight, Glimpse, Wishes},
    history::{Entry, History, Release, Shape},
    journal::{Journal, Page, Retired, Written},
    scan::{Allowance, Query, Run, Scan, Stored},
    window::{Placement, Reach, Recent, Sighting, Trace, Window},
};

const SHARD_END: Bytes = Bytes::from_static(b"z");

thread_local! {
    static DICE: Cell<u64> = const { Cell::new(1) };
}

fn roll() -> u32 {
    DICE.with(|dice| {
        let mut state = dice.get();
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        dice.set(state);
        (state >> 16) as u32
    })
}

fn below(bound: u32) -> u32 {
    roll() % bound
}

fn seeded(seeds: std::ops::Range<u64>, check: impl Fn()) {
    seeds.for_each(|seed| {
        DICE.with(|dice| dice.set(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1));
        check();
    });
}

fn key() -> Bytes {
    let prefix = ["", "a", "ab", "abc/"][below(4) as usize];
    format!("{prefix}{:02}", below(40)).into()
}

fn value() -> Bytes {
    vec![b'v'; [below(3), below(60)][below(2) as usize] as usize].into()
}

fn range() -> KeyRange {
    let (first, second) = (key(), key());
    let end = successor(first.as_ref().max(second.as_ref()));
    KeyRange::new(first.min(second), end).expect("ordered")
}

fn entries(window: &Window) -> Vec<Entry<Recent>> {
    std::iter::successors(window.first_from(b""), |entry| {
        window.first_after(entry.key())
    })
    .collect()
}

fn assert_consistent(window: &Window, durable: Version) {
    let entries = entries(window);
    entries
        .iter()
        .for_each(|entry| assert!(entry.value().inserted > durable));
    entries.windows(2).for_each(|pair| {
        let (next, cleared) = (pair[1].key(), pair[0].value().cleared_to());
        assert!(cleared.is_none_or(|end| end <= next));
        assert!(cleared != Some(next) || pair[1].value().cleared_to().is_none());
        assert_eq!(
            window.last_before(next).as_ref().map(Entry::key),
            Some(pair[0].key())
        );
    });
    let shape = window.shape().expect("the tree is ordered");
    assert_eq!(shape.entries, entries.len());
    assert!(shape.height <= shape.entries);
}

fn mutation() -> Mutation {
    match below(8) {
        0 => Mutation::ClearRange(range()),
        1 => Mutation::ClearRange(KeyRange::new(key(), SHARD_END).expect("ordered")),
        2 => Mutation::Atomic {
            op: AtomicOp::Add,
            key: key(),
            operand: vec![1; below(9) as usize].into(),
        },
        3 => Mutation::Atomic {
            op: AtomicOp::AppendIfFits,
            key: key(),
            operand: value(),
        },
        4 => Mutation::Atomic {
            op: AtomicOp::CompareAndClear,
            key: key(),
            operand: value(),
        },
        _ => Mutation::Set {
            key: key(),
            value: value(),
        },
    }
}

fn settle(rows: &mut Rows, mutation: &Mutation) {
    match mutation {
        Mutation::Set { key, value } => {
            rows.insert(key.clone(), value.clone());
        }
        Mutation::ClearRange(range) => rows.retain(|key, _| !range.contains(key)),
        Mutation::Atomic { op, key, operand } => {
            match op.apply(rows.get(key), operand, VALUE_SIZE_LIMIT) {
                Some(value) => {
                    rows.insert(key.clone(), value);
                }
                None => {
                    rows.remove(key);
                }
            }
        }
    }
}

struct Seen(StoredRow);

impl Stored for Seen {
    fn key(&self) -> &[u8] {
        &self.0.key
    }

    fn value(&self) -> &[u8] {
        &self.0.value
    }
}

type Rows = BTreeMap<Bytes, Bytes>;

fn to_write(written: &Written) -> Write {
    match written {
        Written::Set { key, value } => Write::Set {
            key: key.clone(),
            value: value.clone(),
        },
        Written::Clear(range) => Write::Clear(range.clone()),
    }
}

struct Server {
    window: Window,
    stored: Table,
    journal: Journal,
    history: BTreeMap<Version, Rows>,
    stored_at: Version,
    durable: Version,
}

impl Server {
    fn new() -> Self {
        Self {
            window: Window::new(roll),
            stored: Table::default(),
            journal: Journal::default(),
            history: BTreeMap::from([(Version(0), Rows::new())]),
            stored_at: Version(0),
            durable: Version(0),
        }
    }

    fn latest(&self) -> Version {
        self.window.latest_version()
    }

    fn write(&mut self) {
        let version = Version(self.latest().0 + 1 + i64::from(below(3)));
        let mutations: Vec<_> = (0..below(6)).map(|_| mutation()).collect();
        let foresight = self.foresee(&mutations);
        let mut rows = self.history[&self.latest()].clone();
        self.window.advance(version);
        assert_eq!(self.journal.open(version), Page::Fresh);
        mutations.into_iter().for_each(|mutation| {
            settle(&mut rows, &mutation);
            let effect = foresight
                .effect(mutation, &self.window, &SHARD_END)
                .expect("every mutation was foreseen");
            self.apply(version, effect);
        });
        assert_eq!(self.journal.open(version), Page::Continued);
        self.history.insert(version, rows);
    }

    fn foresee(&self, mutations: &[Mutation]) -> Foresight {
        let policy = [ClearPolicy::Exact, ClearPolicy::Widening][below(2) as usize];
        let mut wishes = Wishes::new(policy, VALUE_SIZE_LIMIT);
        mutations
            .iter()
            .for_each(|mutation| wishes.expect(mutation));
        let mut foresight = wishes.settle();
        let next_keys: Vec<_> = foresight
            .ends()
            .iter()
            .map(|end| {
                let next = self.stored.starting_at(end).next();
                next.map_or(Bytes::from_static(b"\xff\xff"), |row| row.key.clone())
            })
            .collect();
        let values: Vec<_> = foresight
            .glimpses()
            .iter()
            .map(|Glimpse { key, prefix }| {
                let value = self.stored.get(key)?;
                Some(value.slice(..value.len().min(*prefix)))
            })
            .collect();
        next_keys
            .into_iter()
            .for_each(|key| foresight.learn_next_key(key));
        values
            .into_iter()
            .for_each(|value| foresight.learn_value(value));
        foresight
    }

    fn apply(&mut self, version: Version, effect: Effect) {
        match effect {
            Effect::Nothing => {}
            Effect::Set { key, value } => {
                let written = self.journal.set(version, &key, &value);
                assert_eq!(written, &Written::Set { key, value });
                written.apply(&mut self.window);
            }
            Effect::Clear { widened, .. } => {
                let written = self.journal.clear(version, widened.begin(), widened.end());
                assert_eq!(written, &Written::Clear(widened));
                written.apply(&mut self.window);
            }
        }
    }

    fn persist(&mut self) {
        let oldest = self.window.oldest_version();
        let span = (self.latest().0 - oldest.0) as u32;
        let target = Version(oldest.0 + i64::from(below(span + 1)));
        std::iter::successors(self.journal.next_version(self.stored_at), |version| {
            self.journal.next_version(*version)
        })
        .take_while(|version| *version <= target)
        .flat_map(|version| self.journal.written(version))
        .for_each(|written| self.stored.apply(&to_write(written)));
        self.stored_at = target;
        let mut discarded = self.window.forget_before(target);
        while discarded.release(3) == Release::Partial {}
        if below(2) == 0 {
            self.window.advance(Version(self.latest().0 + 1));
            let rows = self
                .history
                .values()
                .next_back()
                .cloned()
                .unwrap_or_default();
            self.history.insert(self.latest(), rows);
            self.retire(target);
        }
    }

    fn retire(&mut self, target: Version) {
        while let Some(version) = self
            .journal
            .first_version()
            .filter(|version| *version <= target)
        {
            let payload = self.journal.written(version).iter().map(Written::payload);
            let expected = Retired {
                writes: payload.len(),
                payload: payload.sum(),
            };
            assert_eq!(self.journal.retire_first(&mut self.window), expected);
        }
        self.durable = target;
        assert_consistent(&self.window, target);
    }

    fn some_version(&self) -> Version {
        let oldest = self.window.oldest_version();
        Version(oldest.0 + i64::from(below((self.latest().0 - oldest.0 + 1) as u32)))
    }

    fn rows_at(&self, version: Version) -> &Rows {
        self.history
            .range(..=version)
            .next_back()
            .map(|(_, rows)| rows)
            .expect("the first version is known")
    }

    fn check_lookups(&self) {
        let version = self.some_version();
        let rows = self.rows_at(version);
        (0..40).for_each(|_| {
            let key = key();
            let found = match self.window.find(version, &key) {
                Sighting::Value(value) => Some(value),
                Sighting::Cleared => None,
                Sighting::Unseen => self.stored.get(&key).cloned(),
            };
            assert_eq!(found.as_ref(), rows.get(&key));
        });
    }

    fn check_scan(&self) {
        let version = self.some_version();
        let range = range();
        let order = [Order::Ascending, Order::Descending][below(2) as usize];
        let allowance = Allowance {
            rows: 1 + below(12) as usize,
            bytes: i64::from(below(900)),
        };
        let mut expected: Vec<StoredRow> = self
            .rows_at(version)
            .iter()
            .filter(|(key, _)| range.contains(key))
            .map(|(key, value)| StoredRow {
                key: key.clone(),
                value: value.clone(),
            })
            .collect();
        if order == Order::Descending {
            expected.reverse();
        }
        let mut scan = Scan::new(
            self.window.at(version),
            Query {
                range,
                order,
                allowance,
                hidden_prefix: 0,
            },
        );
        let rows = self.finish(&mut scan, order);
        assert_eq!(rows[..], expected[..rows.len()]);
        let spent: i64 = rows
            .iter()
            .map(|row| 24 + (row.key.len() + row.value.len()) as i64)
            .sum();
        assert_eq!(scan.allowance().bytes, allowance.bytes - spent);
        assert_eq!(scan.allowance().rows, allowance.rows - rows.len());
        match scan.allowance().extent() {
            Extent::Exhausted => assert_eq!(rows.len(), expected.len()),
            Extent::Limited => assert!(rows.len() == allowance.rows || spent >= allowance.bytes),
        }
    }

    fn finish(&self, scan: &mut Scan, order: Order) -> Vec<StoredRow> {
        let mut rows = Vec::new();
        while let Some(gap) = scan.wanted() {
            let range = KeyRange::new(gap.begin.clone(), gap.end.clone()).expect("ordered");
            let Allowance { rows: most, bytes } = scan.allowance();
            let limits = Limits {
                rows: most,
                bytes: bytes.min(1 + i64::from(below(400))),
            };
            let read = self.stored.scan(&range, limits, order);
            let stored: Vec<Seen> = read.rows.into_iter().map(Seen).collect();
            scan.absorb(&stored, read.extent, |run| match run {
                Run::Stored(run) => rows.extend(stored[run].iter().map(|row| row.0.clone())),
                Run::Recent(row) => rows.push(StoredRow {
                    key: row.key,
                    value: row.value,
                }),
            });
        }
        rows
    }
}

#[test]
fn storage_and_recent_changes_together_match_every_retained_version() {
    seeded(0..60, || {
        let mut server = Server::new();
        (0..200).for_each(|_| {
            server.write();
            if below(4) == 0 {
                server.persist();
            }
            assert_consistent(&server.window, server.durable);
            server.check_lookups();
            (0..8).for_each(|_| server.check_scan());
        });
    });
}

#[test]
fn an_excluded_range_leaves_no_trace_and_nothing_else_changes() {
    seeded(0..200, || {
        let mut window = Window::new(roll);
        window.advance(Version(1));
        (0..below(30)).for_each(|_| match below(3) {
            0 => {
                let range = range();
                let widened = window.widen(range.begin(), range.end());
                let end = match widened.reach {
                    Reach::Engulfing(end) => end,
                    Reach::Unlimited | Reach::Until { .. } => range.end().clone(),
                };
                let begin = widened.begin.unwrap_or_else(|| range.begin().clone());
                window.clear(&KeyRange::new(begin, end).expect("ordered"));
            }
            _ => {
                window.set(key(), value());
            }
        });
        window.advance(Version(2));
        let before = window.at(Version(1));
        let excluded = range();
        window.exclude(&excluded);
        let next = window.first_from(excluded.begin());
        assert!(next.is_none_or(|entry| entry.key() >= excluded.end()));
        (0..100).map(|_| key()).for_each(|key| {
            let expected = match excluded.contains(&key) {
                true => Sighting::Unseen,
                false => window.find(Version(1), &key),
            };
            assert_eq!(window.find_latest(&key), expected);
        });
        assert!(before.ceiling(b"").is_some() || window.at(Version(2)).ceiling(b"").is_none());
    });
}

#[test]
fn setting_a_cleared_key_splits_the_clear() {
    let mut window = Window::new(roll);
    window.advance(Version(1));
    window.clear(&KeyRange::new("b".into(), "f".into()).expect("ordered"));
    window.advance(Version(2));
    assert_eq!(window.set("d".into(), "1".into()), Placement::Splitting);
    assert_eq!(window.set("h".into(), "2".into()), Placement::Beside);
    assert_eq!(window.find_latest(b"c"), Sighting::Cleared);
    assert_eq!(window.find_latest(b"d"), Sighting::Value("1".into()));
    assert_eq!(window.find_latest(b"e"), Sighting::Cleared);
    assert_eq!(window.find_latest(b"f"), Sighting::Unseen);
    assert_eq!(window.find(Version(1), b"d"), Sighting::Cleared);
    window.retire(b"b", Trace::Clear, Version(1));
    assert_eq!(window.find_latest(b"c"), Sighting::Unseen);
    assert_eq!(window.find_latest(b"e"), Sighting::Cleared);
    window.retire(b"d", Trace::Set, Version(2));
    assert_eq!(window.find_latest(b"e"), Sighting::Unseen);
    assert_eq!(window.find_latest(b"h"), Sighting::Value("2".into()));
}

#[test]
fn every_snapshot_keeps_its_contents_with_a_bounded_number_of_nodes() {
    seeded(0..20, || {
        let mut history = History::<u32>::new(roll);
        let mut models = vec![BTreeMap::<Bytes, u32>::new()];
        let mut changes = 0;
        (1..=300).for_each(|version| {
            history.advance(Version(version));
            let mut model = models.last().cloned().unwrap_or_default();
            (0..below(5)).for_each(|_| {
                changes += 1;
                match below(5) {
                    0 => {
                        let range = range();
                        history.remove_range(range.begin(), range.end());
                        model.retain(|key, _| key < range.begin() || key >= range.end());
                    }
                    1 => {
                        let key = key();
                        history.remove(&key);
                        model.remove(&key);
                    }
                    _ => {
                        let (key, value) = (key(), roll());
                        history.insert(key.clone(), value);
                        model.insert(key, value);
                    }
                }
            });
            models.push(model);
        });
        models.iter().enumerate().for_each(|(version, model)| {
            let snapshot = history.at(Version(version as i64));
            let mut contents = BTreeMap::new();
            let walked = snapshot.walk(
                Order::Ascending,
                |_| true,
                |key, value| {
                    contents.insert(key.clone(), *value);
                    ControlFlow::<()>::Continue(())
                },
            );
            assert!(walked.is_continue());
            assert_eq!(&contents, model);
        });
        let mut discarded = history.forget_before(Version(300));
        let mut released = 0;
        while discarded.release(1) == Release::Partial {
            released += 1;
        }
        assert!(
            released <= 8 * changes,
            "{released} nodes for {changes} changes"
        );
    });
}

#[test]
fn values_up_to_the_configured_limit_are_read_and_kept_whole() {
    let limit = 2 * VALUE_SIZE_LIMIT;
    let stored = Bytes::from(vec![b'z'; VALUE_SIZE_LIMIT + 1]);
    let window = Window::new(roll);
    let effect = |op, operand: &'static [u8]| {
        let mutation = Mutation::Atomic {
            op,
            key: "k".into(),
            operand: operand.into(),
        };
        let mut wishes = Wishes::new(ClearPolicy::Exact, limit);
        wishes.expect(&mutation);
        let mut foresight = wishes.settle();
        let prefix = foresight.glimpses()[0].prefix.min(stored.len());
        foresight.learn_value(Some(stored.slice(..prefix)));
        foresight.effect(mutation, &window, &SHARD_END)
    };
    let kept = |value: Bytes| {
        Ok(Effect::Set {
            key: "k".into(),
            value,
        })
    };
    assert_eq!(effect(AtomicOp::ByteMax, b"a"), kept(stored.clone()));
    assert_eq!(
        effect(AtomicOp::ByteMin, b"zz"),
        kept(Bytes::from_static(b"zz"))
    );
    let longer = [stored.as_ref(), b"+"].concat();
    assert_eq!(effect(AtomicOp::AppendIfFits, b"+"), kept(longer.into()));
}

#[test]
fn unknown_and_unforeseen_mutations_never_panic() {
    let mut window = Window::new(roll);
    window.advance(Version(1));
    window.set("recent".into(), "1".into());
    let mut wishes = Wishes::new(ClearPolicy::Widening, VALUE_SIZE_LIMIT);
    wishes.wish_for_value("read".into(), 3);
    let mut foresight = wishes.settle();
    foresight.learn_value(None);
    let unknown =
        |key: &'static str| foresight.unknown_effect(key.into(), "operand".into(), &window);
    let replaced = |key: &'static str| {
        Ok(Effect::Set {
            key: key.into(),
            value: "operand".into(),
        })
    };
    assert_eq!(unknown("read"), replaced("read"));
    assert_eq!(unknown("recent"), replaced("recent"));
    assert_eq!(unknown("missed"), Err(Fault::INTERNAL));
    let missed = [
        Mutation::Atomic {
            op: AtomicOp::Add,
            key: "missed".into(),
            operand: "1".into(),
        },
        Mutation::ClearRange(KeyRange::single("missed".into())),
    ];
    missed.into_iter().for_each(|mutation| {
        assert_eq!(
            foresight.effect(mutation, &window, &SHARD_END),
            Err(Fault::INTERNAL)
        );
    });
}

#[test]
fn equal_priorities_build_a_tree_as_high_as_it_is_large() {
    let mut window = Window::new(|| 7);
    window.advance(Version(1));
    (0..150).for_each(|index| {
        window.set(format!("k{index:03}").into(), Bytes::new());
    });
    let expected = Shape {
        entries: 150,
        height: 150,
    };
    assert_eq!(window.shape(), Some(expected));
}
