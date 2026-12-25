use bytes::Bytes;
use crustacean_client::{
    overlay::{Boundary, Lookup, Overlay, Reach},
    write::Write,
};
use crustacean_core::{
    atomic::AtomicOp,
    key::KeyRange,
    mutation::{Mutation, OffsetWidth, StampTemplate},
    protocol::{Direction, Row},
    store::Snapshot,
    version::{Version, Versionstamp},
};

const OPERATIONS: [AtomicOp; 6] = [
    AtomicOp::Add,
    AtomicOp::Xor,
    AtomicOp::AppendIfFits,
    AtomicOp::Min,
    AtomicOp::ByteMax,
    AtomicOp::CompareAndClear,
];

struct Random(u64);

impl Random {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }

    fn key(&mut self) -> Bytes {
        let len = self.below(4);
        (0..len).map(|_| self.below(4) as u8).collect()
    }

    fn range(&mut self) -> KeyRange {
        let (left, right) = (self.key(), self.key());
        KeyRange::new(left.clone().min(right.clone()), left.max(right)).unwrap()
    }

    fn write(&mut self) -> Write {
        match self.below(8) {
            0..2 => Write::Set {
                key: self.key(),
                value: self.key(),
            },
            2 => Write::Clear(self.key()),
            3 => Write::ClearRange(self.range()),
            _ => Write::Atomic {
                op: OPERATIONS[self.below(OPERATIONS.len() as u64) as usize],
                key: self.key(),
                operand: self.key(),
            },
        }
    }

    fn snapshot(&mut self) -> Snapshot {
        (0..self.below(40)).fold(Snapshot::default(), |snapshot, _| {
            snapshot.insert(self.key(), self.key())
        })
    }
}

fn rows(snapshot: &Snapshot) -> Vec<(Bytes, Bytes)> {
    snapshot
        .iter()
        .map(|entry| (entry.key.clone(), entry.value.clone()))
        .collect()
}

fn merged(
    overlay: &Overlay,
    window: &KeyRange,
    base: &Snapshot,
    direction: Direction,
) -> Vec<(Bytes, Bytes)> {
    let base: Vec<_> = direction.over(base.within(window)).map(Row::from).collect();
    overlay
        .merge(window, base, direction)
        .map(|row| (row.key, row.value))
        .collect()
}

fn reversed<T>(items: Vec<T>) -> Vec<T> {
    items.into_iter().rev().collect()
}

fn dependencies(overlay: &Overlay, window: &KeyRange, direction: Direction) -> Vec<KeyRange> {
    overlay.database_dependencies(window, direction).collect()
}

fn contains(ranges: &[KeyRange], key: &Bytes) -> bool {
    ranges
        .iter()
        .any(|range| range.begin() <= key && key < range.end())
}

const STAMP: Versionstamp = Versionstamp {
    version: Version(77),
    batch: 3,
};

fn apply(overlay: Overlay, write: &Write) -> Overlay {
    overlay.write(write, Version(0)).unwrap()
}

fn mutation(write: &Write) -> Mutation {
    match write.clone() {
        Write::Set { key, value } => Mutation::Set { key, value },
        Write::Clear(key) => Mutation::ClearRange(KeyRange::single(key)),
        Write::ClearRange(range) => Mutation::ClearRange(range),
        Write::Atomic { op, key, operand } => Mutation::Atomic { op, key, operand },
        Write::StampedKey { key, value } => Mutation::Set {
            key: key.fill(STAMP),
            value,
        },
        Write::StampedValue { key, value } => Mutation::Set {
            key,
            value: value.fill(STAMP),
        },
    }
}

#[test]
fn merged_reads_and_commits_equal_applying_the_writes_in_order() {
    let mut random = Random(0xdead_beef);
    (0..3_000).for_each(|_| {
        let base = random.snapshot();
        let writes: Vec<_> = (0..random.below(12)).map(|_| random.write()).collect();
        let overlay = writes.iter().fold(Overlay::default(), apply);
        let expected = writes.iter().fold(base.clone(), |snapshot, write| {
            mutation(write).apply(snapshot)
        });
        let committed = overlay
            .operations()
            .iter()
            .fold(base.clone(), |snapshot, operation| {
                operation.finalize(STAMP).apply(snapshot)
            });
        assert_eq!(rows(&committed), rows(&expected));
        let window = random.range();
        assert_eq!(
            merged(&overlay, &window, &base, Direction::Forward),
            rows(&expected.range(&window))
        );
        assert_eq!(
            merged(&overlay, &window, &base, Direction::Reverse),
            reversed(rows(&expected.range(&window)))
        );
        let key = random.key();
        assert_eq!(
            overlay.resolve(&key, base.get(&key)).as_ref(),
            expected.get(&key)
        );
    });
}

#[test]
fn repeated_atomic_writes_to_one_key_collapse() {
    let write = Write::Atomic {
        op: AtomicOp::Add,
        key: Bytes::from("n"),
        operand: Bytes::from_static(&[1, 0, 0, 0]),
    };
    let overlay = (0..1_000).fold(Overlay::default(), |overlay, _| apply(overlay, &write));
    let operations = overlay.operations();
    assert_eq!(operations.len(), 1);
    let counted = operations[0].finalize(STAMP).apply(Snapshot::default());
    assert_eq!(
        counted.get(b"n"),
        Some(&Bytes::copy_from_slice(&1_000u32.to_le_bytes()))
    );
}

#[test]
fn stamped_writes_commit_with_later_writes_on_top() {
    let template = Bytes::from([[0; 10].as_slice(), &0i32.to_le_bytes()].concat());
    let stamped = Write::StampedValue {
        key: Bytes::from("s"),
        value: StampTemplate::parse(&template, OffsetWidth::FourBytes).unwrap(),
    };
    let append = Write::Atomic {
        op: AtomicOp::AppendIfFits,
        key: Bytes::from("s"),
        operand: Bytes::from("!"),
    };
    let overlay = [stamped, append].iter().fold(Overlay::default(), apply);
    assert_eq!(overlay.lookup(b"s"), Lookup::Unreadable);
    let committed = overlay
        .operations()
        .iter()
        .fold(Snapshot::default(), |snapshot, operation| {
            operation.finalize(STAMP).apply(snapshot)
        });
    let expected = Bytes::from([STAMP.to_bytes().as_slice(), b"!"].concat());
    assert_eq!(committed.get(b"s"), Some(&expected));
}

#[test]
fn reads_depend_on_the_database_only_where_reported() {
    let mut random = Random(0x1234_5678);
    (0..3_000).for_each(|_| {
        let overlay = (0..random.below(12)).fold(Overlay::default(), |overlay, _| {
            apply(overlay, &random.write())
        });
        let window = random.range();
        let found = dependencies(&overlay, &window, Direction::Forward);
        assert_eq!(
            dependencies(&overlay, &window, Direction::Reverse),
            reversed(found.clone())
        );
        let (left, right) = (random.snapshot(), random.snapshot());
        let agreeing = found.iter().fold(right, |snapshot, range| {
            left.clone()
                .range(range)
                .iter()
                .fold(snapshot.without(range), |snapshot, entry| {
                    snapshot.insert(entry.key.clone(), entry.value.clone())
                })
        });
        assert_eq!(
            merged(&overlay, &window, &left, Direction::Forward),
            merged(&overlay, &window, &agreeing, Direction::Forward)
        );
        let key = random.key();
        let single = KeyRange::single(key.clone());
        let single = dependencies(&overlay, &single, Direction::Forward);
        assert_eq!(
            contains(&single, &key),
            overlay.lookup(&key) == Lookup::NeedsDatabase
        );
    });
}

fn stamped_value(key: &str) -> Write {
    Write::StampedValue {
        key: Bytes::copy_from_slice(key.as_bytes()),
        value: StampTemplate::parse(&Bytes::from_static(&[0; 14]), OffsetWidth::FourBytes).unwrap(),
    }
}

#[test]
fn only_a_clear_makes_an_unreadable_key_readable() {
    let key = Bytes::from("m");
    let set = Write::Set {
        key: key.clone(),
        value: Bytes::from("v"),
    };
    let obscured = apply(Overlay::default(), &stamped_value("m"));
    assert_eq!(
        apply(obscured.clone(), &set).lookup(&key),
        Lookup::Unreadable
    );
    let cleared = apply(obscured, &Write::Clear(key.clone()));
    assert_eq!(cleared.lookup(&key), Lookup::Known(None));
    assert_eq!(
        apply(cleared, &set).lookup(&key),
        Lookup::Known(Some(Bytes::from("v")))
    );
}

#[test]
fn scans_reach_up_to_the_nearest_unreadable_key() {
    let range = |begin, end| KeyRange::new(Bytes::from(begin), Bytes::from(end)).unwrap();
    let overlay = [stamped_value("d"), stamped_value("m")]
        .iter()
        .fold(Overlay::default(), apply);
    let window = range("a", "z");
    let blocked = |range| Reach {
        range,
        boundary: Boundary::Unreadable,
    };
    assert_eq!(
        overlay.reach(&window, Direction::Forward),
        blocked(range("a", "d"))
    );
    assert_eq!(
        overlay.reach(&window, Direction::Reverse),
        blocked(range("m\0", "z"))
    );
    assert_eq!(
        overlay.reach(&range("e", "m"), Direction::Forward),
        Reach {
            range: range("e", "m"),
            boundary: Boundary::Open
        }
    );
}
