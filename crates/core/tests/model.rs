use std::{collections::BTreeMap, ops::Range};

use bytes::Bytes;
use crustacean_core::{
    atomic::{AtomicOp, VALUE_SIZE_LIMIT},
    conflict::{Claims, ConflictHistory, Verdict, Window},
    error::ErrorCode,
    interval::Interval,
    key::{KeyRange, successor},
    mutation::{Mutation, OffsetWidth, StampTemplate},
    range_map::RangeMap,
    selector::{Anchor, KeySelector, Position},
    store::{Snapshot, VersionedStore},
    version::{Version, Versionstamp},
};

struct Attempt {
    read_version: Version,
    reads: Vec<KeyRange>,
    writes: Vec<KeyRange>,
}

impl Attempt {
    fn claims(&self) -> Claims<'_> {
        Claims {
            read_version: self.read_version,
            reads: self.reads.iter().map(Interval::from).collect(),
            writes: self.writes.iter().map(Interval::from).collect(),
        }
    }
}

type AtomicCase<'a> = (AtomicOp, Option<&'a [u8]>, &'a [u8], Option<&'a [u8]>);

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
        (0..len).map(|_| self.below(5) as u8).collect()
    }

    fn range(&mut self) -> KeyRange {
        let (left, right) = (self.key(), self.key());
        KeyRange::new(left.clone().min(right.clone()), left.max(right)).unwrap()
    }

    fn mutation(&mut self) -> Mutation {
        match self.below(10) {
            0..6 => Mutation::Set {
                key: self.key(),
                value: self.key(),
            },
            6..8 => Mutation::ClearRange(self.range()),
            _ => Mutation::Atomic {
                op: AtomicOp::Add,
                key: self.key(),
                operand: self.key(),
            },
        }
    }
}

type Model = BTreeMap<Bytes, Bytes>;

fn apply_to_model(mut model: Model, mutation: &Mutation) -> Model {
    match mutation {
        Mutation::Set { key, value } => {
            model.insert(key.clone(), value.clone());
        }
        Mutation::ClearRange(range) => {
            model.retain(|key, _| key < range.begin() || key >= range.end())
        }
        Mutation::Atomic { op, key, operand } => {
            let next = op.apply(model.get(key), operand, VALUE_SIZE_LIMIT);
            model.remove(key);
            model.extend(next.map(|value| (key.clone(), value)));
        }
    }
    model
}

fn contents(snapshot: &Snapshot) -> Model {
    snapshot
        .iter()
        .map(|entry| (entry.key.clone(), entry.value.clone()))
        .collect()
}

fn resolve_in_model(model: &Model, selector: &KeySelector) -> Position {
    let preceding = model
        .keys()
        .filter(|key| match selector.anchor {
            Anchor::BeforeKey => **key < selector.key,
            Anchor::AfterKey => **key <= selector.key,
        })
        .count() as i64;
    match preceding + i64::from(selector.offset) - 1 {
        ..0 => Position::BeforeFirst,
        index => model
            .keys()
            .nth(index as usize)
            .map_or(Position::AfterLast, |key| Position::At(key.clone())),
    }
}

#[test]
fn every_retained_version_matches_a_plain_map() {
    let mut random = Random(0x9e37_79b9_7f4a_7c15);
    let mut store = VersionedStore::new(Version(0), Snapshot::default());
    let mut history = vec![Model::new()];
    (1..=2_000).for_each(|version| {
        let mutations: Vec<_> = (0..random.below(4)).map(|_| random.mutation()).collect();
        history.push(
            mutations
                .iter()
                .fold(history[version - 1].clone(), apply_to_model),
        );
        store.commit(Version(version as i64), &mutations);
    });
    history.iter().enumerate().for_each(|(version, model)| {
        let snapshot = store.at(Version(version as i64)).ok().unwrap();
        assert_eq!(&contents(snapshot), model);
        let window = random.range();
        let inside: Vec<_> = model
            .range(window.begin().clone()..window.end().clone())
            .collect();
        assert!(
            snapshot
                .within(&window)
                .map(|entry| (entry.key, entry.value))
                .eq(inside.iter().copied())
        );
        assert!(
            snapshot
                .within(&window)
                .rev()
                .map(|entry| (entry.key, entry.value))
                .eq(inside.iter().rev().copied())
        );
        assert_eq!(
            snapshot.measure().0,
            model
                .iter()
                .map(|(key, value)| key.len() + value.len())
                .sum::<usize>()
        );
    });
    store.forget_before(Version(1_000));
    assert_eq!(
        store.at(Version(999)).err(),
        Some(ErrorCode::TRANSACTION_TOO_OLD)
    );
    assert_eq!(
        store.at(Version(2_001)).err(),
        Some(ErrorCode::FUTURE_VERSION)
    );
    assert_eq!(
        &contents(store.at(Version(1_000)).ok().unwrap()),
        &history[1_000]
    );
}

#[test]
fn selectors_match_a_linear_scan() {
    let mut random = Random(42);
    let (mut snapshot, mut model) = (Snapshot::default(), Model::new());
    (0..5_000).for_each(|_| {
        let mutation = random.mutation();
        snapshot = mutation.apply(std::mem::take(&mut snapshot));
        model = apply_to_model(std::mem::take(&mut model), &mutation);
        let selector = KeySelector {
            key: random.key(),
            anchor: [Anchor::BeforeKey, Anchor::AfterKey][random.below(2) as usize],
            offset: random.below(21) as i32 - 10,
        };
        assert_eq!(
            selector.resolve(&snapshot),
            resolve_in_model(&model, &selector)
        );
    });
}

fn overlap(left: &KeyRange, right: &KeyRange) -> bool {
    !left.is_empty()
        && !right.is_empty()
        && left.begin() < right.end()
        && right.begin() < left.end()
}

fn follows(read: &KeyRange, write: &KeyRange) -> bool {
    read.is_empty() && write.begin() < read.begin() && read.begin() <= write.end()
}

#[test]
fn an_empty_read_conflicts_with_the_segment_before_it() {
    let key = |byte: u8| Bytes::copy_from_slice(&[byte]);
    let range = |begin: u8, end: u8| KeyRange::new(key(begin), key(end)).unwrap();
    let attempt = |read_version: i64, read: Option<u8>, writes: Vec<KeyRange>| Attempt {
        read_version: Version(read_version),
        reads: read.map(|at| range(at, at)).into_iter().collect(),
        writes,
    };
    let mut history = ConflictHistory::starting_at(Version(0));
    let mut resolve = |version: i64, horizon: i64, batch: &[Attempt]| {
        let window = Window {
            horizon: Version(horizon),
            version: Version(version),
        };
        let claims: Vec<_> = batch.iter().map(Attempt::claims).collect();
        history.resolve(window, &claims)
    };
    let written = [
        attempt(0, None, vec![range(3, 6), range(8, 8)]),
        attempt(0, Some(4), Vec::new()),
    ];
    assert_eq!(resolve(1, 0, &written), [Verdict::Commit, Verdict::Commit]);
    let probes = [2, 3, 4, 6, 7, 8, 9].map(|at| attempt(0, Some(at), Vec::new()));
    let conflict = || Verdict::Conflict(vec![0]);
    assert_eq!(
        resolve(2, 0, &probes),
        [
            Verdict::Commit,
            Verdict::Commit,
            conflict(),
            conflict(),
            Verdict::Commit,
            Verdict::Commit,
            Verdict::Commit,
        ]
    );
    let late = [
        attempt(1, Some(4), Vec::new()),
        attempt(1, None, Vec::new()),
    ];
    assert_eq!(resolve(3, 2, &late), [Verdict::TooOld, Verdict::Commit]);
}

#[test]
fn conflicts_match_a_scan_of_every_past_write() {
    let mut random = Random(7);
    let mut history = ConflictHistory::starting_at(Version(0));
    let mut writes: Vec<(Version, KeyRange)> = Vec::new();
    (1..=3_000i64).for_each(|version| {
        let window = Window {
            horizon: Version(version - 20),
            version: Version(version),
        };
        let batch: Vec<Attempt> = (0..random.below(6))
            .map(|_| Attempt {
                read_version: Version((version - 1 - random.below(25) as i64).max(0)),
                reads: (0..random.below(4)).map(|_| random.range()).collect(),
                writes: (0..random.below(3)).map(|_| random.range()).collect(),
            })
            .collect();
        let past = writes.clone();
        let expected: Vec<Verdict> = batch
            .iter()
            .map(|claims| {
                let touching = |known: &[(Version, KeyRange)],
                                meets: &dyn Fn(&KeyRange, &KeyRange) -> bool|
                 -> Vec<usize> {
                    (0..claims.reads.len())
                        .filter(|index| {
                            known.iter().any(|(written, range)| {
                                *written > claims.read_version
                                    && meets(&claims.reads[*index], range)
                            })
                        })
                        .collect()
                };
                let depends = !claims.reads.is_empty();
                let before = touching(&past, &|read, write| {
                    overlap(read, write) || follows(read, write)
                });
                let within = touching(&writes[past.len()..], &overlap);
                let verdict = match (
                    depends && claims.read_version < window.horizon,
                    before.is_empty(),
                    within.first(),
                ) {
                    (true, _, _) => Verdict::TooOld,
                    (_, false, _) => Verdict::Conflict(before),
                    (_, true, Some(first)) => Verdict::Conflict(vec![*first]),
                    (_, true, None) => Verdict::Commit,
                };
                writes.extend(
                    claims
                        .writes
                        .iter()
                        .filter(|range| verdict == Verdict::Commit && !range.is_empty())
                        .map(|range| (window.version, range.clone())),
                );
                verdict
            })
            .collect();
        let claims: Vec<_> = batch.iter().map(Attempt::claims).collect();
        assert_eq!(history.resolve(window, &claims), expected);
    });
}

#[test]
fn a_deep_history_matches_a_version_per_key() {
    const KEYS: u64 = 200_000;
    let mut random = Random(11);
    let mut history = ConflictHistory::starting_at(Version(0));
    let mut newest = vec![Version(0); KEYS as usize];
    let key = |index: u64| Bytes::copy_from_slice(&(index as u32).to_be_bytes());
    let bounds = |range: &KeyRange| {
        let index = |key: &Bytes| u32::from_be_bytes(key[..].try_into().unwrap()) as usize;
        index(range.begin())..index(range.end())
    };
    let deepest = (1..=400i64)
        .map(|version| {
            let window = Window {
                horizon: Version(version - 60),
                version: Version(version),
            };
            let mut range = |widest: u64| {
                let width =
                    [1, 1 + random.below(8), random.below(widest)][random.below(3) as usize];
                let begin = random.below(KEYS - width);
                KeyRange::new(key(begin), key(begin + width)).unwrap()
            };
            let widest = [40, 20_000][usize::from(version % 40 == 0)];
            let attempts: Vec<_> = (0..600)
                .map(|index| Attempt {
                    read_version: Version((version - 1 - index % 70).max(0)),
                    reads: (0..index % 3).map(|_| range(400)).collect(),
                    writes: (0..1 + index % 2).map(|_| range(widest)).collect(),
                })
                .collect();
            let past = newest.clone();
            let expected: Vec<_> = attempts
                .iter()
                .map(|attempt| {
                    let changed = |known: &[Version],
                                   touched: &dyn Fn(Range<usize>) -> Range<usize>|
                     -> Vec<usize> {
                        (0..attempt.reads.len())
                            .filter(|read| {
                                known[touched(bounds(&attempt.reads[*read]))]
                                    .iter()
                                    .any(|written| *written > attempt.read_version)
                            })
                            .collect()
                    };
                    let depends = !attempt.reads.is_empty();
                    let before = changed(&past, &|read| match read.is_empty() {
                        true => read.start.saturating_sub(1)..read.end,
                        false => read,
                    });
                    let within = changed(&newest, &|read| read);
                    let verdict = match (
                        depends && attempt.read_version < window.horizon,
                        before.is_empty(),
                        within.first(),
                    ) {
                        (true, _, _) => Verdict::TooOld,
                        (_, false, _) => Verdict::Conflict(before),
                        (_, true, Some(first)) => Verdict::Conflict(vec![*first]),
                        (_, true, None) => Verdict::Commit,
                    };
                    attempt
                        .writes
                        .iter()
                        .filter(|_| verdict == Verdict::Commit)
                        .for_each(|range| newest[bounds(range)].fill(window.version));
                    verdict
                })
                .collect();
            let claims: Vec<_> = attempts.iter().map(Attempt::claims).collect();
            assert_eq!(history.resolve(window, &claims), expected);
            history.boundaries()
        })
        .max();
    assert!(deepest > Some(20_000), "{deepest:?}");
}

#[test]
fn expired_writes_are_forgotten() {
    let single = |index: i64| KeyRange::single(Bytes::copy_from_slice(&index.to_be_bytes()));
    let mut history = ConflictHistory::starting_at(Version(0));
    (1..=20_000i64).for_each(|version| {
        let window = Window {
            horizon: Version(version - 100),
            version: Version(version),
        };
        let attempt = Attempt {
            read_version: Version(version - 1),
            reads: Vec::new(),
            writes: vec![single(version)],
        };
        assert_eq!(
            history.resolve(window, &[attempt.claims()]),
            [Verdict::Commit]
        );
    });
    assert!(history.boundaries() < 2_000);
}

#[test]
fn range_map_segments_tile_the_range_with_the_latest_assignment() {
    let mut random = Random(99);
    let mut map: RangeMap<u64, ()> = RangeMap::default();
    let mut assignments: Vec<(KeyRange, u64)> = Vec::new();
    (0..3_000).for_each(|_| {
        let (range, value) = (random.range(), random.below(4));
        map = map.assign(&range, value);
        assignments.push((range, value));
        let window = random.range();
        let segments: Vec<_> = map.segments(&window).collect();
        let backwards: Vec<_> = map.segments(&window).rev().collect();
        assert!(backwards.iter().rev().eq(&segments));
        let latest = |key: &Bytes| {
            assignments
                .iter()
                .rev()
                .find(|(range, _)| range.begin() <= key && key < range.end())
                .map_or(0, |(_, value)| *value)
        };
        let probe = random.key();
        assert_eq!(map.at(&probe), latest(&probe));
        assert_eq!(segments.is_empty(), window.is_empty());
        assert!(
            segments
                .iter()
                .all(|segment| segment.value == latest(segment.range.begin()))
        );
        assert!(segments.windows(2).all(|pair| {
            pair[0].range.end() == pair[1].range.begin() && pair[0].value != pair[1].value
        }));
        assert!(
            segments
                .first()
                .is_none_or(|first| first.range.begin() == window.begin())
        );
        assert!(
            segments
                .last()
                .is_none_or(|last| last.range.end() == window.end())
        );
    });
}

#[test]
fn atomic_operations_follow_the_documented_rules() {
    let bytes = |value: &[u8]| Bytes::copy_from_slice(value);
    let cases: [AtomicCase; 16] = [
        (
            AtomicOp::Add,
            Some(&[0xff, 0x00]),
            &[0x01, 0x00],
            Some(&[0x00, 0x01]),
        ),
        (AtomicOp::Add, Some(&[0xff, 0xff]), &[0x01], Some(&[0x00])),
        (AtomicOp::Add, None, &[0x05], Some(&[0x05])),
        (AtomicOp::And, None, &[0x0f], Some(&[0x0f])),
        (AtomicOp::LegacyAnd, None, &[0x0f], Some(&[0x00])),
        (
            AtomicOp::Or,
            Some(&[0x01]),
            &[0x02, 0x04],
            Some(&[0x03, 0x04]),
        ),
        (AtomicOp::Xor, Some(&[0xff]), &[0x0f], Some(&[0xf0])),
        (
            AtomicOp::Max,
            Some(&[0x00, 0x01]),
            &[0xff, 0x00],
            Some(&[0x00, 0x01]),
        ),
        (
            AtomicOp::Min,
            Some(&[0x00, 0x01]),
            &[0xff, 0x00],
            Some(&[0xff, 0x00]),
        ),
        (AtomicOp::Min, None, &[0x07], Some(&[0x07])),
        (AtomicOp::LegacyMin, None, &[0x07], Some(&[0x00])),
        (AtomicOp::ByteMin, None, b"b", Some(b"b")),
        (AtomicOp::ByteMin, Some(b"a"), b"b", Some(b"a")),
        (AtomicOp::ByteMax, Some(b"a"), b"b", Some(b"b")),
        (AtomicOp::CompareAndClear, Some(b"a"), b"a", None),
        (AtomicOp::CompareAndClear, Some(b"a"), b"b", Some(b"a")),
    ];
    cases.iter().for_each(|(op, existing, operand, expected)| {
        assert_eq!(
            op.apply(
                existing.map(bytes).as_ref(),
                &bytes(operand),
                VALUE_SIZE_LIMIT
            ),
            expected.map(bytes),
            "{op:?} {existing:?} {operand:?}"
        );
    });
}

#[test]
fn combined_operands_equal_applying_them_in_turn() {
    let mut random = Random(11);
    let operations = [
        AtomicOp::Add,
        AtomicOp::And,
        AtomicOp::LegacyAnd,
        AtomicOp::Or,
        AtomicOp::Xor,
        AtomicOp::Max,
        AtomicOp::Min,
        AtomicOp::LegacyMin,
        AtomicOp::ByteMin,
        AtomicOp::ByteMax,
    ];
    (0..20_000).for_each(|_| {
        let op = operations[random.below(operations.len() as u64) as usize];
        let existing = [None, Some(random.key())][random.below(2) as usize].clone();
        let (earlier, later) = (random.key(), random.key());
        let in_turn = op.apply(
            op.apply(existing.as_ref(), &earlier, VALUE_SIZE_LIMIT)
                .as_ref(),
            &later,
            VALUE_SIZE_LIMIT,
        );
        op.combine(&earlier, &later).iter().for_each(|combined| {
            assert_eq!(
                op.apply(existing.as_ref(), combined, VALUE_SIZE_LIMIT),
                in_turn,
                "{op:?} {existing:?} {earlier:?} {later:?}"
            );
        });
    });
}

#[test]
fn versionstamps_fill_their_placeholder() {
    let stamp = Versionstamp {
        version: Version(0x0102),
        batch: 3,
    };
    let encoded = Bytes::from([b"ab".as_slice(), &[0xff; 10], b"z", &2i32.to_le_bytes()].concat());
    let template = StampTemplate::parse(&encoded, OffsetWidth::FourBytes).unwrap();
    assert_eq!(
        template.fill(stamp).as_ref(),
        [b"ab".as_slice(), &[0, 0, 0, 0, 0, 0, 1, 2, 0, 3], b"z"].concat()
    );
    let beyond = Bytes::from([[0u8; 10].as_slice(), &1i32.to_le_bytes()].concat());
    assert_eq!(
        StampTemplate::parse(&beyond, OffsetWidth::FourBytes),
        Err(ErrorCode::CLIENT_INVALID_OPERATION)
    );
    assert_eq!(successor(b"a").as_ref(), b"a\0");
}

#[test]
fn appending_checks_the_size_only_when_there_is_something_to_append_to() {
    let bytes = Bytes::copy_from_slice;
    let append = |existing: Option<&[u8]>, operand: &[u8]| {
        AtomicOp::AppendIfFits.apply(existing.map(bytes).as_ref(), &bytes(operand), 4)
    };
    assert_eq!(append(None, b"oversized"), Some(bytes(b"oversized")));
    assert_eq!(append(Some(b""), b"oversized"), Some(bytes(b"oversized")));
    assert_eq!(append(Some(b"ab"), b"cd"), Some(bytes(b"abcd")));
    assert_eq!(append(Some(b"ab"), b"cde"), Some(bytes(b"ab")));
    assert_eq!(append(Some(b"oversized"), b""), Some(bytes(b"oversized")));
}
