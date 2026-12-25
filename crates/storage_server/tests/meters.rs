use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::fault::Fault;
use crustacean_storage_server::{
    division::{Division, Outcome, Tail, WriteSplits},
    load::Load,
    meters::{Expired, Measured, Meters, Scales},
    sample::{Sample, Sampling},
};

const SCALES: Scales = Scales {
    seconds: 120.0,
    per_kilosecond: 1000.0 / 120.0,
    written: 100,
    operations: 100,
    read: 100,
    reads: 100,
};

const LONGEST_KEY: usize = 1000;

fn range(begin: &'static str, end: &'static str) -> KeyRange {
    KeyRange::new(begin.into(), end.into()).expect("ordered")
}

fn sampled(rows: &[(&str, i64)]) -> Sample {
    let mut sample = Sample::default();
    rows.iter()
        .for_each(|(key, amount)| sample.set(key.as_bytes(), *amount));
    sample
}

fn fruit(unit: i64) -> Sample {
    sampled(&[
        ("A", 200 * unit),
        ("Absolute", 800 * unit),
        ("Apple", 1000 * unit),
        ("Bah", 20 * unit),
        ("Banana", 80 * unit),
        ("Bob", 200 * unit),
        ("But", 100 * unit),
        ("Cat", 300 * unit),
    ])
}

struct Random(u64);

impl Random {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 16) % bound
    }

    fn key(&mut self) -> Bytes {
        let prefix = ["", "a", "ab"][self.below(3) as usize];
        format!("{prefix}{:02}", self.below(60)).into()
    }
}

#[test]
fn estimates_add_up_the_sampled_keys_of_a_range() {
    let sample = sampled(&[
        ("Apple", 1000),
        ("Banana", 2000),
        ("Cat", 1000),
        ("Cathode", 1000),
        ("Dog", 1000),
    ]);
    assert_eq!(sample.estimate(b"A", b"D"), 5000);
    assert_eq!(sample.estimate(b"A", b"E"), 6000);
    assert_eq!(sample.estimate(b"B", b"C"), 2000);
}

#[test]
fn split_points_are_a_chunk_apart() {
    let points = |chunk| fruit(1).split_points(&range("A", "C"), chunk);
    assert_eq!(points(2000), ["Bah"]);
    assert_eq!(points(600), ["Absolute", "Apple", "Bah"]);
    assert!(points(10000).is_empty());
}

#[test]
fn samples_match_a_sorted_map() {
    (1..40).for_each(|seed| {
        let mut random = Random(seed);
        let mut sample = Sample::default();
        let mut model = BTreeMap::<Bytes, i64>::new();
        (0..300).for_each(|_| {
            let key = random.key();
            match random.below(6) {
                0 => {
                    let known = sample.remove(&key);
                    assert_eq!(known, usize::from(model.remove(&key).is_some()));
                }
                1 => {
                    let other = random.key();
                    let bounds = (key.clone().min(other.clone()), key.max(other));
                    let cleared = KeyRange::new(bounds.0, bounds.1).expect("ordered");
                    let before = model.len();
                    model.retain(|key, _| !cleared.contains(key));
                    let mut removed = sample.remove_range(&cleared);
                    assert_eq!(removed.release(usize::MAX), before - model.len());
                }
                _ => {
                    let amount = 1 + random.below(50) as i64;
                    sample.set(&key, amount);
                    model.insert(key, amount);
                }
            }
            let (probe, amount) = (random.key(), random.below(2000) as i64);
            let before: i64 = model.range(..probe.clone()).map(|(_, value)| value).sum();
            assert_eq!(sample.total_before(&probe), before);
            assert_eq!(sample.get(&probe), model.get(&probe).copied());
            let beyond = model
                .iter()
                .scan(0, |total, (key, value)| {
                    *total += value;
                    Some((key, *total))
                })
                .find(|(_, total)| amount < *total)
                .map(|(key, _)| key);
            assert_eq!(sample.first_beyond(amount), beyond);
        });
    });
}

#[test]
fn restored_amounts_never_replace_newer_ones() {
    let mut sample = Sample::default();
    assert_eq!(sample.replace(b"a", Some(5)), None);
    sample.restore(b"a", 9);
    sample.restore(b"b", 7);
    assert_eq!(sample.estimate(b"a", b"c"), 12);
    assert_eq!(sample.replace(b"a", None), Some(5));
    assert_eq!(sample.replace(b"a", None), None);
    assert_eq!(sample.estimate(b"a", b"c"), 7);
}

#[test]
fn a_cut_is_short_and_leaves_something_before_it() {
    let sample = sampled(&[("aaaa1", 10), ("aaaa2", 10), ("abcd", 10), ("b", 10)]);
    let cut = |offset| sample.cut(&range("a", "c"), offset, LONGEST_KEY);
    assert_eq!(cut(25), "ab");
    assert_eq!(cut(15), "ab");
    assert_eq!(cut(5), "aaaa2");
    assert_eq!(cut(35), "b");
    assert_eq!(cut(40), "c");
}

#[test]
fn read_hot_ranges_divide_the_reads_evenly() {
    let mut meters = Meters::new(SCALES);
    [
        ("Apple", 1000),
        ("Banana", 2000),
        ("Bucket", 2000),
        ("Cat", 1000),
        ("Cathode", 1000),
        ("Dog", 5000),
        ("Final", 2000),
    ]
    .into_iter()
    .for_each(|(key, read)| {
        let load = Load {
            read,
            ..Load::default()
        };
        meters.record(key.as_bytes(), load, 0.0, || 0.0);
    });
    meters.bytes = sampled(&[
        ("A", 20),
        ("Absolute", 80),
        ("Apple", 1000),
        ("Bah", 20),
        ("Banana", 80),
        ("Bob", 200),
        ("But", 100),
        ("Cat", 300),
        ("Dah", 300),
    ]);
    assert!(
        meters
            .hot_ranges(&range("Y", "Z"), 7, Measured::Read)
            .is_empty()
    );
    let hot = meters.hot_ranges(&range("", "~"), 7, Measured::Read);
    let begins: Vec<_> = hot.iter().map(|hot| hot.begin.clone()).collect();
    assert_eq!(begins, ["", "Bucket", "Cat", "Dog", "Final"]);
    let bytes: Vec<_> = hot.iter().map(|hot| hot.bytes).collect();
    assert_eq!(bytes, [1400, 100, 600, 0, 0]);
    assert_eq!(hot[3].read, 5000.0 / 120.0);
    assert_eq!(hot[4].end, "~");
}

#[test]
fn recorded_loads_fade_after_the_interval() {
    let mut meters = Meters::new(SCALES);
    let load = Load {
        written: 400,
        read: 30,
        reads: 1,
        ..Load::default()
    };
    let seen = meters.record(b"k", load, 5.0, || 0.2);
    assert_eq!(
        seen,
        Load {
            written: 3333,
            read: 833,
            ..Load::default()
        }
    );
    assert_eq!(meters.load(b"", b"z").written, 3333);
    assert_eq!(meters.expire_next(124.9), None);
    let faded = |change| {
        Some(Expired {
            key: "k".into(),
            change,
        })
    };
    assert_eq!(
        meters.expire_next(125.0),
        faded(Load {
            written: -3200,
            ..Load::default()
        })
    );
    assert_eq!(
        meters.expire_next(125.0),
        faded(Load {
            read: -800,
            ..Load::default()
        })
    );
    assert_eq!(meters.expire_next(125.0), None);
    assert_eq!(meters.load(b"", b"z"), Load::default());
}

fn division() -> Division {
    Division {
        range: range("k", "l"),
        limits: Load {
            bytes: 2000,
            written: 1 << 60,
            operations: 1 << 60,
            read: 1 << 60,
            reads: 1 << 60,
        },
        unlimited: 1 << 60,
        used: Load::default(),
        estimated: Load::default(),
        least_bytes: 500,
        write_splits: WriteSplits::Never,
        tail: Tail::LastShard,
        jitter: 0.0,
        most_splits: 10,
        longest_key: LONGEST_KEY,
    }
}

#[test]
fn shards_are_divided_into_parts_of_the_wanted_size() {
    let mut meters = Meters::new(SCALES);
    (0..100).for_each(|index| meters.bytes.set(format!("k{index:03}").as_bytes(), 100));
    let division = division();
    let splits = division.split(&meters, || 0.5).expect("a valid request");
    let edges: Vec<Bytes> = [Bytes::from("k")]
        .into_iter()
        .chain(splits.keys.iter().cloned())
        .chain([Bytes::from("l")])
        .collect();
    let sizes: Vec<_> = edges
        .windows(2)
        .map(|part| meters.bytes.estimate(&part[0], &part[1]))
        .collect();
    assert_eq!(sizes.iter().sum::<i64>(), 10000);
    assert!(sizes.iter().all(|size| (500..=2100).contains(size)));
    let last = sizes.last().copied().unwrap_or_default();
    let used = Load {
        bytes: last,
        ..Load::default()
    };
    assert_eq!(splits.outcome, Outcome::Complete(used));
    let natural = splits.keys.len();
    let exact = Division {
        most_splits: natural,
        ..division
    };
    assert_eq!(exact.split(&meters, || 0.5).as_ref(), Ok(&splits));
    let few = Division {
        most_splits: natural - 1,
        ..exact
    };
    let cut_off = few.split(&meters, || 0.5).expect("a valid request");
    assert_eq!(cut_off.keys, splits.keys);
    assert_eq!(cut_off.outcome, Outcome::More);
}

#[test]
fn sampled_weights_estimate_the_whole() {
    let sampling = Sampling {
        overhead: 100,
        factor: 250,
        least_probability: 0.0,
    };
    let size = 1000;
    let weights: i64 = (0..200_000)
        .filter_map(|index| {
            sampling
                .weigh(format!("key{index}").as_bytes(), size)
                .sampled()
        })
        .sum();
    let share = weights as f64 / (200_000 * size) as f64;
    assert!((0.95..1.05).contains(&share), "{share}");
    assert_eq!(sampling.weigh(b"", 0).sampled(), None);
}

#[test]
fn impossible_divisions_are_refused() {
    let mut meters = Meters::new(SCALES);
    (0..100).for_each(|index| meters.bytes.set(format!("k{index:03}").as_bytes(), 100));
    let bytes = |bytes| Load {
        bytes,
        ..Load::default()
    };
    let standing_still = |least_bytes| Division {
        range: range("k", "k"),
        least_bytes,
        ..division()
    };
    let limited = |limits| Division {
        limits,
        ..division()
    };
    let used = |used| Division { used, ..division() };
    let refused = [
        standing_still(0),
        standing_still(-1),
        limited(Load::default()),
        limited(bytes(-1)),
        used(Load {
            written: -1,
            ..Load::default()
        }),
        Division {
            least_bytes: i64::MIN,
            ..used(bytes(-1_000_000))
        },
    ];
    refused.iter().for_each(|division| {
        assert_eq!(division.split(&meters, || 0.5), Err(Fault::INTERNAL));
    });
    let extremes = [i64::MIN, -1, 0, 1, i64::MAX];
    extremes.iter().for_each(|least_bytes| {
        extremes.iter().for_each(|amount| {
            let division = Division {
                least_bytes: *least_bytes,
                estimated: bytes(*amount),
                ..used(bytes(*amount))
            };
            drop(division.split(&meters, || 0.5));
        });
    });
}

#[test]
fn removed_samples_are_freed_in_steps() {
    let mut sample = Sample::default();
    (0..3000).for_each(|index| sample.set(format!("k{index:04}").as_bytes(), 1));
    let mut removed = sample.remove_range(&range("k0200", "k2700"));
    assert_eq!(sample.len(), 500);
    assert_eq!(sample.estimate(b"k", b"l"), 500);
    let steps: Vec<_> = (0..4).map(|_| removed.release(1000)).collect();
    assert_eq!(steps, [1000, 1000, 500, 0]);
}
