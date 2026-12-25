use std::collections::BTreeMap;

use crustacean_blob::{
    boundary::{Action, Boundary, Change, Gap, Mutation, Step, Update, Window},
    chunker::ChunkBytes,
    container::{Cipher, Filter},
    deltas,
    materialize::{File, Granule},
    snapshot::{self, Arrangement, Row},
    sweep::Sweep,
};
use crustacean_core::{error::ErrorCode, interval::Interval, key::KeyRange, version::Version};

use crate::granule::{
    Dice, Doubling, Masking, Written, after, base, everything, history, replay, unwrapping,
    upstream_boundaries, wrapping,
};

const SEEDS: u64 = 400;

fn window(since: i64, until: i64) -> Window {
    Window {
        since: Version(since),
        until: Version(until),
    }
}

fn mutations(history: &[Written]) -> Vec<Mutation<'_>> {
    history.iter().map(Written::mutation).collect()
}

#[test]
fn a_sweep_gives_the_boundaries_of_a_replay() {
    (0..SEEDS * 5).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let history = history(&dice, dice.below(40));
        let mutations = mutations(&history);
        let range = everything();
        let swept: Vec<Boundary> = Sweep::new(Interval::from(&range), &mutations)
            .unwrap()
            .collect();
        assert_eq!(
            swept,
            upstream_boundaries(Interval::from(&range), &mutations),
            "seed {seed}"
        );
    });
}

#[test]
fn mutations_outside_the_file_are_refused() {
    let change = Change::Set {
        key: b"z",
        value: b"",
    };
    let mutation = Mutation {
        version: Version(1),
        change,
    };
    let range = everything();
    assert!(Sweep::new(Interval::from(&range), &[mutation]).is_err());
}

#[test]
fn a_boundary_shows_the_latest_change_in_the_window() {
    let set = Update {
        version: Version(3),
        action: Action::Set(b"a"),
    };
    let clear = Update {
        version: Version(5),
        action: Action::Clear,
    };
    let step = |action, gap| Step {
        key: b"k",
        action,
        gap,
    };
    let nothing = step(None, Gap::Kept);
    let gap_only = step(None, Gap::Cleared);
    let gap = Boundary {
        cleared: Some(Version(5)),
        ..Boundary::new(b"k")
    };
    let full = Boundary {
        updates: vec![set, clear],
        ..gap.clone()
    };
    assert_eq!(Boundary::new(b"k").within(window(0, 2)), nothing);
    [(0, 5), (0, 10), (2, 5), (2, 10), (5, 10), (5, 5)]
        .into_iter()
        .for_each(|(since, until)| assert_eq!(gap.within(window(since, until)), gap_only));
    [(0, 4), (3, 4), (6, 10)]
        .into_iter()
        .for_each(|(since, until)| assert_eq!(gap.within(window(since, until)), nothing));
    [(0, 2), (6, 10), (4, 4)]
        .into_iter()
        .for_each(|(since, until)| assert_eq!(full.within(window(since, until)), nothing));
    [(0, 3), (3, 4)].into_iter().for_each(|(since, until)| {
        assert_eq!(
            full.within(window(since, until)),
            step(Some(Action::Set(b"a")), Gap::Kept)
        );
    });
    [(0, 5), (0, 10), (3, 5), (4, 5)]
        .into_iter()
        .for_each(|(since, until)| {
            assert_eq!(
                full.within(window(since, until)),
                step(Some(Action::Clear), Gap::Cleared)
            );
        });
}

fn write_base(
    rows: &BTreeMap<Vec<u8>, Vec<u8>>,
    target: usize,
    filter: Option<Filter>,
    cipher: Option<&Masking>,
) -> Vec<u8> {
    snapshot::write(
        rows.iter().map(|(key, value)| Row { key, value }),
        Arrangement::Sorted,
        ChunkBytes(target),
        wrapping(filter, cipher),
    )
    .unwrap()
    .parts()
    .concat()
}

fn read_base(file: &[u8], range: &KeyRange, cipher: Option<&Masking>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let range = Interval::from(range);
    let chunks = snapshot::open(file, range, unwrapping(cipher)).unwrap();
    snapshot::rows(&chunks, range)
        .unwrap()
        .iter()
        .map(|row| (row.key.to_vec(), row.value.to_vec()))
        .collect()
}

#[test]
fn a_snapshot_returns_exactly_the_rows_of_a_range() {
    (0..SEEDS).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let rows = base(&dice, dice.below(60));
        let cipher = Masking(dice.below(256) as u8);
        let cipher = Some(&cipher).filter(|_| dice.below(2) == 0);
        let file = write_base(&rows, dice.below(200), dice.filter(), cipher);
        (0..20).for_each(|_| {
            let range = dice.range();
            let expected: Vec<_> = replay(rows.clone(), &range, window(0, 0), &[])
                .into_iter()
                .collect();
            assert_eq!(read_base(&file, &range, cipher), expected, "seed {seed}");
        });
        rows.keys().for_each(|key| {
            let single = KeyRange::single(key.clone().into());
            assert_eq!(read_base(&file, &single, cipher).len(), 1);
        });
    });
}

#[test]
fn unsorted_rows_need_an_unsorted_arrangement() {
    let rows = [b"b", b"a", b"c"].map(|key| Row { key, value: b"v" });
    let write =
        |arrangement| snapshot::write(rows, arrangement, ChunkBytes(1), wrapping(None, None));
    assert_eq!(
        write(Arrangement::Sorted).err(),
        Some(ErrorCode::INTERNAL_ERROR)
    );
    let file = write(Arrangement::Unsorted).unwrap().parts().concat();
    let read = read_base(&file, &KeyRange::everything(), None);
    assert_eq!(
        read.iter().map(|(key, _)| key[0]).collect::<Vec<_>>(),
        b"bac"
    );
}

struct DeltaFile {
    version: Version,
    bytes: Vec<u8>,
}

#[test]
fn a_granule_reads_like_a_replay_of_its_history() {
    (0..SEEDS * 5).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let rows = base(&dice, dice.below(40));
        let history = history(&dice, 1 + dice.below(60));
        let cipher = Masking(dice.below(256) as u8);
        let cipher = Some(&cipher).filter(|_| dice.below(2) == 0);
        let filter = dice.filter();
        let range = everything();
        let mut groups: Vec<&[Written]> = Vec::new();
        history
            .chunk_by(|one, other| one.version == other.version)
            .for_each(|group| match groups.last_mut() {
                Some(last) if dice.below(4) > 0 => {
                    let start = last.as_ptr_range().start;
                    let first = history
                        .iter()
                        .position(|it| std::ptr::eq(it, start))
                        .unwrap();
                    *last = &history[first..first + last.len() + group.len()];
                }
                _ => groups.push(group),
            });
        let recent = groups.pop_if(|_| dice.below(2) == 0);
        let files: Vec<DeltaFile> = groups
            .iter()
            .map(|group| DeltaFile {
                version: group.last().unwrap().version,
                bytes: deltas::write(
                    &mutations(group),
                    Interval::from(&range),
                    ChunkBytes(dice.below(600)),
                    wrapping(filter, cipher),
                )
                .unwrap()
                .parts()
                .concat(),
            })
            .collect();
        let snapshot = write_base(&rows, dice.below(200), filter, cipher);
        let latest = history.last().unwrap().version.0;
        (0..12).for_each(|_| {
            let requested = match dice.below(3) {
                0 => range.clone(),
                _ => dice.range(),
            };
            let window = match dice.below(3) {
                0 => window(0, latest),
                _ => dice.window(latest),
            };
            let file = |bytes, version| File {
                bytes,
                version,
                cipher: cipher.map(|cipher| cipher as &dyn Cipher),
            };
            let visible: Vec<Mutation> = recent
                .iter()
                .flat_map(|group| mutations(group))
                .filter(|mutation| window.contains(mutation.version))
                .collect();
            let snapshot = (window.since.0 == 0).then(|| file(&snapshot, Version(1)));
            let granule = Granule::new(
                window,
                snapshot,
                files.iter().map(|it| file(&it.bytes, it.version)).collect(),
                visible,
            )
            .unwrap();
            let layers = granule.open(Interval::from(&requested), &Doubling).unwrap();
            let actual: Vec<_> = layers
                .materialize()
                .unwrap()
                .merged
                .rows
                .iter()
                .map(|row| (row.key.to_vec(), row.value.to_vec()))
                .collect();
            let start = match snapshot {
                Some(_) => rows.clone(),
                None => BTreeMap::new(),
            };
            let expected: Vec<_> = replay(start, &requested, window, &history)
                .into_iter()
                .collect();
            assert_eq!(actual, expected, "seed {seed} {window:?} {requested:?}");
        });
    });
}

#[test]
fn a_delta_file_gives_back_its_mutations() {
    let set = |version, key, value| Mutation {
        version: Version(version),
        change: Change::Set { key, value },
    };
    let clear = |version, begin, end| Mutation {
        version: Version(version),
        change: Change::clear(Interval::new(begin, end).unwrap()),
    };
    let written = [
        set(100, b"A", b"5"),
        clear(200, b"A", b"C"),
        set(300, b"E", b"6"),
        set(400, b"A", b"7"),
        clear(500, b"A", b"E"),
        clear(600, b"E", b"E\0"),
    ];
    let expected = [
        set(100, b"A", b"5"),
        set(400, b"A", b"7"),
        clear(500, b"A", b"A\0"),
        clear(200, b"A", b"C"),
        clear(500, b"C", b"E"),
        set(300, b"E", b"6"),
        clear(600, b"E", b"E\0"),
    ];
    let range = Interval::new(b"A", b"E\0").unwrap();
    (0..16).for_each(|power| {
        let target = ChunkBytes(1 << power);
        let file = deltas::write(&written, range, target, wrapping(None, None))
            .unwrap()
            .parts()
            .concat();
        let chunks = deltas::open_whole(&file, unwrapping(None)).unwrap();
        assert_eq!(deltas::history(&chunks).unwrap(), expected);
    });
}

#[test]
fn empty_files_have_no_rows() {
    let range = everything();
    let file = deltas::write_empty(wrapping(None, None))
        .unwrap()
        .parts()
        .concat();
    let chunks = deltas::open(&file, Interval::from(&range), unwrapping(None)).unwrap();
    assert!(chunks.is_empty());
    let file = write_base(&BTreeMap::new(), 1, None, None);
    assert!(read_base(&file, &range, None).is_empty());
}

#[test]
fn damaged_files_are_errors() {
    let rows = BTreeMap::from([(b"ka".to_vec(), b"1".to_vec()), (b"kb".to_vec(), vec![])]);
    let file = write_base(&rows, 1, None, None);
    let range = everything();
    (0..file.len()).for_each(|length| {
        let chunks = snapshot::open(&file[..length], Interval::from(&range), unwrapping(None));
        assert!(chunks.is_err(), "{length} of {}", file.len());
    });
    (0..file.len()).for_each(|position| {
        let mut damaged = file.clone();
        damaged[position] ^= 0x55;
        let range = Interval::from(&range);
        if let Ok(chunks) = snapshot::open(&damaged, range, unwrapping(None)) {
            drop(snapshot::rows(&chunks, range));
        }
    });
    assert_eq!(after(b"k").as_ref(), b"k\0");
}

#[test]
fn files_out_of_version_order_are_merged_in_the_order_given() {
    let range = everything();
    let set = |version, key, value| Mutation {
        version: Version(version),
        change: Change::Set { key, value },
    };
    let written = |mutation| {
        let interval = Interval::from(&range);
        deltas::write(&[mutation], interval, ChunkBytes(1), wrapping(None, None))
            .unwrap()
            .parts()
            .concat()
    };
    let rows = BTreeMap::from([
        (b"ka".to_vec(), b"base".to_vec()),
        (b"kb".to_vec(), b"base".to_vec()),
    ]);
    let base = write_base(&rows, 1, None, None);
    let older = written(set(20, b"ka", b"older"));
    let newer = written(set(10, b"ka", b"newer"));
    let recent = set(5, b"kb", b"recent");
    let expected = [
        (b"ka".as_slice(), b"newer".as_slice()),
        (b"kb".as_slice(), b"recent".as_slice()),
    ];
    for [snapshot, first, second] in [[0, 20, 20], [30, 20, 10], [20, 20, 5]] {
        let file = |bytes, version| File {
            bytes,
            version: Version(version),
            cipher: None,
        };
        let granule = Granule::new(
            window(0, 30),
            Some(file(&base, snapshot)),
            vec![file(&older, first), file(&newer, second)],
            vec![recent],
        )
        .unwrap();
        let layers = granule.open(Interval::from(&range), &Doubling).unwrap();
        let merged = layers.materialize().unwrap().merged;
        let actual: Vec<_> = merged.rows.iter().map(|row| (row.key, row.value)).collect();
        assert_eq!(actual, expected);
    }
}

#[test]
fn recent_changes_outside_the_read_are_refused() {
    let mutation = |version| Mutation {
        version: Version(version),
        change: Change::ClearKey(b"k"),
    };
    let granule = |version| Granule::new(window(5, 10), None, vec![], vec![mutation(version)]);
    assert!(granule(4).is_err());
    assert!(granule(5).is_ok());
    assert!(granule(10).is_ok());
    assert!(granule(11).is_err());
}
