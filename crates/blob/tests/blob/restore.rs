use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_blob::{
    manifest::{Catalogue, FileKind, Fill, Gap, Place, Restorable, Segments, Stored, Tally},
    migration::{Copying, Granule, Logs, Migration, Phase, Progress, Readiness, Remainder, Replay},
};
use crustacean_core::{key::KeyRange, version::Version};

use crate::granule::Dice;

fn place(epoch: i64, seqno: i64, segment: i64) -> Place {
    Place {
        epoch,
        seqno,
        segment,
    }
}

#[test]
fn the_newest_complete_manifest_is_restored() {
    for seed in 0..2_000 {
        let dice = Dice::seeded(seed);
        let mut manifests: BTreeMap<(i64, i64), Vec<i64>> = BTreeMap::new();
        for _ in 0..dice.below(6) {
            let segments = (0..1 + dice.below(4) as i64)
                .filter(|_| dice.below(6) > 0)
                .collect();
            let name = (1 + dice.below(3) as i64, 1 + dice.below(3) as i64);
            manifests.insert(name, segments);
        }
        manifests.retain(|_, segments| !segments.is_empty());
        let mut files: Vec<Place> = manifests
            .iter()
            .flat_map(|(name, segments)| {
                segments
                    .iter()
                    .map(|segment| place(name.0, name.1, *segment))
            })
            .collect();
        (1..files.len()).for_each(|index| files.swap(index, dice.below(index + 1)));
        let catalogue = Catalogue::new(&files);
        let named = |indices: &[usize]| -> Vec<Place> {
            indices.iter().map(|index| files[*index]).collect()
        };
        let complete = |segments: &[i64]| segments.iter().copied().eq(0..segments.len() as i64);
        let expected = manifests
            .iter()
            .rev()
            .find(|(_, segments)| complete(segments));
        let search = catalogue.latest();
        assert_eq!(
            search.complete.map(|indices| named(&indices)),
            expected.map(|(name, segments)| {
                segments
                    .iter()
                    .map(|segment| place(name.0, name.1, *segment))
                    .collect()
            })
        );
        let skipped: Vec<(i64, i64)> = manifests
            .iter()
            .rev()
            .take_while(|(_, segments)| !complete(segments))
            .map(|(name, _)| *name)
            .collect();
        let gaps: Vec<(i64, i64)> = search
            .gaps
            .iter()
            .map(|gap| (gap.epoch, gap.seqno))
            .collect();
        assert_eq!(gaps, skipped);
        for retained in 0..4 {
            let surplus = named(catalogue.surplus(retained));
            let oldest = manifests
                .first_key_value()
                .filter(|_| manifests.len() > retained);
            assert_eq!(
                surplus.len(),
                oldest.map_or(0, |(_, segments)| segments.len())
            );
            assert!(
                surplus
                    .iter()
                    .all(|file| Some((file.epoch, file.seqno)) == oldest.map(|(name, _)| *name))
            );
        }
    }
}

#[test]
fn a_gap_names_the_missing_segment() {
    let search = Catalogue::new(&[place(2, 1, 3), place(2, 1, 0), place(2, 1, 1)]).latest();
    assert_eq!(search.complete, None);
    assert_eq!(
        search.gaps,
        [Gap {
            epoch: 2,
            seqno: 1,
            expected: 2,
            found: 3
        }]
    );
}

#[test]
fn segments_close_once_they_exceed_the_limit() {
    let mut segments = Segments::new(100);
    let fills = [60, 40, 1, 101].map(|bytes| {
        let fill = segments.append(bytes);
        if fill == Fill::Full {
            segments.flushed(7);
        }
        fill
    });
    assert_eq!(fills, [Fill::Room, Fill::Room, Fill::Full, Fill::Full]);
    let tally = Tally {
        rows: 4,
        segments: 2,
        bytes: 14,
    };
    assert_eq!((segments.written(), segments.next()), (tally, 3));
    segments.restart();
    assert_eq!((segments.written(), segments.next()), (Tally::default(), 1));
}

#[test]
fn restorable_bytes_reach_back_to_the_last_snapshot() {
    let file = |version, bytes, kind| Stored {
        version: Version(version),
        bytes,
        kind,
    };
    let files = [
        file(10, 100, FileKind::Snapshot),
        file(20, 7, FileKind::Delta),
        file(20, 90, FileKind::Snapshot),
        file(30, 5, FileKind::Delta),
    ];
    let contents = |files| Restorable::new(Version(3), files);
    let expected = |version, bytes| Restorable {
        version: Version(version),
        bytes,
    };
    assert_eq!(contents(&files), expected(30, 95));
    assert_eq!(contents(&files[3..]), expected(30, 5));
    assert_eq!(contents(&[]), expected(3, 1));
}

fn range(begin: u8, end: u8) -> KeyRange {
    KeyRange::new(Bytes::from(vec![begin]), Bytes::from(vec![end])).unwrap()
}

fn migration(granules: &[(i64, i64)]) -> Migration {
    Migration::new(
        granules
            .iter()
            .zip(b'a'..)
            .map(|((version, bytes), begin)| Granule {
                range: range(begin, begin + 1),
                contents: Restorable {
                    version: Version(*version),
                    bytes: *bytes,
                },
            })
            .collect(),
    )
}

#[test]
fn progress_counts_granules_that_left_the_migrator() {
    let migration = migration(&[(5, 10), (9, 30), (7, 60)]);
    let progress = |unfinished: &[KeyRange]| migration.progress(&range(b'a', b'z'), unfinished);
    let at = |percent, copying| Some(Progress { percent, copying });
    assert_eq!(progress(&[range(b'a', b'z')]), at(0, Copying::Unfinished));
    assert_eq!(
        progress(&[range(b'a', b'b'), range(b'c', b'd')]),
        at(30, Copying::Unfinished)
    );
    assert_eq!(progress(&[]), at(100, Copying::Finished));
    assert_eq!(migration.latest(), Version(9));
    assert_eq!(Migration::default().progress(&range(b'a', b'z'), &[]), None);
}

#[test]
fn splits_gather_enough_bytes_and_stop_at_the_limit() {
    let migration = migration(&[(1, 10), (1, 10), (1, 25), (1, 5), (1, 20)]);
    let ends = |keys: &[u8]| {
        keys.iter()
            .map(|key| Bytes::from(vec![*key]))
            .collect::<Vec<_>>()
    };
    let all = migration.splits(&range(b'a', b'z'), 20, 9);
    assert_eq!((all.keys, all.remainder), (ends(b"cdf"), Remainder::None));
    let some = migration.splits(&range(b'a', b'z'), 20, 1);
    assert_eq!((some.keys, some.remainder), (ends(b"cd"), Remainder::More));
    let inner = migration.splits(&range(b'b', b'e'), 20, 9);
    assert_eq!((inner.keys, inner.remainder), (ends(b"d"), Remainder::None));
}

#[test]
fn logs_are_replayed_only_over_granules_that_lag() {
    let migration = migration(&[(50, 1), (70, 1), (60, 1)]);
    let logs = |first, last| Logs {
        first: Version(first),
        last: Version(last),
    };
    let replay = |target, logs| migration.replay(Version(target), logs);
    assert_eq!(replay(50, logs(40, 90)), Replay::Unneeded);
    assert_eq!(replay(65, logs(40, 90)), Replay::Needed(vec![0, 2]));
    assert_eq!(replay(90, logs(40, 90)), Replay::Needed(vec![0, 1, 2]));
    assert_eq!(replay(55, logs(56, 90)), Replay::Missing);
    assert_eq!(
        replay(80, logs(55, 90)),
        Replay::Uncovered {
            granule: 0,
            before: vec![]
        }
    );
    assert_eq!(
        replay(65, logs(40, 65)),
        Replay::Uncovered {
            granule: 1,
            before: vec![0]
        }
    );
}

#[test]
fn the_migrator_waits_through_unrecognized_phases() {
    let readiness = |stored| Phase::new(stored).map_or(Readiness::Waiting, Phase::readiness);
    let expected = |stored| match stored {
        3 => Readiness::Ready,
        4 | 5 => Readiness::Overtaken,
        _ => Readiness::Waiting,
    };
    (0..12)
        .chain([u32::MAX])
        .for_each(|stored| assert_eq!(readiness(stored), expected(stored), "phase {stored}"));
}
