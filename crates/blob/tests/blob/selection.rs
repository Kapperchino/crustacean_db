use crustacean_blob::selection::{Placed, Purpose, Selection, Shelf, Start};
use crustacean_core::version::Version;

use crate::granule::Dice;

const SNAPSHOTS: [Placed; 3] = [placed(100, 10), placed(200, 15), placed(300, 10)];
const DELTAS: [Placed; 5] = [
    placed(150, 5),
    placed(200, 6),
    placed(250, 7),
    placed(300, 8),
    placed(350, 4),
];

const fn placed(version: i64, length: i64) -> Placed {
    Placed {
        version: Version(version),
        length,
    }
}

struct Expected<'a> {
    since: i64,
    until: i64,
    snapshot: Option<i64>,
    deltas: &'a [i64],
}

const fn expected(since: i64, until: i64, snapshot: Option<i64>, deltas: &[i64]) -> Expected<'_> {
    Expected {
        since,
        until,
        snapshot,
        deltas,
    }
}

fn versions(files: &[Placed]) -> Vec<i64> {
    files.iter().map(|file| file.version.0).collect()
}

fn check(shelf: [&[Placed]; 2], start: fn(Version) -> Start, cases: &[Expected]) {
    let [snapshots, deltas] = shelf;
    let shelf = Shelf::new(snapshots, deltas);
    cases.iter().for_each(|case| {
        let start = match case.since {
            0 => Start::Snapshot,
            since => start(Version(since)),
        };
        let selected = shelf
            .select(start, Version(case.until), Purpose::Read)
            .unwrap();
        let context = format!("{} to {}", case.since, case.until);
        let snapshot = selected.snapshot.map(|index| snapshots[index].version.0);
        assert_eq!(snapshot, case.snapshot, "{context}");
        assert_eq!(versions(&deltas[selected.deltas]), case.deltas, "{context}");
    });
}

#[test]
fn a_lone_snapshot_serves_every_later_version() {
    let cases = [
        expected(0, 100, Some(100), &[]),
        expected(0, 200, Some(100), &[]),
    ];
    check([&SNAPSHOTS[..1], &[]], Start::Changes, &cases);
}

#[test]
fn small_granules_never_collapse() {
    let shelf = [&SNAPSHOTS[..2], &DELTAS[..2]];
    let latest = [
        expected(0, 100, Some(100), &[]),
        expected(0, 101, Some(100), &[150]),
        expected(0, 149, Some(100), &[150]),
        expected(0, 150, Some(100), &[150]),
        expected(0, 151, Some(100), &[150, 200]),
        expected(0, 199, Some(100), &[150, 200]),
        expected(0, 200, Some(200), &[]),
        expected(0, 300, Some(200), &[]),
    ];
    let since = [
        expected(100, 200, None, &[150, 200]),
        expected(100, 300, None, &[150, 200]),
        expected(101, 199, None, &[150, 200]),
        expected(149, 151, None, &[150, 200]),
        expected(149, 150, None, &[150]),
        expected(150, 151, None, &[150, 200]),
        expected(151, 200, None, &[200]),
    ];
    check(shelf, Start::Changes, &latest);
    check(shelf, Start::Changes, &since);
    check(shelf, Start::Cheapest, &since);
}

#[test]
fn changes_are_served_from_deltas_alone() {
    let cases = [
        expected(0, 300, Some(300), &[]),
        expected(0, 301, Some(300), &[350]),
        expected(0, 400, Some(300), &[350]),
        expected(100, 301, None, &[150, 200, 250, 300, 350]),
        expected(100, 300, None, &[150, 200, 250, 300]),
        expected(100, 251, None, &[150, 200, 250, 300]),
        expected(100, 250, None, &[150, 200, 250]),
        expected(151, 300, None, &[200, 250, 300]),
        expected(151, 301, None, &[200, 250, 300, 350]),
        expected(151, 400, None, &[200, 250, 300, 350]),
        expected(201, 300, None, &[250, 300]),
        expected(201, 301, None, &[250, 300, 350]),
        expected(201, 400, None, &[250, 300, 350]),
        expected(251, 300, None, &[300]),
        expected(251, 301, None, &[300, 350]),
        expected(251, 400, None, &[300, 350]),
        expected(301, 400, None, &[350]),
        expected(351, 400, None, &[]),
    ];
    check([&SNAPSHOTS, &DELTAS], Start::Changes, &cases);
}

#[test]
fn a_snapshot_replaces_deltas_that_weigh_as_much() {
    let cases = [
        expected(100, 301, Some(300), &[350]),
        expected(100, 300, Some(300), &[]),
        expected(100, 251, None, &[150, 200, 250, 300]),
        expected(100, 250, None, &[150, 200, 250]),
        expected(151, 300, Some(300), &[]),
        expected(151, 301, Some(300), &[350]),
        expected(151, 400, Some(300), &[350]),
        expected(201, 300, Some(300), &[]),
        expected(201, 301, Some(300), &[350]),
        expected(201, 400, Some(300), &[350]),
        expected(251, 300, None, &[300]),
        expected(251, 301, None, &[300, 350]),
        expected(251, 400, None, &[300, 350]),
        expected(301, 400, None, &[350]),
        expected(351, 400, None, &[]),
    ];
    check([&SNAPSHOTS, &DELTAS], Start::Cheapest, &cases);
}

#[test]
fn summaries_stop_at_the_last_file_not_past_the_version() {
    let shelf = Shelf::new(&SNAPSHOTS[..1], &DELTAS[..2]);
    let summary = |until| {
        let selected = shelf
            .select(Start::Snapshot, Version(until), Purpose::Summary)
            .unwrap();
        assert_eq!(selected.snapshot, Some(0));
        [selected.included.unwrap().0, selected.delta_bytes]
    };
    assert_eq!(summary(100), [100, 0]);
    assert_eq!(summary(149), [100, 0]);
    assert_eq!(summary(150), [150, 5]);
    assert_eq!(summary(199), [150, 5]);
    assert_eq!(summary(200), [200, 11]);
    assert_eq!(summary(700), [200, 11]);
}

#[test]
fn versions_before_the_first_snapshot_are_refused() {
    let shelf = Shelf::new(&SNAPSHOTS, &DELTAS);
    let early = |start| shelf.select(start, Version(99), Purpose::Read);
    assert!(early(Start::Snapshot).is_err());
    assert!(early(Start::Cheapest(Version(1))).is_err());
    assert!(early(Start::Changes(Version(1))).is_ok());
}

#[test]
fn repeated_versions_are_searched_like_upstream() {
    let snapshots = [placed(100, 1), placed(200, 2), placed(200, 3)];
    let deltas = [placed(150, 4), placed(300, 5), placed(300, 6)];
    let shelf = Shelf::new(&snapshots, &deltas);
    let select = |until| shelf.select(Start::Snapshot, Version(until), Purpose::Read);
    assert_eq!(select(200).unwrap().snapshot, Some(1));
    let later = select(300).unwrap();
    assert_eq!((later.snapshot, later.deltas), (Some(2), 1..2));
    assert!(select(301).is_err());
}

#[test]
fn only_disorder_among_the_served_deltas_is_refused() {
    let deltas = [placed(150, 1), placed(250, 2), placed(220, 3)];
    let shelf = Shelf::new(&SNAPSHOTS[..1], &deltas);
    let select = |until| shelf.select(Start::Snapshot, Version(until), Purpose::Read);
    assert_eq!(select(200).unwrap().deltas, 0..2);
    assert!(select(260).is_err());
}

struct Walk<'a> {
    snapshots: &'a [Placed],
    deltas: &'a [Placed],
}

impl Walk<'_> {
    fn latest(&self, until: i64) -> usize {
        self.snapshots
            .iter()
            .rposition(|file| file.version.0 <= until)
            .unwrap()
    }

    fn outweighs(&self, since: i64, snapshot: usize) -> bool {
        let snapshot = self.snapshots[snapshot];
        let mut left = snapshot.length;
        self.deltas
            .iter()
            .filter(|file| file.version.0 >= since && file.version <= snapshot.version)
            .for_each(|file| left -= if left > 0 { file.length } else { 0 });
        left <= 0
    }

    fn select(&self, start: Start, until: i64, purpose: Purpose) -> Selection {
        let snapshot = match start {
            Start::Snapshot => Some(self.latest(until)),
            Start::Changes(_) => None,
            Start::Cheapest(since) => {
                Some(self.latest(until)).filter(|snapshot| self.outweighs(since.0, *snapshot))
            }
        };
        let first = match (snapshot, start) {
            (Some(snapshot), _) => self
                .deltas
                .iter()
                .filter(|file| file.version <= self.snapshots[snapshot].version)
                .count(),
            (None, Start::Changes(since) | Start::Cheapest(since)) => self
                .deltas
                .iter()
                .filter(|file| file.version < since)
                .count(),
            (None, Start::Snapshot) => unreachable!(),
        };
        let mut included = snapshot.map(|snapshot| self.snapshots[snapshot].version);
        let mut end = first;
        let mut delta_bytes = 0;
        while self.wants(end, included, until, purpose) {
            included = Some(self.deltas[end].version);
            delta_bytes += self.deltas[end].length;
            end += 1;
        }
        Selection {
            snapshot,
            deltas: first..end,
            included,
            delta_bytes,
        }
    }

    fn wants(&self, at: usize, included: Option<Version>, until: i64, purpose: Purpose) -> bool {
        self.deltas.get(at).is_some_and(|file| match purpose {
            Purpose::Read => included < Some(Version(until)),
            Purpose::Summary => file.version.0 <= until,
        })
    }
}

#[test]
fn selection_matches_a_file_by_file_walk() {
    (0..3_000).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let files = |count: u64| -> Vec<Placed> {
            let mut version = 0;
            (0..count)
                .map(|_| {
                    version += 1 + dice.below(9) as i64;
                    placed(version, dice.below(20) as i64)
                })
                .collect()
        };
        let (snapshots, deltas) = (files(1 + seed % 5), files(seed % 11));
        let walk = Walk {
            snapshots: &snapshots,
            deltas: &deltas,
        };
        let shelf = Shelf::new(&snapshots, &deltas);
        let until = snapshots[0].version.0 + dice.below(60) as i64;
        let since = Version(1 + dice.below(until as usize) as i64);
        for start in [
            Start::Snapshot,
            Start::Changes(since),
            Start::Cheapest(since),
        ] {
            for purpose in [Purpose::Read, Purpose::Summary] {
                assert_eq!(
                    shelf.select(start, Version(until), purpose).unwrap(),
                    walk.select(start, until, purpose),
                    "seed {seed}, {start:?} to {until} for {purpose:?}"
                );
            }
        }
    });
}
