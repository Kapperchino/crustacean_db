use crustacean_blob::{
    horizon::{Advance, Horizon, Retention},
    reading::{Catchup, Frontier, Source, Wait, buffered},
};
use crustacean_core::version::Version;

use crate::granule::Dice;

fn frontier(streamed: i64, delta: [i64; 2], snapshot: [i64; 2]) -> Frontier {
    Frontier {
        streamed: Version(streamed),
        pending_delta: Version(delta[0]),
        durable_delta: Version(delta[1]),
        pending_snapshot: Version(snapshot[0]),
        durable_snapshot: Version(snapshot[1]),
    }
}

fn later(dice: &Dice, version: Version, spread: usize) -> Version {
    Version(version.0 + dice.below(spread) as i64)
}

fn progress(dice: &Dice, at: &mut Frontier) {
    at.streamed = later(dice, at.streamed, 20);
    at.pending_delta = later(dice, at.pending_delta, 12).min(at.streamed);
    at.pending_snapshot = later(dice, at.pending_snapshot, 6).min(at.pending_delta);
    at.durable_delta = later(dice, at.durable_delta, 8).min(at.pending_delta);
    at.durable_snapshot = later(dice, at.durable_snapshot, 4).min(at.pending_snapshot);
}

fn deliver(at: &mut Frontier, wait: Wait) {
    match wait {
        Wait::Nothing => {}
        Wait::Stream(version) => at.streamed = at.streamed.max(version),
        Wait::Delta(version) => at.durable_delta = at.durable_delta.max(version),
        Wait::Snapshot(version) => at.durable_snapshot = at.durable_snapshot.max(version),
    }
}

#[test]
fn a_finished_wait_leaves_no_gap_between_files_and_memory() {
    let dice = Dice::seeded(17);
    for _ in 0..20_000 {
        let mut at = frontier(100, [100, 100], [100, 100]);
        (0..dice.below(4)).for_each(|_| progress(&dice, &mut at));
        let read = Version(90 + dice.below(70) as i64);
        let mut catchup = Catchup::new(read);
        let mut wait = catchup.next(&at);
        while wait != Wait::Nothing {
            deliver(&mut at, wait);
            (0..dice.below(3)).for_each(|_| progress(&dice, &mut at));
            wait = catchup.next(&at);
        }
        assert!(read <= at.streamed);
        assert!(read <= at.durable_delta || at.durable_delta == at.pending_delta);
    }
}

#[test]
fn a_read_waits_for_the_stream_then_its_files() {
    let mut catchup = Catchup::new(Version(50));
    assert_eq!(
        catchup.next(&frontier(40, [30, 20], [20, 10])),
        Wait::Stream(Version(50))
    );
    assert_eq!(
        catchup.next(&frontier(55, [45, 20], [30, 10])),
        Wait::Delta(Version(45))
    );
    assert_eq!(
        catchup.next(&frontier(70, [60, 45], [30, 10])),
        Wait::Snapshot(Version(30))
    );
    assert_eq!(
        catchup.next(&frontier(70, [60, 45], [30, 30])),
        Wait::Delta(Version(50))
    );
    assert_eq!(
        catchup.next(&frontier(70, [60, 60], [30, 30])),
        Wait::Nothing
    );
}

#[test]
fn old_reads_go_to_history_and_purged_reads_fail() {
    let source = |read, since, first| Source::new(Version(read), Version(since), Version(first));
    assert_eq!(source(5, 10, 10), Source::Past);
    assert_eq!(source(10, 10, 12), Source::Purged);
    assert_eq!(source(12, 10, 12), Source::Active);
}

#[test]
fn memory_serves_both_ends_inclusively() {
    let held = [3, 5, 5, 8, 11].map(Version);
    let within = |since, until| buffered(&held, |at| *at, Version(since), Version(until));
    assert_eq!(within(0, 100), 0..5);
    assert_eq!(within(5, 8), 1..4);
    assert_eq!(within(6, 7), 3..3);
    assert_eq!(within(12, 100), 5..5);
    assert_eq!(within(9, 2), 4..4);
}

#[test]
fn the_nearest_later_read_version_bounds_a_commit() {
    let mut horizon = Horizon::new(Retention {
        granularity: 10,
        most: 3,
    });
    let covering = |horizon: &Horizon, version| horizon.covering(Version(version)).map(|at| at.0);
    assert_eq!(covering(&horizon, 1), None);
    let noted = [100, 105, 95, 110, 130, 150, 157]
        .map(|read| horizon.note(Version(read)))
        .map(|advance| advance == Advance::Newer);
    assert_eq!(noted, [true, true, false, true, true, true, true]);
    assert_eq!(covering(&horizon, 90), Some(110));
    assert_eq!(covering(&horizon, 111), Some(130));
    assert_eq!(covering(&horizon, 150), Some(150));
    assert_eq!(covering(&horizon, 151), Some(157));
    assert_eq!(covering(&horizon, 158), None);
}
