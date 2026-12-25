use crustacean_blob::{
    evaluation::Stamp,
    fence::{Activity, Change, Claim, Extent, Holding, Lock, Outcome, Request, Resumption},
    inheritance::{Heir, Stage, Step},
    lineage::GranuleId,
    opening::{Bid, ChangeFeed, Files, Lease, Mode, Opening},
};
use crustacean_core::{error::ErrorCode, version::Version};

const fn stamp(epoch: i64, seqno: i64) -> Stamp {
    Stamp { epoch, seqno }
}

const fn holding(epoch: i64, seqno: i64, activity: Activity) -> Holding {
    Holding {
        stamp: stamp(epoch, seqno),
        activity,
    }
}

const fn id(value: u64) -> GranuleId {
    GranuleId([value, 0])
}

fn heirs(stages: &[Stage]) -> Vec<Heir> {
    stages
        .iter()
        .zip(0..)
        .map(|(stage, index)| Heir {
            id: id(index),
            stage: *stage,
        })
        .collect()
}

#[test]
fn an_epoch_outranks_every_sequence_number_before_it() {
    let held = [holding(1, 90, Activity::Serving)];
    let change = Change::new(&held, Request::Assign, stamp(2, 1));
    assert_eq!(
        change,
        Change {
            cancelled: vec![0],
            outcome: Outcome::Applied,
        }
    );
}

#[test]
fn an_older_assignment_leaves_newer_ranges_in_place() {
    let held = [
        holding(1, 3, Activity::Serving),
        holding(1, 9, Activity::Idle),
        holding(1, 2, Activity::Idle),
        holding(1, 8, Activity::Serving),
    ];
    let change = Change::new(&held, Request::Assign, stamp(1, 5));
    assert_eq!(
        change,
        Change {
            cancelled: vec![0],
            outcome: Outcome::Outranked(vec![1, 3]),
        }
    );
}

#[test]
fn a_repeated_assignment_only_touches_what_came_before_it() {
    let held = [
        holding(1, 3, Activity::Serving),
        holding(1, 5, Activity::Serving),
        holding(1, 4, Activity::Serving),
    ];
    let change = Change::new(&held, Request::Assign, stamp(1, 5));
    assert_eq!(
        change,
        Change {
            cancelled: vec![0],
            outcome: Outcome::Repeated(1),
        }
    );
}

#[test]
fn a_worker_may_reopen_its_own_assignment() {
    let held = [holding(1, 5, Activity::Serving)];
    let change = Change::new(&held, Request::Reassign, stamp(1, 5));
    assert_eq!(
        change,
        Change {
            cancelled: vec![0],
            outcome: Outcome::Applied,
        }
    );
}

#[test]
fn only_the_serving_range_can_be_resumed() {
    let serving = holding(2, 5, Activity::Serving);
    let resume = |extent, stamp| serving.resume(extent, stamp);
    assert_eq!(resume(Extent::Same, stamp(2, 6)), Resumption::Renewed);
    assert_eq!(resume(Extent::Same, stamp(2, 5)), Resumption::Repeated);
    assert_eq!(resume(Extent::Same, stamp(1, 9)), Resumption::Refused);
    assert_eq!(resume(Extent::Different, stamp(2, 6)), Resumption::Refused);
    assert_eq!(
        holding(2, 5, Activity::Idle).resume(Extent::Same, stamp(2, 6)),
        Resumption::Refused
    );
}

#[test]
fn the_parent_feed_stops_once_and_is_retired_last() {
    let mut family = heirs(&[Stage::Initialized; 3]);
    let mut steps = Vec::new();
    for (index, next) in [
        (1, Stage::Assigned),
        (0, Stage::Assigned),
        (1, Stage::Done),
        (2, Stage::Assigned),
        (0, Stage::Done),
        (2, Stage::Done),
    ] {
        steps.push(Step::new(&family, id(index), next));
        family[index as usize].stage = next;
    }
    assert_eq!(
        steps,
        [
            Ok(Step::Advance),
            Ok(Step::Advance),
            Ok(Step::Advance),
            Ok(Step::StopParent),
            Ok(Step::Advance),
            Ok(Step::RetireParent),
        ]
    );
}

#[test]
fn late_and_unknown_steps_are_told_apart() {
    let family = heirs(&[Stage::Done, Stage::Assigned]);
    let step = |family: &[Heir], heir, next| Step::new(family, id(heir), next);
    assert_eq!(step(&family, 0, Stage::Assigned), Ok(Step::Stale));
    assert_eq!(step(&family, 1, Stage::Assigned), Ok(Step::Stale));
    assert_eq!(step(&[], 1, Stage::Done), Ok(Step::Settled));
    assert_eq!(
        step(&[], 1, Stage::Assigned),
        Err(ErrorCode::INTERNAL_ERROR)
    );
    assert_eq!(
        step(&family, 7, Stage::Done),
        Err(ErrorCode::INTERNAL_ERROR)
    );
}

#[test]
fn a_lock_only_moves_forward() {
    assert_eq!(Claim::new(stamp(2, 1), stamp(1, 9)), Claim::Granted);
    assert_eq!(Claim::new(stamp(2, 1), stamp(2, 1)), Claim::Granted);
    assert_eq!(Claim::new(stamp(1, 9), stamp(2, 1)), Claim::Refused);
    assert_eq!(Lock::new(stamp(2, 1), stamp(2, 1)), Ok(Lock::Held));
    assert_eq!(Lock::new(stamp(2, 1), stamp(3, 0)), Ok(Lock::Lost));
    assert_eq!(
        Lock::new(stamp(2, 1), stamp(1, 9)),
        Err(ErrorCode::INTERNAL_ERROR)
    );
}

const fn bid(epoch: i64, seqno: i64, mode: Mode) -> Bid {
    Bid {
        stamp: stamp(epoch, seqno),
        unused: id(9),
        mode,
    }
}

const fn lease(epoch: i64, seqno: i64, granule: u64) -> Lease {
    Lease {
        stamp: stamp(epoch, seqno),
        granule: id(granule),
    }
}

const fn opening(granule: u64, change_feed: ChangeFeed, files: Files) -> Opening {
    Opening {
        granule: id(granule),
        change_feed,
        files,
    }
}

#[test]
fn a_new_granule_takes_its_recorded_name_and_starts_a_feed() {
    let serving = bid(1, 1, Mode::Serving);
    let first = |recorded| Opening::new(&serving, None, recorded);
    let fresh = |granule| Ok(opening(granule, ChangeFeed::Created, Files::Unneeded));
    assert_eq!(first(None), fresh(9));
    assert_eq!(first(Some(id(4))), fresh(4));
    assert_eq!(
        Opening::new(&bid(1, 1, Mode::Restoring), None, Some(id(4))),
        Ok(opening(4, ChangeFeed::Kept, Files::Existing))
    );
}

#[test]
fn a_held_granule_passes_only_to_a_later_owner() {
    let held = lease(2, 5, 4);
    let take =
        |epoch, seqno| Opening::new(&bid(epoch, seqno, Mode::Serving), Some(&held), Some(id(4)));
    let resumed = Ok(opening(4, ChangeFeed::Kept, Files::Existing));
    assert_eq!(take(2, 6), resumed);
    assert_eq!(take(2, 5), resumed);
    assert_eq!(take(3, 1), resumed);
    assert_eq!(take(2, 4), Err(ErrorCode::GRANULE_ASSIGNMENT_CONFLICT));
    assert_eq!(take(1, 9), Err(ErrorCode::GRANULE_ASSIGNMENT_CONFLICT));
    assert_eq!(
        Opening::new(&bid(2, 6, Mode::Serving), Some(&held), None),
        Ok(opening(4, ChangeFeed::Kept, Files::Vacant))
    );
}

#[test]
fn a_range_merged_and_split_again_is_a_new_granule() {
    let merged = lease(2, i64::MAX, 4);
    let take = |epoch, held| Opening::new(&bid(epoch, 1, Mode::Serving), Some(held), Some(id(7)));
    let reopened = Ok(opening(7, ChangeFeed::Created, Files::Vacant));
    assert_eq!(take(2, &merged), reopened);
    assert_eq!(take(3, &merged), reopened);
    assert_eq!(
        take(1, &merged),
        Err(ErrorCode::GRANULE_ASSIGNMENT_CONFLICT)
    );
    assert_eq!(take(3, &lease(2, 5, 4)), Err(ErrorCode::INTERNAL_ERROR));
}

#[test]
fn a_granule_resumes_after_its_last_file() {
    let durable = |files, snapshot: Option<i64>, delta: Option<i64>| {
        Opening::durable(files, snapshot.map(Version), delta.map(Version))
            .map(|version| version.map(|version| version.0))
    };
    assert_eq!(durable(Files::Existing, Some(5), Some(9)), Ok(Some(9)));
    assert_eq!(durable(Files::Existing, Some(5), None), Ok(Some(5)));
    assert_eq!(durable(Files::Existing, None, None), Ok(None));
    assert_eq!(durable(Files::Unneeded, None, None), Ok(None));
    assert_eq!(
        durable(Files::Existing, None, Some(9)),
        Err(ErrorCode::INTERNAL_ERROR)
    );
    assert_eq!(
        durable(Files::Vacant, Some(5), None),
        Err(ErrorCode::INTERNAL_ERROR)
    );
}

#[test]
fn unrecognized_stages_count_as_neither_started_nor_done() {
    let stage = |stored| Stage::new(stored);
    assert_eq!(stage(0), Err(ErrorCode::INTERNAL_ERROR));
    assert_eq!(
        [1, 2, 3, 4, u32::MAX].map(stage),
        [
            Ok(Stage::Initialized),
            Ok(Stage::Assigned),
            Ok(Stage::Done),
            Ok(Stage::Unrecognized),
            Ok(Stage::Unrecognized),
        ]
    );
    let family = heirs(&[Stage::Unrecognized, Stage::Assigned, Stage::Initialized]);
    let step = |heir, next| Step::new(&family, id(heir), next);
    assert_eq!(step(0, Stage::Done), Ok(Step::Stale));
    assert_eq!(step(1, Stage::Done), Ok(Step::Advance));
    assert_eq!(step(2, Stage::Assigned), Ok(Step::StopParent));
}
