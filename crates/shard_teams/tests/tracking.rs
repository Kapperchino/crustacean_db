use crustacean_shard_teams::tracker::{
    Answer, Counting, Duty, Holder, Priorities, Scene, Tally, Tracker, Trouble,
};

const PRIORITIES: Priorities = Priorities {
    healthy: 140,
    wiggling: 141,
    undesired: 150,
    redundant: 200,
    populate_region: 600,
    unhealthy: 700,
    two_left: 709,
    one_left: 800,
    failed: 805,
    none_left: 809,
};

const CALM: Scene = Scene {
    settled: Answer::Yes,
    none_healthy: Answer::No,
    condemned: Answer::No,
    fit: Answer::Yes,
};

const WIGGLE: [Trouble; 3] = [
    Trouble::Undesired,
    Trouble::Misconfigured,
    Trouble::Wiggling,
];

fn tracker(duty: Duty, counting: Counting) -> Tracker {
    Tracker::new(duty, counting, 3, Answer::No, Answer::No)
}

fn priority(duty: Duty, size: usize, troubles: &[Trouble]) -> i32 {
    PRIORITIES.of(duty, &Tally::of(size, troubles))
}

#[test]
fn fewer_replicas_raise_the_priority() {
    let failures = [Trouble::Failed; 4];
    let lost = |count: usize| priority(Duty::Serving, 4, &failures[..count]);
    assert_eq!([0, 1, 2, 3, 4].map(lost), [140, 700, 709, 800, 809]);
    assert_eq!(priority(Duty::Serving, 0, &[]), 600);
}

#[test]
fn wiggling_is_told_apart_from_other_trouble() {
    let mixed = [&WIGGLE[..], &[Trouble::Undesired]].concat();
    assert_eq!(priority(Duty::Serving, 3, &WIGGLE), 141);
    assert_eq!(priority(Duty::Serving, 3, &mixed), 700);
    assert_eq!(priority(Duty::Serving, 3, &[Trouble::Undesired]), 150);
    assert_eq!(priority(Duty::Discarded, 3, &WIGGLE), 700);
    assert_eq!(priority(Duty::Redundant, 3, &[]), 200);
}

#[test]
fn a_counted_team_joins_once_and_then_steps() {
    let mut tracker = tracker(Duty::Serving, Counting::Awaited);
    let failed = Tally::of(3, &[Trouble::Failed]);
    let whole = Tally::of(3, &[]);
    let first = tracker.observe(whole, CALM, &PRIORITIES);
    assert_eq!(first.joined_healthy, Answer::Yes);
    assert_eq!(first.changed, Answer::No);
    let second = tracker.observe(failed, CALM, &PRIORITIES);
    assert_eq!([second.healthy_step, second.optimal_step], [-1, -1]);
    assert_eq!(second.joined_healthy, Answer::No);
    let third = tracker.observe(whole, CALM, &PRIORITIES);
    assert_eq!([third.healthy_step, third.optimal_step], [1, 1]);
}

#[test]
fn an_unhealthy_team_is_rechecked_when_others_recover() {
    let mut tracker = tracker(Duty::Serving, Counting::Awaited);
    let failed = Tally::of(3, &[Trouble::Failed]);
    let gone = Scene {
        none_healthy: Answer::Yes,
        ..CALM
    };
    let mut changes = |scene| tracker.observe(failed, scene, &PRIORITIES).changed;
    assert_eq!(changes(gone), Answer::Yes);
    assert_eq!(changes(gone), Answer::No);
    assert_eq!(changes(CALM), Answer::Yes);
    assert_eq!(changes(CALM), Answer::No);
}

#[test]
fn discarded_teams_are_never_healthy_nor_counted() {
    let mut tracker = tracker(Duty::Discarded, Counting::Ignored);
    let seen = tracker.observe(Tally::of(3, &[]), CALM, &PRIORITIES);
    assert_eq!(seen.healthy, Answer::No);
    assert_eq!(seen.joined_healthy, Answer::No);
    assert_eq!(seen.changed, Answer::Yes);
}

#[test]
fn a_shard_takes_the_priority_of_its_worst_holder() {
    let holders = [Holder::Team(140), Holder::Untracked, Holder::Departed];
    let of = |own, condemned, duty| PRIORITIES.of_shard(own, condemned, &holders, duty);
    assert_eq!(of(150, Answer::No, Duty::Serving), 700);
    assert_eq!(of(150, Answer::No, Duty::Redundant), 200);
    assert_eq!(of(150, Answer::Yes, Duty::Serving), 805);
    assert_eq!(of(809, Answer::No, Duty::Serving), 809);
    let nobody = PRIORITIES.of_shard(140, Answer::No, &[Holder::Nobody], Duty::Serving);
    assert_eq!(nobody, 600);
}
