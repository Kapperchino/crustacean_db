use crustacean_shard_teams::{
    fitness::{Ban, Calling, Case, Fate, Recovery, Rivalry, Verdict},
    tracker::Answer,
};

const SOUND: Case = Case {
    lagging: Answer::No,
    outranked: Answer::No,
    misplaced: Answer::No,
    misconfigured: Answer::No,
    ban: Ban::None,
    calling: Calling::Storage,
};

#[test]
fn the_first_of_the_worst_bans_decides() {
    let verdict = Verdict::worst_of(&[Ban::Wiggling, Ban::Excluded, Ban::None, Ban::Excluded]);
    assert_eq!((verdict.ban, verdict.address), (Ban::Excluded, 1));
    let clear = Verdict::worst_of(&[Ban::None; 4]);
    assert_eq!((clear.ban, clear.address), (Ban::None, 0));
}

#[test]
fn only_a_healthy_rival_with_no_fewer_shards_prevails() {
    assert_eq!(Rivalry::between(Answer::Yes, 3, 3), Rivalry::Prevailing);
    assert_eq!(Rivalry::between(Answer::Yes, 2, 3), Rivalry::Yielding);
    assert_eq!(Rivalry::between(Answer::No, 9, 3), Rivalry::Harmless);
}

#[test]
fn a_misconfigured_server_is_also_undesired_but_not_the_reverse() {
    let sound = SOUND.judge();
    assert_eq!(
        (sound.undesired, sound.misconfigured, sound.fate),
        (Answer::No, Answer::No, Fate::Stays)
    );
    let lagging = Case {
        lagging: Answer::Yes,
        ..SOUND
    };
    assert_eq!(
        (lagging.judge().undesired, lagging.judge().misconfigured),
        (Answer::Yes, Answer::No)
    );
    let misconfigured = Case {
        misconfigured: Answer::Yes,
        ..SOUND
    };
    assert_eq!(misconfigured.judge().undesired, Answer::Yes);
}

#[test]
fn bans_expel_or_wiggle_storage_servers_but_never_twins() {
    let judged = |ban, calling| {
        let fitness = Case {
            ban,
            calling,
            ..SOUND
        }
        .judge();
        assert_eq!([fitness.undesired, fitness.misconfigured], [Answer::Yes; 2]);
        fitness.fate
    };
    assert_eq!(judged(Ban::Wiggling, Calling::Storage), Fate::Wiggles);
    assert_eq!(judged(Ban::Failed, Calling::Storage), Fate::Expelled);
    assert_eq!(judged(Ban::Excluded, Calling::Storage), Fate::Stays);
    assert_eq!(judged(Ban::Wiggling, Calling::Twin), Fate::Stays);
    assert_eq!(judged(Ban::Failed, Calling::Twin), Fate::Stays);
}

#[test]
fn a_recovered_storage_server_wants_teams_when_short_or_after_a_failed_build() {
    let recovery = Recovery {
        was_unhealthy: Answer::Yes,
        unhealthy: Answer::No,
        calling: Calling::Storage,
        teams: 4,
        desired_teams: 5,
        last_build_failed: Answer::No,
    };
    assert_eq!(recovery.needs_teams(), Answer::Yes);
    let served = Recovery {
        teams: 5,
        ..recovery
    };
    assert_eq!(served.needs_teams(), Answer::No);
    let failed = Recovery {
        last_build_failed: Answer::Yes,
        ..served
    };
    assert_eq!(failed.needs_teams(), Answer::Yes);
    let steady = Recovery {
        was_unhealthy: Answer::No,
        ..recovery
    };
    assert_eq!(steady.needs_teams(), Answer::No);
    let twin = Recovery {
        calling: Calling::Twin,
        ..recovery
    };
    assert_eq!(twin.needs_teams(), Answer::No);
}
