use bytes::Bytes;
use crustacean_shard_teams::{
    membership::{LaggingZones, Newcomer, Rank, TwinGoal},
    tracker::{Answer, Duty},
};

const TEAM: Newcomer = Newcomer {
    duty: Duty::Serving,
    fits_policy: Answer::Yes,
    large_teams: Answer::No,
    size: 3,
    usual_size: 3,
};

#[test]
fn only_a_fitting_team_of_the_right_size_is_usual() {
    let lenient = Newcomer {
        large_teams: Answer::Yes,
        ..TEAM
    };
    assert_eq!(TEAM.rank(), Rank::Usual);
    assert_eq!(Newcomer { size: 4, ..TEAM }.rank(), Rank::Bad);
    assert_eq!(Newcomer { size: 4, ..lenient }.rank(), Rank::Large);
    assert_eq!(Newcomer { size: 2, ..lenient }.rank(), Rank::Usual);
    assert_eq!(
        Newcomer {
            fits_policy: Answer::No,
            ..lenient
        }
        .rank(),
        Rank::Bad
    );
    assert_eq!(
        Newcomer {
            duty: Duty::Redundant,
            ..TEAM
        }
        .rank(),
        Rank::Bad
    );
}

#[test]
fn the_primary_region_takes_the_odd_twin() {
    let goal = |regions, is_primary| {
        TwinGoal {
            desired: 5,
            regions,
            is_primary,
        }
        .here()
    };
    assert_eq!(goal(1, Answer::No), 5);
    assert_eq!(goal(2, Answer::Yes), 3);
    assert_eq!(goal(2, Answer::No), 2);
}

#[test]
fn lagging_zones_count_once_until_their_last_server_catches_up() {
    let (first, second) = (Bytes::from("a"), Bytes::from("b"));
    let mut zones = LaggingZones::default();
    zones.add(first.clone());
    zones.add(first.clone());
    assert_eq!(zones.outnumber_a_team(1), Answer::No);
    zones.add(second.clone());
    assert_eq!(zones.outnumber_a_team(1), Answer::Yes);
    assert_eq!(zones.outnumber_a_team(3), Answer::No);
    zones.remove(&first);
    assert_eq!(zones.outnumber_a_team(2), Answer::Yes);
    zones.remove(&first);
    assert_eq!(zones.outnumber_a_team(2), Answer::No);
}
