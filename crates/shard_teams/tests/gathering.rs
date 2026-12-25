mod bench;

use std::collections::BTreeSet;

use bench::Bench;
use bytes::Bytes;
use crustacean_shard_teams::{
    figures::{Figures, Metrics},
    gathering::{Gatherer, Gathering, LargeTeam, Limits, Placement},
    policy::Policy,
    roster::{Goals, MachineTeamGoal, Roster, ServerId, Standing},
};

const ZONE: Bytes = Bytes::from_static(b"zoneid");

fn id(number: usize) -> ServerId {
    ServerId {
        high: number as u64,
        low: 0,
    }
}

fn goals() -> Goals {
    Goals {
        policy: Policy::across(3, b"zoneid", Policy::One),
        team_size: 3,
        desired_per_server: 5,
        most_per_server: 25,
        machine_teams: MachineTeamGoal::AsManyAsServerTeams,
        needed: [ZONE].into(),
        attempts: 10,
        overlap_penalty: 10,
        extra_when_stuck: 10,
    }
}

fn roster(zones: &[usize]) -> Roster {
    let mut roster = Roster::default();
    for (index, zone) in zones.iter().enumerate() {
        let id = id(index + 1);
        let zone = Some(Bytes::from(zone.to_string()));
        roster.admit(id, [(ZONE, zone)].into_iter().collect());
        roster.assess(id, Standing::Healthy);
        let metrics = Metrics {
            load: index as i64,
            ..Metrics::default()
        };
        let figures = Figures {
            metrics: Some(metrics),
            ..Figures::default()
        };
        roster.measure(id, figures);
    }
    roster
}

fn gather(roster: &mut Roster, team_size: usize, teams: &[LargeTeam]) -> Gathering {
    let mut gatherer = Gatherer {
        roster,
        goals: &goals(),
        host: &Bench::seeded(3),
    };
    gatherer.gather(
        Limits {
            team_size,
            shards: 100,
        },
        teams,
    )
}

fn large(servers: [usize; 4], standing: Standing, shards: usize) -> LargeTeam {
    LargeTeam {
        servers: servers.map(id).to_vec(),
        standing,
        shards,
    }
}

fn members(numbers: &[usize]) -> Gathering {
    Gathering::Gathered(numbers.iter().copied().map(id).collect())
}

#[test]
fn the_least_loaded_servers_are_gathered() {
    let gathered = gather(&mut roster(&[1, 2, 3, 4, 5, 6]), 4, &[]);
    assert_eq!(gathered, members(&[1, 2, 3, 4]));
}

#[test]
fn servers_of_busy_large_teams_come_last() {
    let mut roster = roster(&[1, 2, 3, 4, 5, 6]);
    let healthy = large([1, 2, 3, 4], Standing::Healthy, 5);
    let unhealthy = large([3, 4, 5, 6], Standing::Unhealthy, 5);
    let gathered = gather(&mut roster, 4, &[healthy, unhealthy]);
    assert_eq!(gathered, members(&[1, 2, 5, 6]));
}

#[test]
fn too_many_shards_stop_the_gathering() {
    let crowd = large([1, 2, 3, 4], Standing::Healthy, 100);
    let gathered = gather(&mut roster(&[1, 2, 3, 4]), 4, &[crowd]);
    assert_eq!(gathered, Gathering::Crowded(100));
}

#[test]
fn too_few_healthy_servers_are_reported() {
    let gathered = gather(&mut roster(&[1, 2, 3]), 4, &[]);
    let few = |servers, placement| Gathering::TooFew { servers, placement };
    assert_eq!(gathered, few(3, Placement::Satisfied));
    let gathered = gather(&mut roster(&[1, 1, 2, 2]), 4, &[]);
    assert_eq!(gathered, few(4, Placement::Violated));
}

#[test]
fn a_crowded_zone_still_yields_three_zones() {
    let zones = [1, 1, 1, 1, 2, 3, 4];
    let mut roster = roster(&zones);
    let Gathering::Gathered(servers) = gather(&mut roster, 4, &[]) else {
        panic!("three zones are available");
    };
    let zone = |server: &ServerId| zones[server.high as usize - 1];
    let covered: BTreeSet<_> = servers.iter().map(zone).collect();
    assert_eq!(servers.len(), 4);
    assert!(covered.len() >= 3);
}
