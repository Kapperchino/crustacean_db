use std::rc::Rc;

use bytes::Bytes;
use crustacean_shard_teams::{
    condition::Condition,
    figures::{Figures, Metrics},
    locality::Locality,
    policy::Policy,
    roster::{Configuration, Goals, MachineTeamGoal, Pause, Roster, ServerId, Standing},
    tracker::Holder,
    upkeep::{Balance, Caution, Need, Room, Strain, Tolerance, Upkeep},
};

const TOLERANCE: Tolerance = Tolerance {
    relocations: 10,
    stuck: 50,
};

const CALM: Strain = Strain {
    relocations: 0,
    healthy_teams: 20,
    stuck: 0,
    teams: 20,
};

fn id(number: u64) -> ServerId {
    ServerId {
        high: number,
        low: 0,
    }
}

fn goals() -> Goals {
    Goals {
        policy: Policy::One,
        team_size: 3,
        desired_per_server: 5,
        most_per_server: 25,
        machine_teams: MachineTeamGoal::AsManyAsServerTeams,
        needed: [Bytes::from_static(b"zoneid")].into(),
        attempts: 10,
        overlap_penalty: 10,
        extra_when_stuck: 10,
    }
}

fn roster(loads: &[i64]) -> Roster {
    let mut roster = Roster::default();
    for (index, load) in loads.iter().enumerate() {
        let zone = Some(Bytes::from(index.to_string()));
        let id = id(index as u64 + 1);
        roster.admit(
            id,
            [(Bytes::from_static(b"zoneid"), zone)]
                .into_iter()
                .collect(),
        );
        roster.assess(id, Standing::Healthy);
        let metrics = Metrics {
            load: *load,
            available: 50 + *load,
            capacity: 100,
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

fn raise(roster: &mut Roster, key: u64, members: [u64; 3], standing: Standing) -> Rc<Condition> {
    let condition = Rc::new(Condition::healthy(140));
    condition.assess(standing);
    roster.raise_team(key.into(), members.map(id).to_vec(), condition.clone());
    condition
}

#[test]
fn a_plan_counts_only_rightly_configured_teams() {
    let mut roster = roster(&[1; 5]);
    raise(&mut roster, 1, [1, 2, 3], Standing::Healthy);
    raise(&mut roster, 2, [2, 3, 4], Standing::Unhealthy);
    let third = raise(&mut roster, 3, [3, 4, 5], Standing::Unhealthy);
    third.configure(Configuration::Wrong);
    third.prioritize(141);
    roster.assess(id(5), Standing::Unhealthy);
    let plan = Upkeep(&roster).plan(&goals(), 10, 141);
    assert_eq!([plan.healthy_servers, plan.zones], [4, 4]);
    assert_eq!([plan.desired, plan.most, plan.wanted], [20, 100, 19]);
    let teams = [plan.healthy_teams, plan.usable_teams, plan.wiggling_teams];
    assert_eq!(teams, [1, 2, 1]);
}

#[test]
fn relief_is_given_only_when_every_team_is_unhealthy() {
    let mut roster = roster(&[1; 5]);
    let tight = Goals {
        most_per_server: 0,
        ..goals()
    };
    let only = raise(&mut roster, 1, [1, 2, 3], Standing::Unhealthy);
    let plan = |roster: &Roster, relief| Upkeep(roster).plan(&tight, relief, 141);
    let relieved = plan(&roster, 10);
    assert_eq!((relieved.need, relieved.wanted), (Need::Relief, 10));
    let withheld = plan(&roster, 0);
    assert_eq!((withheld.need, withheld.wanted), (Need::Usual, 0));
    only.assess(Standing::Healthy);
    assert_eq!(plan(&roster, 10).need, Need::Usual);
}

#[test]
fn excluding_too_many_members_exposes_a_team() {
    let mut roster = roster(&[1; 5]);
    raise(&mut roster, 1, [1, 2, 3], Standing::Healthy);
    raise(&mut roster, 2, [3, 4, 5], Standing::Healthy);
    let exposed = |excluded: &[u64], replicas| {
        let excluded: Vec<_> = excluded.iter().copied().map(id).collect();
        Upkeep(&roster).first_exposed(&excluded, replicas)
    };
    assert_eq!(exposed(&[1, 2], 1), None);
    assert_eq!(exposed(&[3, 4, 5], 1), Some(1));
    assert_eq!(exposed(&[1, 2], 2), Some(0));
}

#[test]
fn balance_ignores_small_clusters_and_counts_light_servers() {
    let uneven = roster(&[10, 100, 100, 100]);
    let Balance::Loaded(loads) = Upkeep(&uneven).balance(1, 0.7) else {
        panic!("the cluster holds data");
    };
    assert_eq!((loads.servers, loads.light), (4, 1));
    assert_eq!((loads.least, loads.average), (10.0, 77.5));
    let idle = Upkeep(&uneven).balance(1000, 0.7);
    assert!(matches!(idle, Balance::Idle(_)));
    let empty = Upkeep(&roster(&[0, 0])).balance(0, 0.7);
    assert!(matches!(empty, Balance::Idle(_)));
}

#[test]
fn an_unhealthy_or_unmeasured_server_hides_the_balance() {
    let mut roster = roster(&[10, 20, 30]);
    assert_eq!(Upkeep(&roster).room(0.5), Room::Everywhere);
    assert_eq!(Upkeep(&roster).room(0.65), Room::Lacking(id(1)));
    roster.measure(id(3), Figures::default());
    let balance = Upkeep(&roster).balance(1, 0.7);
    assert_eq!(balance, Balance::Unmeasured(id(3)));
    roster.assess(id(2), Standing::Unhealthy);
    assert_eq!(Upkeep(&roster).room(0.5), Room::Unmeasured(id(2)));
}

#[test]
fn holders_are_found_by_their_exact_members() {
    let mut roster = roster(&[1; 4]);
    raise(&mut roster, 1, [1, 2, 3], Standing::Healthy);
    let holder = |members: &[u64]| {
        let members: Vec<_> = members.iter().copied().map(id).collect();
        roster.holder(&members)
    };
    assert_eq!(holder(&[]), Holder::Nobody);
    assert_eq!(holder(&[9, 1, 2]), Holder::Departed);
    assert_eq!(holder(&[1, 2, 4]), Holder::Untracked);
    assert_eq!(holder(&[1, 2, 3]), Holder::Team(140));
}

#[test]
fn pausing_for_scarce_teams_raises_the_reserve_once() {
    let mut caution = Caution {
        reserve: 0,
        penalty: 1,
    };
    let scarce = Strain {
        healthy_teams: 0,
        ..CALM
    };
    let busy = Strain {
        relocations: 10,
        ..CALM
    };
    let judged = caution.judge(CALM, TOLERANCE, Pause::Paused);
    assert_eq!(judged, Pause::Running);
    let judged = caution.judge(busy, TOLERANCE, Pause::Running);
    assert_eq!((judged, caution.reserve), (Pause::Paused, 0));
    let judged = caution.judge(scarce, TOLERANCE, Pause::Running);
    assert_eq!(judged, Pause::Paused);
    assert_eq!((caution.reserve, caution.penalty), (1, 2));
    caution.judge(scarce, TOLERANCE, Pause::Paused);
    assert_eq!((caution.reserve, caution.penalty), (1, 2));
}

#[test]
fn a_locality_without_a_zone_counts_as_one_place() {
    let mut roster = Roster::default();
    for number in 1..4 {
        roster.admit(id(number), Locality::default());
        roster.assess(id(number), Standing::Healthy);
    }
    assert_eq!(Upkeep(&roster).plan(&goals(), 0, 141).zones, 1);
}
