mod dice;

use bytes::{Bytes, BytesMut};
use crustacean_core::tag::{Locality, Tag};
use crustacean_log_system::{
    placement::{Placement, Realm},
    policy::Policy,
    roster::{Attributes, Roster},
    satellite::{SatelliteTeams, TagCounts, Variety, Zones},
};
use dice::Dice;
use itertools::Itertools;

const ZONE: &[u8] = Attributes::ZONE;
const HALL: &[u8] = b"data_hall";

fn across(count: usize, attribute: &'static [u8]) -> Policy {
    Policy::across(count, attribute, Policy::One)
}

fn plain_policies() -> Vec<Policy> {
    vec![
        Policy::One,
        across(2, ZONE),
        across(3, ZONE),
        across(2, HALL),
        Policy::across(2, HALL, across(2, ZONE)),
        Policy::across(3, HALL, across(2, ZONE)),
    ]
}

fn combined_policies() -> Vec<Policy> {
    vec![
        Policy::All(vec![across(2, HALL), across(3, ZONE)]),
        Policy::All(vec![
            across(2, ZONE),
            Policy::across(2, HALL, across(2, ZONE)),
        ]),
        Policy::All(vec![
            across(1, ZONE),
            Policy::All(vec![across(2, HALL), Policy::One]),
        ]),
    ]
}

fn server(zone: usize, hall: usize) -> Attributes {
    let text = |text: String| Some(Bytes::from(text));
    [
        (Bytes::from_static(ZONE), text(format!("zone{zone}"))),
        (Bytes::from_static(HALL), text(format!("hall{hall}"))),
    ]
    .into_iter()
    .collect()
}

fn servers(dice: &mut Dice) -> Vec<Attributes> {
    let count = 1 + dice.below(14);
    let zones = 1 + dice.below(9);
    let halls = 1 + dice.below(4);
    (0..count)
        .map(|_| {
            let zone = dice.below(zones);
            server(zone, zone % halls)
        })
        .collect()
}

fn some_servers(count: usize, dice: &mut Dice) -> Vec<usize> {
    let odds = 1 + dice.below(5);
    (0..count).filter(|_| dice.below(odds) == 0).collect()
}

fn without(all: &[usize], left_out: usize) -> Vec<usize> {
    all.iter()
        .copied()
        .filter(|server| *server != left_out)
        .collect()
}

fn check_choice(policy: &Policy, dice: &mut Dice) -> Vec<usize> {
    let servers = servers(dice);
    let mut roster = Roster::new(policy.clone(), &servers);
    let everyone = (0..servers.len()).collect::<Vec<_>>();
    (0..6)
        .flat_map(|_| {
            let held = some_servers(servers.len(), dice);
            let missing = roster.missing(&held, &mut |limit| dice.below(limit));
            assert_eq!(
                missing.is_some(),
                roster.satisfied_by(&everyone),
                "{policy}"
            );
            let missing = missing.unwrap_or_default();
            let all = [held.clone(), missing.clone()].concat();
            assert!(all.iter().all_unique(), "{policy} repeats a server");
            assert_eq!(
                roster.satisfied_by(&all),
                roster.satisfied_by(&everyone),
                "{policy}"
            );
            if roster.satisfied_by(&held) {
                assert_eq!(missing, [], "{policy} was already satisfied");
            }
            missing
                .iter()
                .map(|added| usize::from(roster.satisfied_by(&without(&all, *added))))
                .collect::<Vec<_>>()
        })
        .collect()
}

#[test]
fn a_choice_satisfies_the_policy_and_adds_nothing_superfluous() {
    plain_policies().iter().for_each(|policy| {
        (0..300).for_each(|seed| {
            let superfluous = check_choice(policy, &mut Dice::seeded(seed));
            assert_eq!(superfluous.iter().sum::<usize>(), 0, "{policy} seed {seed}");
        });
    });
}

#[test]
fn a_combined_policy_is_satisfied_as_a_whole() {
    combined_policies().iter().for_each(|policy| {
        (0..300).for_each(|seed| {
            check_choice(policy, &mut Dice::seeded(seed));
        });
    });
}

#[test]
fn policies_survive_the_wire() {
    plain_policies()
        .into_iter()
        .chain(combined_policies())
        .for_each(|policy| {
            let mut encoded = BytesMut::new();
            policy.encode(&mut encoded);
            let encoded = encoded.freeze();
            let decoded = Policy::decode(&mut encoded.clone()).expect("well formed");
            assert_eq!(decoded.to_string(), policy.to_string());
            assert_eq!(decoded, policy);
            (0..encoded.len()).for_each(|length| {
                assert_eq!(Policy::decode(&mut encoded.slice(..length)), None);
            });
        });
}

#[test]
fn policies_are_described_as_foundationdb_does() {
    let nested = Policy::across(2, HALL, across(3, ZONE));
    assert_eq!(nested.to_string(), "data_hall^2 x zoneid^3 x 1");
    let both = Policy::All(vec![nested, Policy::One]);
    assert_eq!(both.to_string(), "((data_hall^2 x zoneid^3 x 1) & (1))");
}

#[test]
fn an_absent_attribute_is_a_place_of_its_own_only_when_it_is_listed() {
    let unset: Attributes = [(Bytes::from_static(ZONE), None)].into_iter().collect();
    let policy = across(2, ZONE);
    let listed = Roster::new(policy.clone(), &[unset.clone(), server(1, 1)]);
    assert!(listed.satisfied_by(&[0, 1]));
    let unlisted = Roster::new(policy, &[Attributes::default(), server(1, 1)]);
    assert!(!unlisted.satisfied_by(&[0, 1]));
}

fn tag(locality: Locality, id: usize) -> Tag {
    Tag {
        locality,
        id: id as u16,
    }
}

#[test]
fn a_mutation_reaches_the_preferred_server_of_every_tag_and_a_full_replica_set() {
    let region = Locality(0);
    (0..500).for_each(|seed| {
        let mut dice = Dice::seeded(seed);
        let servers: Vec<_> = (0..3 + dice.below(6)).map(|zone| server(zone, 0)).collect();
        let policy = across(3, ZONE);
        let roster = Roster::new(policy.clone(), &servers);
        let teams = SatelliteTeams::default();
        let mut placement = Placement::new(Realm::new(region, teams), policy, &servers);
        let tags: Vec<Tag> = (0..dice.below(4))
            .map(|_| {
                let locality = [region, Locality(1), Locality::LOG_ROUTER][dice.below(3)];
                tag(locality, dice.below(40))
            })
            .collect();
        let chosen = placement.servers_for(tags.iter().copied(), &mut |limit| dice.below(limit));
        assert!(roster.satisfied_by(&chosen));
        assert!(chosen.iter().all_unique());
        let foreign = tag(Locality(1), 0).locality;
        tags.iter()
            .filter(|tag| tag.locality != foreign)
            .for_each(|tag| assert!(chosen.contains(&placement.preferred(*tag))));
    });
}

#[test]
fn an_old_transaction_state_tag_keeps_the_home_version_five_gave_it() {
    let servers: Vec<_> = (0..4).map(|zone| server(zone, 0)).collect();
    let home = |count: usize| {
        let realm = Realm::new(Locality::SPECIAL, SatelliteTeams::default());
        Placement::new(realm, Policy::One, &servers[..count]).preferred(Tag::TRANSACTION_STATE)
    };
    assert_eq!([1, 2, 3, 4].map(home), [0, 1, 0, 3]);
}

#[test]
fn satellite_teams_spread_leadership_and_load_evenly() {
    (0..300).for_each(|seed| {
        let mut dice = Dice::seeded(seed);
        let servers: Vec<_> = (0..2 + dice.below(7)).map(|zone| server(zone, 0)).collect();
        let policy = across(2, ZONE);
        let counts = TagCounts {
            routers: dice.below(12),
            old_routers: dice.below(12),
            transaction_state: 1 + dice.below(12),
            old_transaction_state: dice.below(12),
        };
        let mut draw = |limit| dice.below(limit);
        let teams = SatelliteTeams::balanced(&policy, &servers, counts, &mut draw);
        let roster = Roster::new(policy, &servers);
        assert!(teams.iter().all(|team| roster.satisfied_by(team)));
        [teams.serving(servers.len()), teams.leading(servers.len())]
            .into_iter()
            .for_each(|spread| assert!(spread.most <= spread.least + 1, "seed {seed}"));
    });
}

#[test]
fn datacenters_are_counted_up_to_the_first_repeated_zone() {
    let servers = |places: &[(&'static str, &'static str)]| -> Vec<Attributes> {
        places
            .iter()
            .map(|(zone, datacenter)| {
                [
                    (Attributes::ZONE, *zone),
                    (Attributes::DATACENTER, *datacenter),
                ]
                .map(|(name, value)| (Bytes::from_static(name), Some(Bytes::from(value))))
                .into_iter()
                .collect()
            })
            .collect()
    };
    let variety = |places| {
        let Variety { zones, datacenters } = Variety::before_a_repeated_zone(&servers(places));
        (zones, datacenters)
    };
    assert_eq!(
        variety(&[("a", "1"), ("b", "2"), ("c", "2")]),
        (Zones::Distinct, 2)
    );
    assert_eq!(
        variety(&[("a", "1"), ("a", "2"), ("b", "3")]),
        (Zones::Repeated, 1)
    );
    assert_eq!(
        variety(&[("a", "1"), ("b", "2"), ("a", "3")]),
        (Zones::Repeated, 2)
    );
}

#[test]
fn a_satellite_stores_only_router_and_transaction_state_tags() {
    let servers: Vec<_> = (0..4).map(|zone| server(zone, 0)).collect();
    let teams: SatelliteTeams = [vec![3, 1], vec![0, 2], vec![1, 0]].into_iter().collect();
    let realm = Realm::new(Locality::SATELLITE, teams);
    let mut placement = Placement::new(realm, across(2, ZONE), &servers);
    let mut none = |_| panic!("satellites draw nothing");
    let stored = [
        tag(Locality(0), 1),
        tag(Locality::LOG_ROUTER, 1),
        tag(Locality::TRANSACTION_STATE, 0),
    ];
    assert_eq!(placement.servers_for(stored, &mut none), [0, 1, 2]);
    assert_eq!(placement.servers_for([tag(Locality(0), 1)], &mut none), []);
    assert_eq!(
        placement.servers_for([Tag::TRANSACTION_STATE], &mut none),
        [1, 3]
    );
    assert_eq!(placement.preferred(Tag::TRANSACTION_STATE), 3);
}
