mod bench;

use std::collections::BTreeSet;

use bench::Bench;
use bytes::Bytes;
use crustacean_shard_teams::{
    locality::{DATA_HALL, Locality, PROCESS, ZONE},
    placement::{Atlas, Entry},
    policy::Policy,
};

fn numbered(number: usize) -> Option<Bytes> {
    Some(Bytes::from(number.to_string()))
}

fn locality(process: usize, zone: usize, hall: usize) -> Locality {
    [
        (Bytes::from_static(PROCESS), numbered(process)),
        (Bytes::from_static(ZONE), numbered(zone)),
        (Bytes::from_static(DATA_HALL), numbered(hall)),
    ]
    .into_iter()
    .collect()
}

fn distinct(localities: &[Locality], entries: &[Entry], name: &[u8]) -> usize {
    entries
        .iter()
        .map(|Entry(index)| localities[*index].get(name))
        .collect::<BTreeSet<_>>()
        .len()
}

struct Town {
    localities: Vec<Locality>,
    atlas: Atlas,
}

fn town(bench: &Bench, processes: usize, zones: usize) -> Town {
    let localities: Vec<_> = (0..processes)
        .map(|process| {
            let zone = bench.below(zones);
            locality(process, zone, zone % 3)
        })
        .collect();
    let mut atlas = Atlas::default();
    localities.iter().enumerate().for_each(|(index, site)| {
        assert_eq!(atlas.add(site), Entry(index));
    });
    Town { localities, atlas }
}

#[test]
fn chooses_a_team_exactly_when_enough_zones_exist() {
    let policy = Policy::across(3, ZONE, Policy::One);
    (0..400).for_each(|seed| {
        let bench = Bench::seeded(seed);
        let Town {
            localities,
            mut atlas,
        } = town(&bench, 1 + bench.below(12), 6);
        let everyone: Vec<_> = (0..localities.len()).map(Entry).collect();
        let possible = distinct(&localities, &everyone, ZONE) >= 3;
        let forced = Entry(bench.below(localities.len()));
        let selected = atlas.select(&policy, &bench, &[forced]);
        assert_eq!(selected.is_some(), possible, "seed {seed}");
        if let Some(added) = selected {
            let team: Vec<_> = std::iter::once(forced).chain(added).collect();
            assert_eq!(team.len(), 3);
            assert_eq!(distinct(&localities, &team, ZONE), 3);
            assert!(atlas.satisfies(&policy, &bench, &team));
        }
    });
}

#[test]
fn a_nested_policy_covers_halls_and_zones() {
    let policy = Policy::across(2, DATA_HALL, Policy::across(2, ZONE, Policy::One));
    (0..200).for_each(|seed| {
        let bench = Bench::seeded(seed);
        let Town {
            localities,
            mut atlas,
        } = town(&bench, 24, 9);
        (0..4).for_each(|_| {
            if let Some(team) = atlas.select(&policy, &bench, &[]) {
                assert_eq!(team.len(), 4);
                assert_eq!(distinct(&localities, &team, ZONE), 4);
                assert_eq!(distinct(&localities, &team, DATA_HALL), 2);
                assert!(atlas.satisfies(&policy, &bench, &team));
                assert!(!atlas.satisfies(&policy, &bench, &team[1..]));
            }
        });
    });
}

#[test]
fn servers_without_the_attribute_never_count() {
    let policy = Policy::across(2, ZONE, Policy::One);
    let bench = Bench::seeded(1);
    let mut atlas = Atlas::default();
    let nameless = atlas.add(
        &[(Bytes::from_static(PROCESS), numbered(1))]
            .into_iter()
            .collect(),
    );
    let known = atlas.add(&locality(2, 1, 1));
    assert!(!atlas.satisfies(&policy, &bench, &[nameless, known]));
    assert_eq!(atlas.select(&policy, &bench, &[]), None);
}

#[test]
fn an_empty_team_satisfies_nothing() {
    let policy = Policy::across(1, ZONE, Policy::One);
    let bench = Bench::seeded(1);
    let mut atlas = Atlas::default();
    assert!(!atlas.satisfies(&policy, &bench, &[]));
    atlas.add(&locality(1, 1, 1));
    assert!(!atlas.satisfies(&policy, &bench, &[]));
    assert_eq!(atlas.select(&policy, &bench, &[]), Some(vec![Entry(0)]));
}

fn encoded(parts: &[&[u8]]) -> Bytes {
    Bytes::from(parts.concat())
}

#[test]
fn decodes_the_wire_form_of_a_policy() {
    let mut bytes = encoded(&[
        b"\x03\0\0\0And",
        b"\x02\0\0\0",
        b"\x06\0\0\0Across\x06\0\0\0zoneid\x02\0\0\0\x03\0\0\0One",
        b"\x06\0\0\0Across\x09\0\0\0data_hall\x03\0\0\0\x03\0\0\0One",
    ]);
    let policy = Policy::decode(&mut bytes).expect("the policy is well formed");
    let expected = Policy::All(vec![
        Policy::across(3, DATA_HALL, Policy::One),
        Policy::across(2, ZONE, Policy::One),
    ]);
    assert_eq!(policy, expected);
    assert!(bytes.is_empty());
    assert!(Policy::decode(&mut encoded(&[b"\x06\0\0\0Acr"])).is_err());
    assert!(Policy::decode(&mut encoded(&[b"\x04\0\0\0None"])).is_err());
}
