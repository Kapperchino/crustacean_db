#[allow(dead_code)]
mod town;

use crustacean_commit_proxy::{
    rejoin::{FormerTag, Rejoin, Residence, first_free},
    server::{listing_key, tag_key},
    world::StateStore,
};
use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use fastrand::Rng;
use town::{Town, server, tag_value, versioned};

const HERE: &[u8] = b"\xff/tagLocalityList/here";
const THERE: &[u8] = b"\xff/tagLocalityList/there";

fn at(locality: Locality, id: u16) -> Tag {
    Tag { locality, id }
}

fn town_with(tag: Tag) -> Town {
    let town = Town::default();
    town.set(&listing_key(server(1)), b"listing");
    town.set(&tag_key(server(1)), &tag_value(tag));
    town
}

fn history_key(number: u16, version: i64) -> Vec<u8> {
    [
        b"\xff/serverTagHistory/".as_slice(),
        &server(number).encoded(),
        &version.to_be_bytes(),
        &[0, 0],
    ]
    .concat()
}

fn residence(town: &Town, datacenter: &[u8]) -> Residence {
    let rejoin = Rejoin::of(town, server(1), datacenter).expect("the server is listed");
    rejoin.residence
}

fn expected_free(used: &[u16]) -> u16 {
    let mut used = used.to_vec();
    used.sort();
    let mut candidate = 0;
    while used.last().is_some_and(|last| candidate <= *last)
        && candidate >= used[usize::from(candidate)]
    {
        candidate += 1;
    }
    candidate
}

#[test]
fn an_unlisted_server_is_turned_away() {
    assert_eq!(Rejoin::of(&Town::default(), server(1), HERE), None);
}

#[test]
fn history_starts_with_the_newest_tag() {
    let town = town_with(at(Locality(0), 3));
    town.set(&history_key(1, 10), &tag_value(at(Locality(0), 1)));
    town.set(&history_key(1, 20), &tag_value(at(Locality(0), 2)));
    town.set(&history_key(2, 15), &tag_value(at(Locality(0), 9)));
    let rejoin = Rejoin::of(&town, server(1), HERE).expect("the server is listed");
    let former = |until, id| FormerTag {
        until: Version(until),
        tag: at(Locality(0), id),
    };
    assert_eq!(rejoin.tag, at(Locality(0), 3));
    assert_eq!(rejoin.history, [former(20, 2), former(10, 1)]);
}

#[test]
fn a_server_keeps_or_receives_a_tag_for_its_datacenter() {
    let town = town_with(at(Locality(0), 3));
    assert_eq!(residence(&town, HERE), Residence::Unlisted);
    town.set(HERE, &versioned(&[&[0]]));
    town.set(THERE, &versioned(&[&[1]]));
    assert_eq!(residence(&town, HERE), Residence::Settled);
    assert_eq!(residence(&town, THERE), Residence::Moved(Locality(1)));

    let old = town_with(at(Locality::UPGRADED, 3));
    assert_eq!(
        residence(&old, HERE),
        Residence::Founding(at(Locality(0), 0))
    );
    old.set(THERE, &versioned(&[&[4]]));
    assert_eq!(
        residence(&old, HERE),
        Residence::Founding(at(Locality(5), 0))
    );
    old.set(&tag_key(server(2)), &tag_value(at(Locality(4), 0)));
    old.set(&history_key(3, 7), &tag_value(at(Locality(4), 1)));
    old.set(&tag_key(server(4)), &tag_value(at(Locality(3), 2)));
    assert_eq!(
        residence(&old, THERE),
        Residence::Upgraded(at(Locality(4), 2))
    );
}

#[test]
fn the_search_for_a_free_tag_matches_the_original() {
    assert_eq!(first_free(vec![]), 0);
    assert_eq!(first_free(vec![0, 0, 5]), 2);
    for seed in 0..2000 {
        let mut rng = Rng::with_seed(seed);
        let used: Vec<u16> = (0..rng.usize(..12)).map(|_| rng.u16(..12)).collect();
        assert_eq!(first_free(used.clone()), expected_free(&used));
    }
}
