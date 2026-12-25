mod dice;

use crustacean_core::version::Version;
use crustacean_log_system::unicast::{Bounds, Place, Unconfirmed, Witness, recoverable};
use crustacean_runtime::host::Setting;
use dice::Dice;
use itertools::Itertools;

struct Push {
    version: Version,
    previous: Version,
    sent_to: Vec<Place>,
    arrived_at: Vec<Place>,
}

fn pushes(servers: u16, dice: &mut Dice) -> Vec<Push> {
    let versions = (0..1 + dice.below(8) as i64).map(|step| Version(10 * step));
    versions
        .tuple_windows()
        .map(|(previous, version)| {
            let sent_to: Vec<Place> = (0..servers)
                .filter(|_| dice.below(3) > 0)
                .map(Place)
                .collect();
            let arrived_at = sent_to
                .iter()
                .copied()
                .filter(|_| dice.below(8) > 0)
                .collect();
            Push {
                version,
                previous,
                sent_to,
                arrived_at,
            }
        })
        .collect()
}

fn witness(pushes: &[Push], place: Place) -> Witness {
    let received = pushes
        .iter()
        .filter(|push| push.arrived_at.contains(&place));
    Witness {
        place,
        unconfirmed: received
            .map(|push| Unconfirmed {
                version: push.version,
                previous: push.previous,
                sent_to: push.sent_to.clone(),
            })
            .collect(),
    }
}

fn received(version: i64, previous: i64) -> Unconfirmed {
    Unconfirmed {
        version: Version(version),
        previous: Version(previous),
        sent_to: vec![Place(0), Place(1)],
    }
}

fn holding(place: u16, unconfirmed: Vec<Unconfirmed>) -> Witness {
    Witness {
        place: Place(place),
        unconfirmed,
    }
}

fn bounds(known_committed: i64, durable: i64) -> Bounds {
    Bounds {
        known_committed: Version(known_committed),
        durable: Version(durable),
        last_place: Place(5),
    }
}

fn is_whole(push: &Push, survivors: &[Place]) -> bool {
    push.sent_to
        .iter()
        .filter(|place| survivors.contains(place))
        .all(|place| push.arrived_at.contains(place))
}

#[test]
fn recovery_follows_an_unbroken_chain_of_whole_versions_as_far_as_it_goes() {
    let floor = Version(0);
    let endings = (0..20_000).map(|seed| {
        let mut dice = Dice::seeded(seed);
        let servers = 1 + dice.below(5) as u16;
        let pushes = pushes(servers, &mut dice);
        let survivors: Vec<Place> = (0..servers)
            .filter(|_| dice.below(4) > 0)
            .map(Place)
            .collect();
        let group: Vec<Witness> = survivors
            .iter()
            .map(|place| witness(&pushes, *place))
            .collect();
        let groups = [group];
        let durable = 10 * dice.below(9) as i64;
        let recovered = recoverable(&groups, bounds(0, durable), Setting::Real);
        let everyone_is_ahead = groups[0]
            .iter()
            .all(|witness| !witness.unconfirmed.is_empty());
        let known: Vec<&Push> = pushes
            .iter()
            .filter(|push| {
                let mut receivers = push.arrived_at.iter();
                receivers.any(|place| survivors.contains(place))
            })
            .collect();
        let (kept, left) = known.split_at(known.partition_point(|push| push.version <= recovered));
        assert!(
            kept.iter().all(|push| is_whole(push, &survivors)),
            "seed {seed}"
        );
        let mut seams = kept.iter().tuple_windows();
        assert!(
            seams.all(|(older, newer)| newer.previous == older.version),
            "seed {seed} skips a version"
        );
        let last = kept.last().map_or(floor, |push| push.version);
        assert_eq!(recovered, last, "seed {seed}");
        match (everyone_is_ahead, left.first()) {
            (false, _) => {
                assert_eq!(recovered, floor, "seed {seed}");
                "a log is behind"
            }
            (true, None) => "everything",
            (true, Some(next)) if !is_whole(next, &survivors) => "a version is lost",
            (true, Some(next)) => {
                assert!(
                    recovered > floor && next.previous != recovered,
                    "seed {seed} stops early"
                );
                "the chain is broken"
            }
        }
    });
    let counts = endings.counts();
    assert_eq!(counts.len(), 4, "{counts:?}");
    assert!(counts.values().all(|count| *count > 300), "{counts:?}");
}

#[test]
fn a_log_with_nothing_new_holds_recovery_at_the_known_committed_version() {
    let ahead = holding(0, vec![received(20, 10), received(30, 20)]);
    let ahead = Witness {
        unconfirmed: ahead
            .unconfirmed
            .into_iter()
            .map(|unconfirmed| Unconfirmed {
                sent_to: vec![Place(0)],
                ..unconfirmed
            })
            .collect(),
        ..ahead
    };
    let behind = holding(1, vec![received(10, 0)]);
    let recovered = |group| recoverable(&[group], bounds(10, 20), Setting::Simulated);
    assert_eq!(recovered(vec![ahead.clone()]), Version(30));
    assert_eq!(recovered(vec![ahead, behind]), Version(10));
}

#[test]
fn the_first_version_above_the_floor_needs_no_predecessor() {
    let group = [0, 1].map(|place| holding(place, vec![received(20, 15)]));
    let recovered = recoverable(&[group.to_vec()], bounds(10, 20), Setting::Simulated);
    assert_eq!(recovered, Version(20));
}

fn short_of_the_durable_version(setting: Setting) -> Version {
    let group = [0, 1].map(|place| holding(place, vec![received(15, 10)]));
    recoverable(&[group.to_vec()], bounds(10, 20), setting)
}

#[test]
fn a_real_cluster_recovers_even_short_of_the_durable_version() {
    assert_eq!(short_of_the_durable_version(Setting::Real), Version(15));
}

#[test]
#[should_panic(expected = "at least the durable version")]
fn a_simulation_rejects_recovery_short_of_the_durable_version() {
    short_of_the_durable_version(Setting::Simulated);
}

fn sent_as_far_as(last_place: u16) -> Version {
    let group = [0, 1].map(|place| holding(place, vec![received(20, 10)]));
    let bounds = Bounds {
        last_place: Place(last_place),
        ..bounds(10, 20)
    };
    recoverable(&[group.to_vec()], bounds, Setting::Real)
}

#[test]
fn a_push_may_name_every_log_there_is() {
    assert_eq!(sent_as_far_as(1), Version(20));
}

#[test]
#[should_panic(expected = "logs that exist")]
fn a_push_to_a_log_that_does_not_exist_is_rejected() {
    sent_as_far_as(0);
}
