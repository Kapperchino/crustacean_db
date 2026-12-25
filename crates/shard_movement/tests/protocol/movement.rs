use std::collections::BTreeSet;

use crustacean_runtime::fault::Fault;
use crustacean_shard_movement::{
    booking::Booking,
    forfeit::{Forfeit, forfeit},
    identity::Id,
    jobs::Job,
    keyspace::SERVER_TAGS,
    lease::Lease,
    membership::{Dismissal, dismiss, vacant_tag},
    mover::Shipment,
    placement::decode_tag,
    reasons::MOVE_KEYS_CONFLICT,
};

use crate::trial::{CELLS, Trial, finish};

#[test]
fn a_move_ends_with_one_owner_team() {
    (1..=120).for_each(|seed| {
        let mut trial = Trial::begin(seed);
        (0..6).for_each(|_| {
            let booking = trial.booking();
            finish(&trial.clock, &trial.start(&booking)).expect("the move ends");
            trial.check_owner(&booking);
            trial.check_idle();
        });
    });
}

#[test]
fn an_interrupted_move_can_be_replaced_at_every_step() {
    (1..=200).for_each(|seed| {
        let mut trial = Trial::begin(seed);
        (0..5).for_each(|_| {
            let interrupted = trial.booking();
            let job = trial.start(&interrupted);
            trial.clock.run_for(trial.dice.below(4000) as f64 / 100.0);
            drop(job);
            trial.clock.run_for(1.0);
            trial.mover.check_agreement();
            assert_eq!(trial.mover.outstanding(), 0, "a dropped move holds nothing");
            if trial.encoded.is_on() {
                trial.salvage(&interrupted);
                trial.check_idle();
            }
            let replacement = Booking {
                shipment: Shipment {
                    keys: interrupted.shipment.keys.clone(),
                    ..trial.booking().shipment
                },
                ..trial.booking()
            };
            finish(&trial.clock, &trial.start(&replacement)).expect("the move ends");
            trial.check_owner(&replacement);
            trial.check_idle();
        });
    });
}

#[test]
fn a_new_encoded_move_cancels_its_rivals() {
    (1..=100).map(|seed| 2 * seed + 1).for_each(|seed| {
        let mut trial = Trial::begin(seed);
        let rival = trial.booking();
        let job = trial.start(&rival);
        trial.clock.run_for(trial.dice.below(900) as f64 / 100.0);
        drop(job);
        trial.clock.run_for(1.0);
        let winner = Booking {
            shipment: Shipment {
                keys: rival.shipment.keys.clone(),
                ..trial.booking().shipment
            },
            ..trial.booking()
        };
        finish(&trial.clock, &trial.start(&winner)).expect("the move ends");
        trial.check_owner(&winner);
        trial.salvage(&rival);
        trial.check_idle();
    });
}

#[test]
fn a_new_lease_stops_the_previous_holder() {
    (1..=60).for_each(|seed| {
        let mut trial = Trial::begin(seed);
        let booking = trial.booking();
        let taken = finish(&trial.clock, &Job::start(Lease::take(trial.mover.clone())));
        taken.expect("the lease is free");
        let outcome = finish(&trial.clock, &trial.start(&booking));
        assert_eq!(outcome, Err(Fault::genuine(MOVE_KEYS_CONFLICT)));
        assert_eq!(trial.mover.outstanding(), 0, "every permit came back");
    });
}

#[test]
fn a_disabled_distributor_moves_nothing() {
    let mut trial = Trial::begin(5);
    let booking = trial.booking();
    trial.mover.disable();
    let outcome = finish(&trial.clock, &trial.start(&booking));
    assert_eq!(outcome, Err(Fault::genuine(MOVE_KEYS_CONFLICT)));
}

#[test]
fn a_forfeited_server_leaves_no_trace() {
    (1..=100).for_each(|seed| {
        let mut trial = Trial::begin(seed);
        let listed = trial.listed();
        let lost = listed[trial.dice.below(listed.len() as u64) as usize];
        let booking = trial.booking();
        let last_copy = Booking {
            shipment: Shipment {
                team: [lost].into(),
                healthy: [lost].into(),
                ..booking.shipment
            },
            ..booking
        };
        finish(&trial.clock, &trial.start(&last_copy)).expect("the move ends");
        let interrupted = trial.booking();
        let job = trial.start(&interrupted);
        trial.clock.run_for(trial.dice.below(400) as f64 / 100.0);
        drop(job);
        trial.clock.run_for(1.0);
        trial.mover.kill(lost);
        let heirs: Vec<Id> = trial
            .listed()
            .into_iter()
            .filter(|id| *id != lost && !interrupted.shipment.team.contains(id))
            .collect();
        let order = Forfeit {
            server: lost,
            heirs: heirs[..2].into(),
            lease: trial.lease,
        };
        let work = Job::start(forfeit(trial.mover.clone(), order));
        finish(&trial.clock, &work).expect("the server is forfeited");
        trial.mover.check_agreement();
        (0..CELLS).for_each(|place| {
            assert!(!trial.mover.placement(place).servers().contains(&lost));
            assert!(!trial.mover.holding(lost, place).is_assigned());
        });
        let order = Dismissal {
            server: lost,
            pair: None,
            lease: trial.lease,
        };
        let work = Job::start(dismiss(trial.mover.clone(), order));
        finish(&trial.clock, &work).expect("the server is dismissed");
        assert_eq!(trial.mover.mentions(lost), 0);
        if trial.encoded.is_on() {
            trial.salvage(&interrupted);
            trial.check_settled();
        }
    });
}

#[test]
fn servers_wear_distinct_tags() {
    (1..=60).for_each(|seed| {
        let trial = Trial::begin(seed);
        let rows = trial.mover.rows_under(SERVER_TAGS);
        let tags: BTreeSet<_> = rows
            .iter()
            .map(|row| decode_tag(&row.value).expect("tags are readable"))
            .collect();
        assert_eq!(tags.len(), rows.len());
        assert!(rows.len() >= 3);
    });
}

#[test]
fn a_free_tag_follows_the_used_ones() {
    assert_eq!(vacant_tag(&[], 0), 0);
    assert_eq!(vacant_tag(&[0, 1, 2], 0), 3);
    assert_eq!(vacant_tag(&[2, 0], 0), 1);
    assert_eq!(vacant_tag(&[2, 0, 4], 1), 3);
    assert_eq!(vacant_tag(&[0, 1], 2), 4);
    assert_eq!(vacant_tag(&[0, 0, 5], 0), 2);
}
