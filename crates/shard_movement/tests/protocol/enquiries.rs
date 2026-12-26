use std::{
    collections::BTreeSet,
    future::{pending, ready},
    pin::pin,
    task::{Context, Poll, Waker},
};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::fault::Fault;
use crustacean_shard_movement::{
    database::{Database, Dialect, Retrying},
    enquiries::{
        Activity, Replication, await_print_signal, claim_replicas, current_activity, poll_lease,
        sources, update_replicas, wait_until_enabled,
    },
    identity::Id,
    jobs::Job,
    keyspace::{DATACENTER_REPLICAS, DISTRIBUTION_MODE, LEASE_OWNER, PRINT_TEAMS},
    lease::Lease,
    mover::Mover,
    reasons::MOVE_KEYS_CONFLICT,
};

use crate::{
    registry::cell,
    trial::{CELLS, Trial, finish},
};

fn boundaries(trial: &Trial, keys: &KeyRange) -> usize {
    let rows = trial.mover.rows_under(b"\xff/keyServers/");
    let inner = rows.iter().filter(|row| {
        let key = row.key.slice(b"\xff/keyServers/".len()..);
        key > *keys.begin() && key < *keys.end()
    });
    inner.count() + 1
}

#[test]
fn sources_are_the_servers_that_hold_a_range() {
    (1..=150).for_each(|seed| {
        let mut trial = Trial::begin(seed);
        (0..5).for_each(|_| {
            let booking = trial.booking();
            finish(&trial.clock, &trial.start(&booking)).expect("the move ends");
        });
        let keys = trial.keys();
        let found = finish(
            &trial.clock,
            &Job::start(sources(trial.mover.clone(), keys.clone())),
        )
        .expect("the servers are found");
        let teams: Vec<BTreeSet<Id>> = (0..CELLS)
            .filter(|place| keys.contains(&cell(*place)))
            .map(|place| {
                let placement = trial.mover.placement(place);
                placement.sources.into_iter().collect()
            })
            .collect();
        let limited = boundaries(&trial, &keys) >= trial.mover.rules().source_rows as usize;
        let everyone: BTreeSet<Id> = teams.iter().flatten().copied().collect();
        let complete: BTreeSet<Id> = everyone
            .iter()
            .copied()
            .filter(|server| teams.iter().all(|team| team.contains(server)))
            .collect();
        let expected = match limited {
            true => (trial.listed().into_iter().collect(), BTreeSet::new()),
            false => (everyone, complete),
        };
        assert_eq!(
            (found.servers, found.complete.into_iter().collect()),
            expected
        );
    });
}

#[test]
fn replica_counts_follow_the_configuration() {
    (1..=40).for_each(|seed| {
        let trial = Trial::begin(seed);
        trial.clock.calm();
        let name = |name: &'static str| Some(Bytes::from_static(name.as_bytes()));
        let claim = |datacenter: &Option<Bytes>, size| {
            let work = claim_replicas(trial.mover.clone(), datacenter.clone(), size);
            finish(&trial.clock, &Job::start(work)).expect("the count is claimed")
        };
        let [first, second, third] = [name("one"), name("two"), None];
        assert_eq!(claim(&first, 3), 0);
        assert_eq!(claim(&first, 5), 3);
        assert_eq!(claim(&second, 2), 0);
        assert_eq!(claim(&third, 1), 0);
        let update = |regions, team_size| {
            let wanted = Replication {
                primary: vec![first.clone()],
                remote: vec![second.clone()],
                regions,
                team_size,
            };
            let work = Job::start(update_replicas(trial.mover.clone(), wanted));
            finish(&trial.clock, &work).expect("the counts are updated");
            trial.mover.rows_under(DATACENTER_REPLICAS).len()
        };
        assert_eq!(update(2, 4), 2);
        assert_eq!(claim(&first, 4), 4);
        assert_eq!(claim(&second, 2), 2);
        assert_eq!(update(1, 4), 1);
        assert_eq!(claim(&first, 4), 4);
    });
}

#[test]
fn activity_follows_the_mode_the_switch_and_the_owner() {
    (1..=20).for_each(|seed| {
        let trial = Trial::begin(seed);
        let ask = || {
            let work = Job::start(current_activity(trial.mover.clone()));
            finish(&trial.clock, &work).expect("the activity is known")
        };
        assert_eq!(ask(), Activity::Enabled);
        trial.mover.write(DISTRIBUTION_MODE, &0_i32.to_le_bytes());
        assert_eq!(ask(), Activity::Enabled);
        let lock = Id([6345, 3425]).encoded();
        trial.mover.write(LEASE_OWNER, &lock);
        assert_eq!(ask(), Activity::Disabled);
        let waiting = Job::start(wait_until_enabled(trial.mover.clone()));
        trial.clock.run_for(60.0);
        assert!(waiting.is_running());
        trial.mover.disable();
        trial.mover.write(DISTRIBUTION_MODE, &1_i32.to_le_bytes());
        trial.clock.run_for(60.0);
        assert!(waiting.is_running());
        assert_eq!(ask(), Activity::Disabled);
        trial.mover.enable();
        assert_eq!(finish(&trial.clock, &waiting), Ok(()));
        assert_eq!(ask(), Activity::Enabled);
    });
}

#[test]
fn polling_ends_when_the_lease_is_lost() {
    (1..=20).for_each(|seed| {
        let trial = Trial::begin(seed);
        let polling = Job::start(poll_lease(trial.mover.clone(), trial.lease));
        trial.clock.run_for(100.0);
        assert!(polling.is_running());
        let taken = Job::start(Lease::take(trial.mover.clone()));
        finish(&trial.clock, &taken).expect("the lease is free");
        let outcome = finish(&trial.clock, &polling);
        assert_eq!(outcome.map_err(|fault| fault.code), Err(MOVE_KEYS_CONFLICT));
    });
}

#[test]
fn a_print_request_is_noticed_in_calm_weather() {
    (1..=20).for_each(|seed| {
        let trial = Trial::begin(seed);
        trial.clock.calm();
        let waiting = Job::start(await_print_signal(trial.mover.clone()));
        trial.clock.run_for(30.0);
        assert!(waiting.is_running());
        trial.mover.write(PRINT_TEAMS, b"1");
        assert_eq!(finish(&trial.clock, &waiting), Ok(()));
    });
}

#[test]
fn an_abandoned_attempt_recovers_and_a_finished_one_does_not() {
    let trial = Trial::begin(1);
    let mut context = Context::from_waker(Waker::noop());
    let abandoned = trial.mover.begin(Dialect::ReadsItsWrites);
    {
        let mut attempt = pin!(Retrying::on(&abandoned).settle(pending::<Result<(), Fault>>()));
        assert!(attempt.as_mut().poll(&mut context).is_pending());
        assert_eq!(abandoned.recoveries(), []);
    }
    assert_eq!(abandoned.recoveries(), [Fault::CANCELLED]);
    [Ok(()), Err(Fault::genuine(MOVE_KEYS_CONFLICT))]
        .into_iter()
        .for_each(|outcome| {
            let finished = trial.mover.begin(Dialect::ReadsItsWrites);
            let mut attempt = pin!(Retrying::on(&finished).settle(ready(outcome)));
            assert_eq!(attempt.as_mut().poll(&mut context), Poll::Ready(outcome));
            assert_eq!(finished.recoveries(), []);
        });
}
