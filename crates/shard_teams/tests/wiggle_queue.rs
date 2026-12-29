use crustacean_shard_teams::{
    roster::ServerId,
    wiggle_queue::{Candidate, Demand, Period, Progress, Round, Setup, WiggleQueue},
};

const ANYONE: Demand = Demand::Anyone;

fn server(low: u64) -> ServerId {
    ServerId { high: 0, low }
}

fn queue(candidates: &[(u64, Setup, f64)]) -> WiggleQueue {
    candidates
        .iter()
        .fold(WiggleQueue::default(), |mut queue, (id, setup, created)| {
            let candidate = Candidate {
                setup: *setup,
                created: *created,
            };
            queue.add(server(*id), candidate);
            queue
        })
}

fn drained(queue: &mut WiggleQueue, demand: Demand) -> Vec<u64> {
    std::iter::from_fn(|| queue.next(demand).map(|server| server.low)).collect()
}

#[test]
fn outdated_servers_come_first_and_then_the_oldest() {
    let mut queue = queue(&[
        (1, Setup::Current, 5.0),
        (2, Setup::Outdated, 9.0),
        (3, Setup::Current, 4.0),
        (4, Setup::Outdated, 8.0),
        (5, Setup::Current, 4.0),
    ]);
    assert_eq!(drained(&mut queue, ANYONE), [4, 2, 3, 5, 1]);
    assert!(queue.is_empty());
}

#[test]
fn young_servers_wait_until_they_are_old_enough() {
    let mut queue = queue(&[
        (1, Setup::Current, 90.0),
        (2, Setup::Outdated, 99.0),
        (3, Setup::Current, 95.0),
    ]);
    let at = |now| Demand::Necessary {
        now,
        least_age: 10.0,
    };
    assert_eq!(drained(&mut queue, at(100.0)), [2]);
    assert_eq!(drained(&mut queue, at(100.5)), [1]);
    assert_eq!(drained(&mut queue, at(110.0)), [3]);
}

#[test]
fn a_changed_server_moves_in_the_line() {
    let mut queue = queue(&[(1, Setup::Current, 1.0), (2, Setup::Current, 2.0)]);
    let outdated = Candidate {
        setup: Setup::Outdated,
        created: 2.0,
    };
    queue.update(server(2), outdated);
    queue.remove(server(3));
    assert!(queue.contains(server(1)));
    assert_eq!(drained(&mut queue, ANYONE), [2, 1]);
    assert!(!queue.contains(server(1)));
}

#[test]
fn a_round_ends_when_only_newer_servers_wait() {
    let mut progress = Progress::default();
    progress.begin(100.0);
    let started = Period {
        start: 100.0,
        finish: 0.0,
    };
    assert_eq!((progress.round, progress.wiggle), (started, started));
    let older = queue(&[(1, Setup::Current, 50.0)]);
    let newer = queue(&[(1, Setup::Current, 100.0)]);
    assert_eq!(progress.finish(110.0, &older), Round::Ongoing);
    progress.begin(120.0);
    assert_eq!(progress.round, started);
    assert_eq!(progress.finish(130.0, &newer), Round::Complete);
    assert_eq!(progress.round.finish, 130.0);
    assert_eq!(
        progress.finish(140.0, &WiggleQueue::default()),
        Round::Complete
    );
}
