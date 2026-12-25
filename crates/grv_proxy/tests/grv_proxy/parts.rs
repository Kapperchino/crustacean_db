use std::{cell::RefCell, rc::Rc};

use crustacean_bench::dice::Dice;
use crustacean_grv_proxy::{
    lease::{EpochLease, LeasePolicy, Step},
    queues::Queues,
    recent::{RecentRequests, Span},
    request::{Causality, Facts, Freshness, Tagging, Ticket, Urgency},
    rhythm::{Rhythm, Tempo},
    start::Start,
    strain::Strain,
};
use crustacean_ratekeeper::allowance::Backlog;

const URGENCIES: [Urgency; 3] = [Urgency::Batch, Urgency::Normal, Urgency::Immediate];

fn ticket<R>(urgency: Urgency, request: R) -> Ticket<R> {
    Ticket {
        facts: Facts {
            urgency,
            causality: Causality::Strict,
            freshness: Freshness::Latest,
            tagging: Tagging::Untagged,
            transactions: 1,
            asked_at: 0.0,
            held_for: 0.0,
        },
        request,
    }
}

#[test]
fn urgent_requests_go_first_and_in_order() {
    for seed in 1..=200 {
        let dice = Dice::seeded(seed);
        let mut queues = Queues::default();
        let mut expected: Vec<(Urgency, u64)> = (0..30)
            .map(|number| (URGENCIES[dice.below(3) as usize], number))
            .collect();
        expected
            .iter()
            .for_each(|(urgency, number)| queues.push(*urgency, ticket(*urgency, *number)));
        expected.sort_by_key(|(urgency, number)| (std::cmp::Reverse(*urgency), *number));
        let popped: Vec<_> = std::iter::from_fn(|| queues.pop())
            .map(|ticket| (ticket.facts.urgency, ticket.request))
            .collect();
        assert_eq!(popped, expected);
    }
}

#[test]
fn only_less_urgent_requests_are_shed() {
    let mut queues = Queues::default();
    URGENCIES
        .iter()
        .enumerate()
        .for_each(|(number, urgency)| queues.push(*urgency, ticket(*urgency, number as u64)));
    assert!(queues.shed_for(Urgency::Batch).is_none());
    let shed = |queues: &mut Queues<u64>, urgency| queues.shed_for(urgency).map(|shed| shed.lane);
    assert_eq!(shed(&mut queues, Urgency::Normal), Some(Urgency::Batch));
    assert_eq!(shed(&mut queues, Urgency::Normal), None);
    assert_eq!(shed(&mut queues, Urgency::Immediate), Some(Urgency::Normal));
    assert_eq!(shed(&mut queues, Urgency::Immediate), None);
    assert!(matches!(queues.backlog(Urgency::Batch), Backlog::Waiting));
}

#[test]
fn batching_interval_stays_within_its_tempo() {
    let tempo = Tempo {
        shortest: 1e-6,
        longest: 0.01,
        latency_fraction: 0.5,
        smoothing: 0.1,
    };
    let rhythm = Rhythm::new(tempo);
    assert_eq!(rhythm.restart(5.0), 5.0);
    assert_eq!(rhythm.restart(5.0), 1e-15);
    let dice = Dice::seeded(4);
    (0..1_000).for_each(|_| {
        rhythm.learn(dice.below(1_000) as f64 / 1_000.0);
        assert!((tempo.shortest..=tempo.longest).contains(&rhythm.until_next(5.0)));
    });
    (0..1_000).for_each(|_| rhythm.learn(0.004));
    assert!((rhythm.until_next(5.0) - 0.002).abs() < 1e-9);
    assert_eq!(rhythm.until_next(6.0), 0.0);
}

#[test]
fn recent_rate_counts_only_the_last_second() {
    for seed in 1..=100 {
        let dice = Dice::seeded(seed);
        let mut recent = RecentRequests::starting_at(
            100.0,
            Span {
                seconds: 1.0,
                buckets: 5,
            },
        );
        let mut arrivals = Vec::new();
        let mut now: f64 = 100.0;
        for _ in 0..200 {
            now += dice.below(100) as f64 / 1_000.0;
            let transactions = 1 + dice.below(9) as i64;
            recent.add(now, transactions);
            arrivals.push((now, transactions));
            let since = |start: f64| -> i64 {
                arrivals
                    .iter()
                    .filter(|(at, _)| *at > start)
                    .map(|(_, transactions)| transactions)
                    .sum()
            };
            let rate = recent.rate(now);
            assert!(rate >= since(now - 0.8 + 1e-9));
            assert!(rate <= (since(now - 1.0 - 1e-9) as f64 / 0.8) as i64 + 1);
        }
    }
}

#[test]
fn strain_is_measured_from_its_first_moment() {
    let strain = Strain::default();
    assert!(!strain.lasts(10.0, 0.1));
    strain.observe(1.0, Backlog::Waiting);
    strain.observe(1.5, Backlog::Waiting);
    assert!(!strain.lasts(1.5, 0.6));
    assert!(strain.lasts(1.7, 0.6));
    strain.observe(1.8, Backlog::Empty);
    strain.observe(1.9, Backlog::Waiting);
    assert!(!strain.lasts(2.0, 0.6));
}

#[test]
fn a_lease_is_renewed_before_it_ends() {
    let lease = EpochLease::new(LeasePolicy {
        duration: 0.08,
        shortest_interval: 0.05,
        most_pending: 2,
    });
    assert_eq!(lease.next_step(1.0), Step::Confirm);
    lease.ask(1.0);
    assert_eq!(lease.next_step(1.0), Step::Rest(0.05 + 0.0001));
    assert_eq!(lease.next_step(1.06), Step::Confirm);
    lease.ask(1.06);
    assert_eq!(lease.next_step(1.12), Step::Postpone);
    lease.postpone(1.12);
    assert!(matches!(lease.next_step(1.12), Step::Rest(_)));
    assert!(lease.holds(1.07).outcome().is_none());
    lease.confirm(1.0, 1.07);
    assert!(lease.holds(1.07).outcome().is_some());
    assert!(lease.holds(1.09).outcome().is_none());
}

struct Abandoned {
    number: u64,
    order: Rc<RefCell<Vec<u64>>>,
}

impl Drop for Abandoned {
    fn drop(&mut self) {
        self.order.borrow_mut().push(self.number);
    }
}

#[test]
fn abandoned_batches_break_from_the_back() {
    let order = Rc::new(RefCell::new(Vec::new()));
    let mut start = Start::default();
    (0..4).for_each(|number| {
        let order = order.clone();
        start.take(ticket(Urgency::Normal, Abandoned { number, order }));
    });
    start.groups().for_each(drop);
    assert_eq!(*order.borrow(), [3, 2, 1, 0]);
}

#[test]
fn abandoned_queues_break_least_urgent_first() {
    let order = Rc::new(RefCell::new(Vec::new()));
    let mut queues = Queues::default();
    [Urgency::Immediate, Urgency::Normal, Urgency::Batch]
        .into_iter()
        .cycle()
        .zip(0..6)
        .for_each(|(urgency, number)| {
            let order = order.clone();
            queues.push(urgency, ticket(urgency, Abandoned { number, order }));
        });
    drop(queues);
    assert_eq!(*order.borrow(), [2, 5, 1, 4, 0, 3]);
}
