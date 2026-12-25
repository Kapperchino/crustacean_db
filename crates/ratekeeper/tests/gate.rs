mod bench;

use std::{cell::RefCell, collections::HashMap, rc::Rc};

use bench::{Bench, is_near, tag};
use crustacean_ratekeeper::{
    allowance::{Allowance, Backlog, Release},
    gate::{Quota, TagGate, Verdict},
    tag::Tag,
};
use crustacean_runtime::host::Host;

const RELEASE: Release = Release {
    window: 2.0,
    most_started: 100_000.0,
    most_idle_budget: 10.0,
};
const LONGEST_WAIT: f64 = 5.0;
const DURATION: f64 = 60.0;
const SEEDS: std::ops::Range<u64> = 0..20;

#[derive(Clone)]
struct Client {
    tag: Tag,
    batch: u32,
    rate: f64,
}

#[derive(Clone, Copy)]
enum Phase {
    Sending { at: f64 },
    Waiting { rested: f64 },
}

fn quotas(rates: &[(&str, f64)]) -> Vec<Quota> {
    rates
        .iter()
        .map(|(name, rate)| Quota {
            tag: tag(name),
            rate: *rate,
        })
        .collect()
}

struct Load {
    seed: u64,
    idle: f64,
    rates: Vec<Quota>,
    clients: Vec<Client>,
}

impl Load {
    fn started(self) -> HashMap<Tag, f64> {
        let Self {
            seed,
            idle,
            rates,
            clients,
        } = self;
        let bench = Bench::seeded(seed);
        let mut gate = TagGate::new(RELEASE, LONGEST_WAIT);
        gate.update_rates(&rates, bench.now());
        let mut phases = vec![Phase::Sending { at: idle }; clients.len()];
        let mut started = HashMap::new();
        while bench.now() < idle + DURATION {
            clients
                .iter()
                .zip(&mut phases)
                .enumerate()
                .for_each(|(place, (client, phase))| match *phase {
                    Phase::Sending { at } if at <= bench.now() => {
                        gate.admit(&client.tag, client.batch, place, bench.now());
                        let pause = f64::from(client.batch) / client.rate;
                        *phase = Phase::Waiting {
                            rested: bench.now() + pause * (0.9 + 0.2 * bench.uniform()),
                        };
                    }
                    Phase::Sending { .. } | Phase::Waiting { .. } => {}
                });
            let elapsed = 0.009 + 0.002 * bench.uniform();
            bench.move_to(bench.now() + elapsed);
            gate.release(elapsed, bench.now())
                .into_iter()
                .for_each(|dismissal| {
                    assert_eq!(dismissal.verdict, Verdict::Released);
                    let client = &clients[dismissal.request];
                    *started.entry(client.tag.clone()).or_insert(0.0) += f64::from(client.batch);
                    phases[dismissal.request] = match phases[dismissal.request] {
                        Phase::Waiting { rested } => Phase::Sending { at: rested },
                        Phase::Sending { .. } => panic!("only waiting clients are answered"),
                    };
                });
        }
        started
    }
}

fn client(name: &str, batch: u32, rate: f64) -> Client {
    Client {
        tag: tag(name),
        batch,
        rate,
    }
}

fn assert_started(started: &HashMap<Tag, f64>, name: &str, desired: f64) {
    let actual = started[&tag(name)];
    assert!(is_near(desired, actual), "{name}: {actual} of {desired}");
}

#[test]
fn a_client_is_limited_to_the_rate_of_its_tag() {
    SEEDS.for_each(|seed| {
        let started = Load {
            seed,
            idle: 0.0,
            rates: quotas(&[("sample", 10.0)]),
            clients: vec![client("sample", 1, 20.0)],
        }
        .started();
        assert_started(&started, "sample", DURATION * 10.0);
    });
}

#[test]
fn clients_share_the_rate_of_their_tag() {
    SEEDS.for_each(|seed| {
        let started = Load {
            seed,
            idle: 0.0,
            rates: quotas(&[("sample", 30.0)]),
            clients: vec![client("sample", 1, 10.0); 10],
        }
        .started();
        assert_started(&started, "sample", DURATION * 30.0);
    });
}

#[test]
fn tags_are_limited_separately() {
    SEEDS.for_each(|seed| {
        let started = Load {
            seed,
            idle: 0.0,
            rates: quotas(&[("first", 10.0), ("second", 10.0)]),
            clients: vec![client("first", 5, 20.0), client("second", 5, 20.0)],
        }
        .started();
        assert_started(&started, "first", DURATION * 10.0);
        assert_started(&started, "second", DURATION * 10.0);
    });
}

#[test]
fn an_idle_tag_gathers_a_limited_budget() {
    SEEDS.for_each(|seed| {
        let started = Load {
            seed,
            idle: DURATION,
            rates: quotas(&[("sample", 10.0)]),
            clients: vec![client("sample", 1, 20.0)],
        }
        .started();
        assert_started(&started, "sample", DURATION * 10.0);
    });
}

#[test]
fn tags_without_a_rate_are_forgotten() {
    let mut gate = TagGate::<()>::new(RELEASE, LONGEST_WAIT);
    (0..1000).for_each(|number| {
        gate.update_rates(&quotas(&[(&format!("tag {number}"), 10.0)]), 0.0);
        assert_eq!(gate.len(), 1);
    });
}

#[test]
fn a_tag_is_kept_until_its_queue_is_empty() {
    let mut gate = TagGate::new(RELEASE, LONGEST_WAIT);
    gate.admit(&tag("sample"), 1, (), 0.0);
    gate.update_rates(&[], 0.0);
    assert_eq!(gate.len(), 1);
    assert_eq!(gate.release(0.1, 0.1).len(), 1);
    gate.update_rates(&[], 0.1);
    assert!(gate.is_empty());
}

#[test]
fn unlimited_requests_leave_in_the_order_of_arrival() {
    SEEDS.for_each(|seed| {
        let bench = Bench::seeded(seed);
        let mut gate = TagGate::new(RELEASE, LONGEST_WAIT);
        (0..2000).for_each(|number| {
            let name = ["first", "second", "third"][bench.between(0..3) as usize];
            gate.admit(&tag(name), 1, number, 0.0);
        });
        let released: Vec<i32> = gate
            .release(0.1, 0.1)
            .into_iter()
            .map(|dismissal| dismissal.request)
            .collect();
        assert_eq!(released, (0..2000).collect::<Vec<i32>>());
    });
}

#[test]
fn an_overdue_queue_is_rejected_as_a_whole() {
    let mut gate = TagGate::new(RELEASE, LONGEST_WAIT);
    gate.update_rates(&quotas(&[("sample", 0.0)]), 0.0);
    [(0, 0.0), (1, 4.0), (2, 5.0)]
        .into_iter()
        .for_each(|(request, now)| gate.admit(&tag("sample"), 1, request, now));
    assert!(gate.release(5.0, 5.0).is_empty());
    let dismissed: Vec<(i32, f64, Verdict)> = gate
        .release(1.0, 6.0)
        .into_iter()
        .map(|dismissal| (dismissal.request, dismissal.waited, dismissal.verdict))
        .collect();
    assert_eq!(
        dismissed,
        [
            (0, 6.0, Verdict::Rejected),
            (1, 2.0, Verdict::Rejected),
            (2, 1.0, Verdict::Rejected),
        ]
    );
}

#[test]
fn waiting_requests_are_dropped_with_the_gate() {
    let dropped = Rc::new(RefCell::new(0));
    struct Request(Rc<RefCell<i32>>);
    impl Drop for Request {
        fn drop(&mut self) {
            *self.0.borrow_mut() += 1;
        }
    }
    let mut gate = TagGate::new(RELEASE, LONGEST_WAIT);
    (0..10).for_each(|number| {
        gate.admit(
            &tag(format!("tag {number}")),
            1,
            Request(dropped.clone()),
            0.0,
        );
    });
    drop(gate);
    assert_eq!(*dropped.borrow(), 10);
}

#[test]
fn an_allowance_limits_a_single_client() {
    SEEDS.for_each(|seed| {
        let bench = Bench::seeded(seed);
        let mut allowance = Allowance::new(0.0, RELEASE.window, bench.now());
        allowance.set_rate(10.0, bench.now());
        let mut started = 0;
        while bench.now() < DURATION {
            let elapsed = (0.9 + 0.2 * bench.uniform()) / 20.0;
            bench.move_to(bench.now() + elapsed);
            allowance.start_window(RELEASE, bench.now());
            let admitted = i64::from(allowance.admits(0, 1, RELEASE));
            started += admitted;
            allowance.end_window(admitted, Backlog::Waiting, elapsed, RELEASE, bench.now());
        }
        assert!(is_near(DURATION * 10.0, started as f64), "{started}");
    });
}
