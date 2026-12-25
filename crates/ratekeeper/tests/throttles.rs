mod bench;

use std::collections::BTreeMap;

use bench::{Bench, tag};
use crustacean_ratekeeper::{
    backlog::Buffer,
    limit::{ClientLimits, TagLimit, Urgency},
    throttles::{AutoKnobs, Automation, Throttles},
};
use crustacean_runtime::host::Host;

const KNOBS: AutoKnobs = AutoKnobs {
    smoothing_window: 2.0,
    most_tags: 2,
    aggregation_time: 5.0,
    update_interval: 10.0,
    duration: 240.0,
    ramp_up_time: 120.0,
    target_busyness: 0.1,
};

fn limits(client: &ClientLimits) -> Vec<(Urgency, f64)> {
    client
        .limits
        .iter()
        .map(|(urgency, limit)| (*urgency, limit.rate))
        .collect()
}

fn only(limits: Vec<ClientLimits>) -> BTreeMap<Urgency, TagLimit> {
    let [client] = limits.try_into().expect("one tag is limited");
    let ClientLimits { limits, .. } = client;
    limits
}

fn until(expiration: f64, rate: f64) -> TagLimit {
    TagLimit { rate, expiration }
}

struct Busy {
    bench: Bench,
    throttles: Throttles,
}

impl Busy {
    fn new() -> Self {
        let bench = Bench::default();
        bench.move_to(100.0);
        Self {
            bench,
            throttles: Throttles::new(KNOBS),
        }
    }

    fn request_until(&mut self, time: f64) {
        while self.bench.now() < time {
            self.bench.move_to(self.bench.now() + 0.5);
            self.throttles
                .add_requests(&tag("sample"), 50, self.bench.now());
        }
    }

    fn adapt(&mut self, busyness: f64) -> Option<f64> {
        self.throttles.adapt(&tag("sample"), busyness, &self.bench)
    }
}

#[test]
fn a_busy_tag_is_limited_after_its_requests_have_been_counted() {
    let mut busy = Busy::new();
    assert_eq!(busy.adapt(0.5), None);
    busy.request_until(104.0);
    assert_eq!(busy.adapt(0.5), None);
    busy.request_until(120.0);
    let rate = busy.adapt(0.5).expect("the tag is limited");
    let expected = 100.0 * (0.1 * 0.5) / (0.9 * 0.5);
    assert!((rate - expected).abs() < expected * 0.2, "{rate}");
    busy.request_until(125.0);
    assert_eq!(busy.adapt(0.9), None);
    busy.request_until(131.0);
    assert_eq!(busy.adapt(0.4), None);
    assert!(busy.adapt(0.9).is_some_and(|lower| lower < rate));
}

#[test]
fn an_automatic_limit_stops_batch_transactions() {
    let mut busy = Busy::new();
    busy.adapt(0.5);
    busy.request_until(120.0);
    let rate = busy.adapt(0.5).expect("the tag is limited");
    let ignored = busy
        .throttles
        .client_limits(Automation::Disabled, &busy.bench);
    assert!(only(ignored).is_empty());
    let enforced = only(
        busy.throttles
            .client_limits(Automation::Enabled, &busy.bench),
    );
    assert_eq!(enforced[&Urgency::Batch], until(360.0, 0.0));
    assert_eq!(enforced[&Urgency::Default], until(360.0, rate));
    assert!(!enforced.contains_key(&Urgency::Immediate));
}

#[test]
fn an_automatic_limit_rises_before_it_expires() {
    let mut busy = Busy::new();
    busy.adapt(0.5);
    busy.request_until(120.0);
    busy.adapt(0.5);
    let mut rate_at = |time| {
        busy.bench.move_to(time);
        let limits = busy
            .throttles
            .client_limits(Automation::Enabled, &busy.bench);
        only(limits)[&Urgency::Default].rate
    };
    let rates = [230.0, 260.0, 300.0, 340.0].map(&mut rate_at);
    assert!(
        rates.is_sorted_by(|earlier, later| earlier < later),
        "{rates:?}"
    );
    busy.bench.move_to(360.5);
    let expired = busy
        .throttles
        .client_limits(Automation::Enabled, &busy.bench);
    assert!(expired.is_empty());
    assert_eq!(busy.throttles.automatic_count(), 0);
}

#[test]
fn a_limited_number_of_tags_is_throttled_automatically() {
    let bench = Bench::default();
    let mut throttles = Throttles::new(KNOBS);
    ["first", "second", "third"].into_iter().for_each(|name| {
        throttles.adapt(&tag(name), 0.5, &bench);
    });
    assert_eq!(throttles.automatic_count(), 2);
}

#[test]
fn a_stricter_limit_of_a_higher_priority_covers_the_lower_ones() {
    let bench = Bench::default();
    let mut throttles = Throttles::new(KNOBS);
    [
        (Urgency::Immediate, 20.0),
        (Urgency::Default, 30.0),
        (Urgency::Batch, 10.0),
    ]
    .into_iter()
    .for_each(|(urgency, rate)| {
        throttles.impose_manually(&tag("sample"), urgency, until(60.0, rate), None, &bench);
    });
    let limited = throttles.client_limits(Automation::Enabled, &bench);
    assert_eq!(
        limited.iter().map(limits).collect::<Vec<_>>(),
        [[
            (Urgency::Batch, 10.0),
            (Urgency::Default, 20.0),
            (Urgency::Immediate, 20.0),
        ]]
    );
    assert_eq!(throttles.manual_count(), 3);
}

#[test]
fn only_new_and_changed_manual_limits_are_announced() {
    let bench = Bench::default();
    let limit = until(60.0, 10.0);
    [None, Some(limit), Some(until(50.0, 10.0))]
        .into_iter()
        .for_each(|previous| {
            Throttles::new(KNOBS).impose_manually(
                &tag("sample"),
                Urgency::Default,
                limit,
                previous,
                &bench,
            );
        });
    assert_eq!(bench.reported(c"RatekeeperAddingManualThrottle"), 1);
    assert_eq!(bench.reported(c"RatekeeperUpdatingManualThrottle"), 1);
}

#[test]
fn an_expired_manual_limit_ends_the_review() {
    let bench = Bench::default();
    let mut throttles = Throttles::new(KNOBS);
    throttles.impose_manually(
        &tag("lasting"),
        Urgency::Default,
        until(60.0, 5.0),
        None,
        &bench,
    );
    throttles.impose_manually(
        &tag("brief"),
        Urgency::Default,
        until(30.0, 5.0),
        None,
        &bench,
    );
    bench.move_to(40.0);
    let limited = throttles.client_limits(Automation::Enabled, &bench);
    assert_eq!(limited.len(), 1);
    assert!(limited[0].limits.is_empty());
    assert_eq!(throttles.manual_count(), 1);
    let limited = throttles.client_limits(Automation::Enabled, &bench);
    assert_eq!(limited.len(), 1);
    assert_eq!(limited[0].tag, tag("lasting"));
}

fn impose_rate(rate: f64) {
    let bench = Bench::default();
    bench.move_to(100.0);
    Throttles::new(KNOBS).impose_manually(
        &tag("sample"),
        Urgency::Default,
        until(160.0, rate),
        None,
        &bench,
    );
}

#[test]
#[should_panic(expected = "clients are given a usable rate")]
fn an_infinite_manual_rate_is_not_given_to_clients() {
    impose_rate(f64::INFINITY);
}

#[test]
#[should_panic(expected = "limit.rate >= 0.0")]
fn a_manual_rate_is_a_number() {
    impose_rate(f64::NAN);
}

#[test]
fn an_unlimited_manual_rate_is_allowed() {
    impose_rate(f64::MAX);
}

#[test]
fn a_queue_at_its_target_without_a_spring_is_fully_strained() {
    let buffer = Buffer {
        target: 1000,
        spring: 0,
    };
    assert_eq!(buffer.strain(1000), 2.0);
    assert_eq!(buffer.strain(1001), 2.0);
    assert_eq!(buffer.strain(999), f64::NEG_INFINITY);
}
