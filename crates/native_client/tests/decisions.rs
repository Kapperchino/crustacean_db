use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_native_client::{
    cost::{Clear, Tariff},
    retreat::{CommitFailure, Growth, Retreat, Setback},
    throttle::{Gate, Limit, Priority, ThrottlePolicy, Throttles},
};

const POLICY: ThrottlePolicy = ThrottlePolicy {
    window: 2.0,
    recheck_interval: 5.0,
};
const TARIFF: Tariff = Tariff {
    page: 4096,
    writes_per_read: 4.0,
    sample: 100,
    partial_shard: 4096,
};

fn tag(name: &'static str) -> Bytes {
    Bytes::from_static(name.as_bytes())
}

#[test]
fn a_stopped_tag_is_held_until_it_may_ask_again() {
    let mut throttles = Throttles::default();
    let limit = Limit {
        rate: 0.0,
        expiration: 20.0,
    };
    let tags = [tag("a"), tag("b")];
    throttles.learn(Priority::Default, tag("a"), Some(limit), &POLICY, 1.0);
    let gate = |throttles: &mut Throttles, priority, now| {
        throttles.before_request(priority, &tags, &POLICY, now)
    };
    assert_eq!(
        gate(&mut throttles, Priority::Default, 2.0),
        Gate::Throttled
    );
    assert_eq!(gate(&mut throttles, Priority::Batch, 2.0), Gate::Open);
    assert_eq!(gate(&mut throttles, Priority::Default, 6.5), Gate::Open);
    assert_eq!(
        gate(&mut throttles, Priority::Default, 7.0),
        Gate::Throttled
    );
    assert_eq!(
        throttles.after_reply(Priority::Default, &tags, &POLICY, 7.0),
        Gate::Throttled
    );
    let pause = |shortest| throttles.pause(Priority::Default, &tags, shortest, &POLICY, 17.0);
    assert_eq!(pause(0.5), 3.0);
    assert_eq!(pause(4.0), 4.0);
    assert_eq!(gate(&mut throttles, Priority::Default, 20.0), Gate::Open);
    throttles.learn(Priority::Default, tag("a"), Some(limit), &POLICY, 1.0);
    throttles.learn(Priority::Default, tag("a"), None, &POLICY, 1.0);
    assert_eq!(gate(&mut throttles, Priority::Default, 2.0), Gate::Open);
}

#[test]
fn a_tag_is_held_only_while_part_of_one_transaction_fits() {
    let mut throttles = Throttles::default();
    let limit = Limit {
        rate: 2.0,
        expiration: 100.0,
    };
    let tags = [tag("a")];
    throttles.learn(Priority::Default, tag("a"), Some(limit), &POLICY, 1.0);
    let mut reply = |now| throttles.after_reply(Priority::Default, &tags, &POLICY, now);
    (0..4).for_each(|_| assert_eq!(reply(1.0), Gate::Open));
    assert_eq!(reply(1.2), Gate::Throttled);
    (0..2).for_each(|_| assert_eq!(reply(3.0), Gate::Open));
    assert_eq!(reply(3.0), Gate::Throttled);
}

#[test]
fn clears_are_priced_by_shards_and_sampled_by_cost() {
    assert_eq!(TARIFF.write(0), 16384);
    assert_eq!(TARIFF.write(4097), 32768);
    assert_eq!(TARIFF.read(4096), 4096);
    assert_eq!(TARIFF.cleared(0, 1e6), None);
    assert_eq!(TARIFF.cleared(1, 1e6), Some(4096));
    assert_eq!(TARIFF.cleared(5, 1000.9), Some(8192 + 3000));
    let clears = vec![
        Clear { index: 0, cost: 10 },
        Clear {
            index: 3,
            cost: 500,
        },
    ];
    let sampled = |chance: f64| TARIFF.sampled(clears.clone(), 1000, || chance);
    let kept = [
        Clear {
            index: 0,
            cost: 100,
        },
        Clear {
            index: 3,
            cost: 500,
        },
    ];
    assert_eq!(sampled(0.05), kept);
    assert_eq!(sampled(0.99), kept[1..]);
}

#[test]
fn every_error_has_one_way_to_retreat() {
    let retreats = [
        (ErrorCode::SUCCESS, Retreat::Misused),
        (
            ErrorCode::NOT_COMMITTED,
            Retreat::BackOff(Setback::Conflict),
        ),
        (
            ErrorCode::DATABASE_LOCKED,
            Retreat::BackOff(Setback::Uncounted),
        ),
        (ErrorCode::FUTURE_VERSION, Retreat::Pause(Setback::TooNew)),
        (ErrorCode::OPERATION_CANCELLED, Retreat::Surrender),
    ];
    retreats
        .into_iter()
        .for_each(|(code, retreat)| assert_eq!(Retreat::from(code), retreat));
    let growth = Growth {
        factor: 2.0,
        longest: 1.0,
        longest_when_constrained: 30.0,
    };
    assert_eq!(growth.next(0.9, ErrorCode::NOT_COMMITTED), 1.0);
    let constrained = ErrorCode::GRV_PROXY_MEMORY_LIMIT_EXCEEDED;
    assert_eq!(growth.next(0.9, constrained), 1.8);
    let uncertain = ErrorCode::REQUEST_MAYBE_DELIVERED;
    assert_eq!(CommitFailure::from(uncertain), CommitFailure::Uncertain);
    assert_eq!(
        CommitFailure::from(ErrorCode::BROKEN_PROMISE),
        CommitFailure::Unexpected
    );
}
