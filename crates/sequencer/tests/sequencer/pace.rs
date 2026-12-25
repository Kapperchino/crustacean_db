use crustacean_core::version::Version;
use crustacean_sequencer::pace::{Drift, Pace, Reading};

const DRIFT: Drift = Drift {
    fraction: 0.1,
    limit: 1_000_000,
};

struct Case {
    current: i64,
    time: f64,
    epoch: i64,
    step: i64,
    drift: Drift,
}

impl Case {
    fn next(&self) -> i64 {
        let pace = Pace {
            per_second: 1_000_000,
            longest_step: 5_000_000,
            drift: self.drift,
        };
        let reading = Reading {
            time: self.time,
            epoch: Version(self.epoch),
        };
        pace.steer(Version(self.current), self.step, reading).0
    }
}

fn next(current: i64, time: f64, epoch: i64, step: i64) -> i64 {
    Case {
        current,
        time,
        epoch,
        step,
        drift: DRIFT,
    }
    .next()
}

#[test]
fn versions_jump_to_the_clock_when_it_is_near() {
    assert_eq!(next(0, 1.0, 0, 1_000_000), 1_000_000);
    assert_eq!(next(1_000_000, 1.5, 0, 100), 1_000_110);
    assert_eq!(next(1_000_000, 1.5, 0, 550_000), 1_500_000);
}

#[test]
fn small_steps_always_advance_by_one_version() {
    let slow = Case {
        current: 1_000_000,
        time: 2.0,
        epoch: 0,
        step: 1,
        drift: Drift {
            fraction: 0.0001,
            limit: 1_000_000,
        },
    };
    assert_eq!(slow.next(), 1_000_001);
    assert_eq!(next(1_000_000, 0.0, 0, 1), 1_000_001);
}

#[test]
fn drift_never_exceeds_its_limit() {
    assert_eq!(next(1_000_000, 10.0, 0, 5_000_000), 6_500_000);
    assert_eq!(next(1_000_000, 20.0, 0, 15_000_000), 17_000_000);
}

#[test]
fn a_positive_epoch_delays_versions() {
    assert_eq!(next(1_000_000, 3.0, 1_000_000, 1_000_000), 2_000_000);
    assert_eq!(next(1_000_000, 3.0, 1_000_000, 100), 1_000_110);
}

#[test]
fn a_negative_epoch_hastens_versions() {
    assert_eq!(next(0, 2.0, -1_000_000, 3_000_000), 3_000_000);
    assert_eq!(next(0, 2.0, -1_000_000, 500_000), 550_000);
}

#[test]
fn steps_follow_elapsed_time_within_bounds() {
    let pace = Pace {
        per_second: 1_000_000,
        longest_step: 5_000_000,
        drift: DRIFT,
    };
    assert_eq!(pace.step(0.0), 1);
    assert_eq!(pace.step(-1.0), 1);
    assert_eq!(pace.step(0.25), 250_000);
    assert_eq!(pace.step(60.0), 5_000_000);
}
