use std::cmp::Ordering;

use crustacean_runtime::{
    event::{Event, Severity},
    host::Host,
};

const STANDSTILL: f64 = 1e-6;
const STANDSTILL_PENALTY: f64 = 1e6;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct LagLimits {
    pub soft: i64,
    pub hard: i64,
}

impl LagLimits {
    pub fn rate(&self, lag: i64) -> f64 {
        match (lag.cmp(&self.soft), lag.cmp(&self.hard)) {
            (_, Ordering::Equal | Ordering::Greater) => 0.0,
            (Ordering::Greater, Ordering::Less) => {
                1.0 - (lag - self.soft) as f64 / (self.hard - self.soft) as f64
            }
            (Ordering::Less | Ordering::Equal, Ordering::Less) => 1.0,
        }
    }

    pub fn reported_rate(&self, host: &impl Host, reported: f64, lag: i64) -> f64 {
        let rate = self.rate(lag);
        if rate != reported {
            host.report(
                Event::new(Severity::Debug, c"LocalRatekeeperChange")
                    .detail(c"Old", reported)
                    .detail(c"New", rate)
                    .detail(c"NonDurableVersions", lag),
            );
        }
        rate
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct QueueLimits {
    pub target: i64,
    pub spring: i64,
}

impl QueueLimits {
    pub fn penalty(&self, queued: i64, rate: f64) -> f64 {
        let spring = self.spring as f64;
        let relaxed = self.target as f64 - 2.0 * spring;
        let crowding = (queued as f64 - relaxed) / spring;
        let slowness = match rate < STANDSTILL {
            true => STANDSTILL_PENALTY,
            false => 1.0 / rate,
        };
        1f64.max(crowding).max(slowness)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Serve,
    Refuse,
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Admission {
    pub strained_below: f64,
    pub least_chance: f64,
}

impl Admission {
    pub fn judge(&self, host: &impl Host, rate: f64) -> Verdict {
        match rate < self.strained_below
            && host.uniform() > self.least_chance.max(rate / self.strained_below)
        {
            true => Verdict::Refuse,
            false => Verdict::Serve,
        }
    }
}
