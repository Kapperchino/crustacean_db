use std::collections::HashMap;

use bytes::Bytes;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct BackoffPolicy {
    pub first: f64,
    pub growth: f64,
    pub longest: f64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Backoff {
    delay: f64,
}

impl Backoff {
    pub fn after(delay: f64) -> Self {
        Self { delay }
    }

    pub fn delay(&self) -> f64 {
        self.delay
    }

    pub fn relax(&mut self, policy: &BackoffPolicy) {
        let relaxed = self.delay / policy.growth;
        self.delay = match relaxed < policy.first {
            true => 0.0,
            false => relaxed,
        };
    }

    pub fn lengthen(&mut self, policy: &BackoffPolicy) {
        self.delay = match self.delay == 0.0 {
            true => policy.first,
            false => (self.delay * policy.growth).min(policy.longest),
        };
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Absence {
    since: f64,
    refreshed: f64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RefreshPolicy {
    pub grace: f64,
    pub interval: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Health {
    Reachable,
    OnlyEndpointFailed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Keep,
    Refresh,
}

#[derive(Default)]
pub struct Absences(HashMap<Bytes, Absence>);

impl Absences {
    pub fn judge(
        &mut self,
        endpoint: Bytes,
        health: Health,
        now: f64,
        policy: &RefreshPolicy,
    ) -> Verdict {
        match health {
            Health::Reachable => {
                self.0.remove(&endpoint);
                Verdict::Keep
            }
            Health::OnlyEndpointFailed => {
                let absence = self.0.entry(endpoint).or_insert(Absence {
                    since: now,
                    refreshed: now,
                });
                let is_due =
                    now - absence.since < policy.grace || now - absence.refreshed > policy.interval;
                match is_due {
                    true => {
                        absence.refreshed = now;
                        Verdict::Refresh
                    }
                    false => Verdict::Keep,
                }
            }
        }
    }
}
