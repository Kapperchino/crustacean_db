use std::{cell::Cell, cmp::Ordering};

use crustacean_runtime::{notified::Notified, promise::Promised};

#[derive(Clone, Copy, Debug)]
struct Moment(f64);

impl PartialEq for Moment {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Moment {}

impl PartialOrd for Moment {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Moment {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct LeasePolicy {
    pub duration: f64,
    pub shortest_interval: f64,
    pub most_pending: usize,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Step {
    Rest(f64),
    Confirm,
    Postpone,
}

pub struct EpochLease {
    policy: LeasePolicy,
    asked_at: Cell<f64>,
    latency: Cell<f64>,
    pending: Cell<usize>,
    confirmed: Notified<Moment>,
}

impl EpochLease {
    const MARGIN: f64 = 0.0001;

    pub fn new(policy: LeasePolicy) -> Self {
        Self {
            policy,
            asked_at: Cell::new(0.0),
            latency: Cell::new(policy.duration),
            pending: Cell::new(0),
            confirmed: Notified::new(Moment(0.0)),
        }
    }

    pub fn ask(&self, now: f64) {
        self.asked_at.set(now);
        self.pending.set(self.pending.get() + 1);
    }

    pub fn confirm(&self, asked: f64, now: f64) {
        self.pending.set(self.pending.get() - 1);
        self.latency.set(now - asked);
        self.confirmed.set(self.confirmed.get().max(Moment(asked)));
    }

    pub fn postpone(&self, now: f64) {
        self.asked_at.set(now);
    }

    pub fn next_step(&self, now: f64) -> Step {
        let interval = self
            .policy
            .shortest_interval
            .max((self.policy.duration - self.latency.get()) / 2.0);
        let elapsed = now - self.asked_at.get();
        match (
            elapsed < interval,
            self.pending.get() < self.policy.most_pending,
        ) {
            (true, _) => Step::Rest(interval + Self::MARGIN - elapsed),
            (false, true) => Step::Confirm,
            (false, false) => Step::Postpone,
        }
    }

    pub fn holds(&self, now: f64) -> Promised<()> {
        match self.policy.duration > 0.0 {
            true => self.confirmed.at_least(Moment(now - self.policy.duration)),
            false => Promised::settled(Ok(())),
        }
    }
}
