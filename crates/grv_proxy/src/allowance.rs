use crustacean_ratekeeper::allowance::{Allowance, Backlog, Release};

use crate::{request::Urgency, start::Tally};

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Limits {
    pub normal: f64,
    pub batch: f64,
}

#[derive(Clone, Copy, Debug)]
pub struct Backlogs {
    pub normal: Backlog,
    pub batch: Backlog,
}

pub struct Allowances {
    release: Release,
    normal: Allowance,
    batch: Allowance,
}

impl Allowances {
    const UNTOLD: Limits = Limits {
        normal: 10.0,
        batch: 0.0,
    };

    pub fn starting_at(now: f64, release: Release) -> Self {
        Self {
            release,
            normal: Allowance::new(Self::UNTOLD.normal, release.window, now),
            batch: Allowance::new(Self::UNTOLD.batch, release.window, now),
        }
    }

    pub fn set_rates(&mut self, rates: Limits, now: f64) {
        self.normal.set_rate(rates.normal, now);
        self.batch.set_rate(rates.batch, now);
    }

    pub fn disable(&mut self, now: f64) {
        self.normal.disable(now);
        self.batch.disable(now);
    }

    pub fn batch_rate(&self) -> f64 {
        self.batch.rate()
    }

    pub fn open(&mut self, now: f64) -> Limits {
        self.normal.start_window(self.release, now);
        self.batch.start_window(self.release, now);
        Limits {
            normal: self.normal.limit(),
            batch: self.batch.limit(),
        }
    }

    pub fn permit(&self, urgency: Urgency, started: i64, more: i64) -> bool {
        let normal = || self.normal.admits(started, more, self.release);
        match urgency {
            Urgency::Immediate => true,
            Urgency::Normal => normal(),
            Urgency::Batch => self.batch.admits(started, more, self.release) && normal(),
        }
    }

    pub fn close(&mut self, started: Tally, backlogs: Backlogs, elapsed: f64, now: f64) {
        self.normal.end_window(
            started.immediate + started.normal,
            backlogs.normal,
            elapsed,
            self.release,
            now,
        );
        self.batch
            .end_window(started.total(), backlogs.batch, elapsed, self.release, now);
    }
}
