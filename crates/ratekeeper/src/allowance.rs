use crate::smoother::{Smoother, greater, lesser};

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct Release {
    pub window: f64,
    pub most_started: f64,
    pub most_idle_budget: f64,
}

#[derive(Clone, Copy, Debug)]
pub enum Backlog {
    Empty,
    Waiting,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Standing {
    Enabled = 0,
    Disabled = 1,
}

#[derive(Clone, Debug, PartialEq)]
#[repr(C)]
pub struct Allowance {
    rate: f64,
    limit: f64,
    budget: f64,
    standing: Standing,
    granted: Smoother,
    released: Smoother,
}

impl Allowance {
    pub fn new(rate: f64, window: f64, now: f64) -> Self {
        let mut granted = Smoother::new(window);
        granted.set_total(rate, now);
        Self {
            rate,
            limit: 0.0,
            budget: 0.0,
            standing: Standing::Disabled,
            granted,
            released: Smoother::new(window),
        }
    }

    pub fn rate(&self) -> f64 {
        self.rate
    }

    pub fn limit(&self) -> f64 {
        self.limit
    }

    pub fn start_window(&mut self, release: Release, now: f64) {
        let spare = self.granted.estimate(now) - self.released.rate(now);
        self.limit = release.window * spare;
    }

    pub fn admits(&self, started: i64, count: i64, release: Release) -> bool {
        (started + count) as f64 <= lesser(self.limit + self.budget, release.most_started)
    }

    pub fn end_window(
        &mut self,
        started: i64,
        backlog: Backlog,
        elapsed: f64,
        release: Release,
        now: f64,
    ) {
        let unused = elapsed * (self.limit - started as f64) / release.window;
        let budget = greater(0.0, self.budget + unused);
        self.budget = match backlog {
            Backlog::Empty => lesser(budget, release.most_idle_budget),
            Backlog::Waiting => budget,
        };
        self.released.add(started as f64, now);
    }

    pub fn disable(&mut self, now: f64) {
        self.standing = Standing::Disabled;
        self.granted.set_total(0.0, now);
    }

    pub fn set_rate(&mut self, rate: f64, now: f64) {
        assert!(rate >= 0.0 && rate.is_finite(), "a rate is finite");
        self.rate = rate;
        match self.standing {
            Standing::Disabled => self.granted.reset(rate),
            Standing::Enabled => self.granted.set_total(rate, now),
        }
        self.standing = Standing::Enabled;
    }
}
