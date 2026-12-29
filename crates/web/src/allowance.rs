use std::cell::Cell;

use crustacean_runtime::{
    host::{Host, Operation},
    priority::Priority,
};

pub trait Allowance: 'static {
    fn allow(&self, units: i64) -> Option<Operation<()>>;
    fn give_back(&self, units: i64);
}

pub struct Unlimited;

impl Allowance for Unlimited {
    fn allow(&self, _units: i64) -> Option<Operation<()>> {
        None
    }

    fn give_back(&self, _units: i64) {}
}

pub struct SpeedLimit<H: Host> {
    host: H,
    per_second: i64,
    budget: Cell<i64>,
    replenished: Cell<f64>,
}

impl<H: Host> SpeedLimit<H> {
    pub fn new(host: H, per_second: i64) -> Self {
        Self {
            replenished: Cell::new(host.now()),
            budget: Cell::new(0),
            host,
            per_second,
        }
    }
}

impl<H: Host> Allowance for SpeedLimit<H> {
    fn allow(&self, units: i64) -> Option<Operation<()>> {
        let now = self.host.now();
        let earned = self.per_second as f64 * (now - self.replenished.replace(now));
        match earned >= f64::from(i32::MAX) {
            true => self.budget.set(self.per_second),
            false => self.give_back(earned as i64),
        }
        let budget = self.budget.get() - units;
        self.budget.set(budget);
        (budget < 0).then(|| {
            let seconds = -budget as f64 / self.per_second as f64;
            self.host.pause(seconds, Priority::DEFAULT_DELAY)
        })
    }

    fn give_back(&self, units: i64) {
        let budget = self.budget.get().saturating_add(units.max(0));
        self.budget.set(budget.min(self.per_second));
    }
}
