use std::cell::Cell;

use crustacean_ratekeeper::allowance::Backlog;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Throttling {
    Unthrottled,
    Batch,
    Everything,
}

#[derive(Default)]
pub struct Strain(Cell<Option<f64>>);

impl Strain {
    pub fn observe(&self, now: f64, backlog: Backlog) {
        self.0.set(match backlog {
            Backlog::Empty => None,
            Backlog::Waiting => Some(self.0.get().unwrap_or(now)),
        });
    }

    pub fn lasts(&self, now: f64, longer_than: f64) -> bool {
        self.0.get().is_some_and(|since| now - since > longer_than)
    }
}
