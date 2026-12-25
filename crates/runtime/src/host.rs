use std::ops::Range;

use futures::future::LocalBoxFuture;

use crate::{
    event::{Event, Severity},
    fault::Fault,
    priority::Priority,
};

pub type Operation<T> = LocalBoxFuture<'static, Result<T, Fault>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Setting {
    Simulated,
    Real,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Site {
    pub component: &'static str,
    pub number: u32,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Odds {
    Usual,
    Chance(f64),
}

pub trait Host: Clone + 'static {
    fn setting(&self) -> Setting;
    fn spawn(&self, task: LocalBoxFuture<'static, ()>);
    fn now(&self) -> f64;
    fn priority(&self) -> Priority;
    fn set_priority(&self, priority: Priority);
    fn pause(&self, seconds: f64, priority: Priority) -> Operation<()>;
    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()>;
    fn hand_over(&self, priority: Priority) -> Operation<()>;
    fn give_way(&self, priority: Priority) -> Option<Operation<()>>;
    fn breathe(&self) -> Option<Operation<()>>;
    fn misbehaves(&self, site: Site, odds: Odds) -> bool;
    fn scrutinizes(&self) -> bool {
        false
    }
    fn uniform(&self) -> f64;
    fn between(&self, range: Range<i64>) -> i64;
    fn skewed(&self, range: Range<i64>) -> i64;
    fn report(&self, event: Event);
    fn notices(&self, _severity: Severity) -> bool {
        true
    }
    fn mention(&self, event: Event, describe: impl FnOnce(Event) -> Event) {
        if self.notices(event.severity) {
            self.report(describe(event));
        }
    }
}
