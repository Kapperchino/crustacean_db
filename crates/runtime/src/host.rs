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
    fn timer(&self) -> f64 {
        self.now()
    }
    fn priority(&self) -> Priority;
    fn set_priority(&self, priority: Priority);
    fn pause(&self, seconds: f64, priority: Priority) -> Operation<()>;
    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()>;
    fn hand_over(&self, priority: Priority) -> Operation<()>;
    fn give_way(&self, priority: Priority) -> Option<Operation<()>>;
    fn breathe(&self) -> Option<Operation<()>>;
    fn is_pressed(&self, _priority: Priority) -> bool {
        false
    }
    fn misbehaves(&self, site: Site, odds: Odds) -> bool;
    fn scrutinizes(&self) -> bool {
        false
    }
    fn uniform(&self) -> f64;
    fn between(&self, range: Range<i64>) -> i64;
    fn skewed(&self, range: Range<i64>) -> i64;
    fn report(&self, event: Event);
    fn report_with(&self, event: Event, further: impl FnOnce() -> Vec<Event>) {
        self.report(event);
        further().into_iter().for_each(|event| self.report(event));
    }
    fn notices(&self, _severity: Severity) -> bool {
        true
    }
    fn mention(&self, event: Event, describe: impl FnOnce(Event) -> Event) {
        if self.notices(event.severity) {
            self.report(describe(event));
        }
    }
}

pub trait Hosted: Clone + 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
}

impl<T: Hosted> Host for T {
    fn setting(&self) -> Setting {
        self.host().setting()
    }

    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        self.host().spawn(task);
    }

    fn now(&self) -> f64 {
        self.host().now()
    }

    fn timer(&self) -> f64 {
        self.host().timer()
    }

    fn priority(&self) -> Priority {
        self.host().priority()
    }

    fn set_priority(&self, priority: Priority) {
        self.host().set_priority(priority);
    }

    fn pause(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.host().pause(seconds, priority)
    }

    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.host().pause_about(seconds, priority)
    }

    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.host().hand_over(priority)
    }

    fn give_way(&self, priority: Priority) -> Option<Operation<()>> {
        self.host().give_way(priority)
    }

    fn breathe(&self) -> Option<Operation<()>> {
        self.host().breathe()
    }

    fn is_pressed(&self, priority: Priority) -> bool {
        self.host().is_pressed(priority)
    }

    fn misbehaves(&self, site: Site, odds: Odds) -> bool {
        self.host().misbehaves(site, odds)
    }

    fn scrutinizes(&self) -> bool {
        self.host().scrutinizes()
    }

    fn uniform(&self) -> f64 {
        self.host().uniform()
    }

    fn between(&self, range: Range<i64>) -> i64 {
        self.host().between(range)
    }

    fn skewed(&self, range: Range<i64>) -> i64 {
        self.host().skewed(range)
    }

    fn report(&self, event: Event) {
        self.host().report(event);
    }

    fn report_with(&self, event: Event, further: impl FnOnce() -> Vec<Event>) {
        self.host().report_with(event, further);
    }

    fn notices(&self, severity: Severity) -> bool {
        self.host().notices(severity)
    }
}
