use std::ops::Range;

use crustacean_runtime::{
    event::Event,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    tasks::TaskId,
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, ready},
};

#[derive(Clone, Copy, Debug)]
pub struct Offstage;

impl Host for Offstage {
    fn setting(&self) -> Setting {
        Setting::Real
    }

    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        TaskId::detach(task);
    }

    fn now(&self) -> f64 {
        0.0
    }

    fn priority(&self) -> Priority {
        Priority::ZERO
    }

    fn set_priority(&self, _: Priority) {}

    fn pause(&self, _: f64, _: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn pause_about(&self, _: f64, _: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn hand_over(&self, _: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn give_way(&self, _: Priority) -> Option<Operation<()>> {
        None
    }

    fn breathe(&self) -> Option<Operation<()>> {
        None
    }

    fn misbehaves(&self, _: Site, _: Odds) -> bool {
        false
    }

    fn uniform(&self) -> f64 {
        fastrand::f64()
    }

    fn between(&self, range: Range<i64>) -> i64 {
        fastrand::i64(range)
    }

    fn skewed(&self, range: Range<i64>) -> i64 {
        fastrand::i64(range)
    }

    fn report(&self, _: Event) {}
}
