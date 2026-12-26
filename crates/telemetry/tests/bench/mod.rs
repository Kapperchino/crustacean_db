#![allow(dead_code)]

use std::{
    cell::{Cell, RefCell},
    ops::Range,
    rc::Rc,
};

use crustacean_runtime::{
    event::{Event, Value},
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, pending, ready},
};

#[derive(Default)]
struct State {
    allowed: Cell<usize>,
    pauses: RefCell<Vec<f64>>,
    told: RefCell<Vec<String>>,
}

#[derive(Clone, Default)]
pub struct Bench(Rc<State>);

fn shown(value: &Value) -> String {
    match value {
        Value::Number(number) => number.to_string(),
        Value::Real(number) => number.to_string(),
        Value::Text(text) => String::from_utf8_lossy(text).into_owned(),
    }
}

impl Bench {
    pub fn allow_pauses(&self, count: usize) {
        self.0.allowed.set(count);
    }

    pub fn pauses(&self) -> Vec<f64> {
        self.0.pauses.borrow().clone()
    }

    pub fn told(&self) -> Vec<String> {
        self.0.told.take()
    }
}

impl Host for Bench {
    fn setting(&self) -> Setting {
        Setting::Real
    }
    fn spawn(&self, _task: LocalBoxFuture<'static, ()>) {}
    fn now(&self) -> f64 {
        64.5
    }
    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }
    fn set_priority(&self, _priority: Priority) {}
    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        self.0.pauses.borrow_mut().push(seconds);
        let allowed = self.0.allowed.get();
        self.0.allowed.set(allowed.saturating_sub(1));
        match allowed {
            0 => pending().boxed_local(),
            _ => ready(Ok(())).boxed_local(),
        }
    }
    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }
    fn hand_over(&self, _priority: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        None
    }
    fn breathe(&self) -> Option<Operation<()>> {
        None
    }
    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        false
    }
    fn uniform(&self) -> f64 {
        0.0
    }
    fn between(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn skewed(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn report(&self, event: Event) {
        let details = event.details.iter().map(|detail| {
            format!(
                " {}={}",
                detail.name.to_str().unwrap(),
                shown(&detail.value)
            )
        });
        let kind = event.kind.to_str().unwrap();
        let told = format!("{kind}{}", details.collect::<String>());
        self.0.told.borrow_mut().push(told);
    }
}
