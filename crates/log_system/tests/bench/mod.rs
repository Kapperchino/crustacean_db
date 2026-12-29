#![allow(dead_code)]

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    ops::Range,
    rc::Rc,
};

use crustacean_runtime::{
    event::Event,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    promise::Promise,
    tasks::TaskId,
};
use futures::{FutureExt, future::LocalBoxFuture};

#[derive(Clone, Default)]
pub struct Bench {
    pauses: Rc<RefCell<VecDeque<Promise<()>>>>,
    pub events: Rc<RefCell<Vec<Event>>>,
    pub clock: Rc<Cell<f64>>,
}

impl Bench {
    pub fn pass_time(&self) -> usize {
        let due = self.pauses.take();
        due.iter().for_each(|pause| pause.settle(Ok(())));
        due.len()
    }

    pub fn kinds(&self) -> Vec<String> {
        let events = self.events.borrow();
        let kinds = events.iter().map(|event| event.kind.to_string_lossy());
        kinds.map(Into::into).collect()
    }
}

impl Host for Bench {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }

    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        TaskId::detach(task);
    }

    fn now(&self) -> f64 {
        self.clock.get()
    }

    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }

    fn set_priority(&self, _priority: Priority) {}

    fn pause(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        let pause = Promise::default();
        let paused = pause.promised().boxed_local();
        self.pauses.borrow_mut().push_back(pause);
        paused
    }

    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }

    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.pause(0.0, priority)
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
        self.events.borrow_mut().push(event);
    }
}
