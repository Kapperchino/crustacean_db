use std::{
    cell::{Cell, RefCell},
    ops::Range,
    rc::Rc,
};

use crustacean_runtime::{
    event::Event,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    promise::Promised,
    tasks::TaskId,
};
use futures::{FutureExt, future::LocalBoxFuture};

const MOST_RECORDS: usize = 10_000;

fn record<T>(records: &RefCell<Vec<T>>, record: T) {
    let mut records = records.borrow_mut();
    assert!(records.len() < MOST_RECORDS, "the tested loop never ends");
    records.push(record);
}

#[derive(Clone)]
pub struct Bench {
    dice: Rc<Cell<u64>>,
    pub events: Rc<RefCell<Vec<Event>>>,
    pub pauses: Rc<RefCell<Vec<f64>>>,
}

impl Bench {
    pub fn seeded(seed: u64) -> Self {
        Self {
            dice: Rc::new(Cell::new(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)),
            events: Rc::default(),
            pauses: Rc::default(),
        }
    }

    pub fn below(&self, limit: usize) -> usize {
        let mut state = self.dice.get();
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        self.dice.set(state);
        ((state.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 16) % limit as u64) as usize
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
        0.0
    }

    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }

    fn set_priority(&self, _priority: Priority) {}

    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        record(&self.pauses, seconds);
        Promised::settled(Ok(())).boxed_local()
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
        self.below(1 << 30) as f64 / (1u64 << 30) as f64
    }

    fn between(&self, range: Range<i64>) -> i64 {
        range.start + self.below((range.end - range.start) as usize) as i64
    }

    fn skewed(&self, range: Range<i64>) -> i64 {
        self.between(range)
    }

    fn report(&self, event: Event) {
        record(&self.events, event);
    }
}
