#![allow(dead_code)]

pub mod desk;
pub mod history;
pub mod post;
pub mod store;

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ffi::CStr,
    ops::Range,
    rc::Rc,
};

use crustacean_backup::actor::Actor;
use crustacean_runtime::{
    event::{Event, Severity, Value},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    promise::Promise,
    tasks::TaskId,
};
use futures::{FutureExt, future::LocalBoxFuture};

#[derive(Clone)]
pub struct Dice(Rc<Cell<u64>>);

impl Dice {
    pub fn seeded(seed: u64) -> Self {
        Self(Rc::new(Cell::new(
            seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1,
        )))
    }

    pub fn roll(&self) -> u64 {
        let mut state = self.0.get();
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        self.0.set(state);
        state.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    pub fn below(&self, limit: u64) -> u64 {
        (self.roll() >> 16) % limit
    }

    pub fn one_in(&self, odds: u64) -> bool {
        self.below(odds) == 0
    }
}

#[derive(Default)]
struct Clock {
    nanoseconds: u64,
    tickets: u64,
    alarms: BTreeMap<(u64, u64), Promise<()>>,
}

#[derive(Clone)]
pub struct Bench {
    pub dice: Dice,
    clock: Rc<RefCell<Clock>>,
    events: Rc<RefCell<Vec<Event>>>,
    setting: Rc<Cell<Setting>>,
    attention: Rc<Cell<Attention>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Attention {
    Everything,
    Noteworthy,
}

impl Bench {
    pub fn new(dice: &Dice) -> Self {
        Self {
            dice: dice.clone(),
            clock: Rc::default(),
            events: Rc::default(),
            setting: Rc::new(Cell::new(Setting::Simulated)),
            attention: Rc::new(Cell::new(Attention::Everything)),
        }
    }

    pub fn leave_simulation(&self) {
        self.setting.set(Setting::Real);
    }

    pub fn attend_to(&self, attention: Attention) {
        self.attention.set(attention);
    }

    pub fn reported(&self) -> usize {
        self.events.borrow().len()
    }

    pub fn events(&self, kind: &CStr) -> Vec<Event> {
        self.events
            .borrow()
            .iter()
            .filter(|event| event.kind == kind)
            .cloned()
            .collect()
    }

    pub fn everything(&self) -> Vec<Event> {
        self.events.borrow().clone()
    }

    pub fn errors(&self) -> Vec<Event> {
        self.events
            .borrow()
            .iter()
            .filter(|event| event.severity == Severity::Error)
            .cloned()
            .collect()
    }

    pub fn after(&self, seconds: f64) -> Operation<()> {
        let promise = Promise::default();
        let promised = promise.promised();
        let mut clock = self.clock.borrow_mut();
        clock.tickets += 1;
        let alarm = (clock.nanoseconds + (seconds * 1e9) as u64, clock.tickets);
        clock.alarms.insert(alarm, promise);
        promised.boxed_local()
    }

    pub fn soon(&self) -> Operation<()> {
        self.after(self.dice.below(1_000_000) as f64 / 1e8)
    }

    pub fn step(&self) {
        let ((time, _), promise) = self
            .clock
            .borrow_mut()
            .alarms
            .pop_first()
            .expect("the work is stuck");
        self.clock.borrow_mut().nanoseconds = time;
        promise.settle(Ok(()));
    }

    pub fn finish<T: Clone + 'static>(&self, actor: &Actor<T>) -> Result<T, Fault> {
        while actor.outcome().is_none() {
            self.step();
        }
        actor.outcome().expect("the work finished")
    }
}

impl Host for Bench {
    fn setting(&self) -> Setting {
        self.setting.get()
    }

    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        TaskId::detach(task);
    }

    fn now(&self) -> f64 {
        self.clock.borrow().nanoseconds as f64 / 1e9
    }

    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }

    fn set_priority(&self, _priority: Priority) {}

    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        self.after(seconds)
    }

    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }

    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.pause(0.0, priority)
    }

    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        self.dice.one_in(3).then(|| self.soon())
    }

    fn breathe(&self) -> Option<Operation<()>> {
        self.give_way(Priority::DEFAULT_YIELD)
    }

    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        false
    }

    fn scrutinizes(&self) -> bool {
        true
    }

    fn uniform(&self) -> f64 {
        self.dice.below(1 << 40) as f64 / (1_u64 << 40) as f64
    }

    fn between(&self, range: Range<i64>) -> i64 {
        let width = (range.end - range.start) as u64;
        range.start + self.dice.below(width) as i64
    }

    fn skewed(&self, range: Range<i64>) -> i64 {
        self.between(range)
    }

    fn notices(&self, severity: Severity) -> bool {
        self.attention.get() == Attention::Everything || severity != Severity::Verbose
    }

    fn report(&self, event: Event) {
        self.events.borrow_mut().push(event);
    }
}

pub fn shown(event: &Event) -> Vec<String> {
    event
        .details
        .iter()
        .map(|detail| {
            let name = detail.name.to_string_lossy();
            match &detail.value {
                Value::Number(number) => format!("{name}={number}"),
                Value::Real(number) => format!("{name}={number}"),
                Value::Text(text) => format!("{name}={}", text.escape_ascii()),
            }
        })
        .collect()
}
