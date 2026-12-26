use std::{
    cell::{Cell, RefCell},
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

use crate::dice::Dice;

struct Alarm {
    time: f64,
    priority: Priority,
    promise: Promise<()>,
}

#[derive(Clone)]
pub struct Bench {
    pub dice: Dice,
    clock: Rc<Cell<f64>>,
    alarms: Rc<RefCell<Vec<Alarm>>>,
    events: Rc<RefCell<Vec<Event>>>,
}

impl Bench {
    pub fn new(dice: Dice) -> Self {
        Self {
            dice,
            clock: Rc::default(),
            alarms: Rc::default(),
            events: Rc::default(),
        }
    }

    pub fn events(&self) -> Vec<Event> {
        self.events.take()
    }

    pub fn run_for(&self, seconds: f64) {
        let end = self.clock.get() + seconds;
        while let Some(alarm) = self.next_alarm(end) {
            self.clock.set(alarm.time.max(self.clock.get()));
            alarm.promise.settle(Ok(()));
        }
        self.clock.set(end);
    }

    fn next_alarm(&self, end: f64) -> Option<Alarm> {
        let mut alarms = self.alarms.borrow_mut();
        let due = alarms
            .iter()
            .enumerate()
            .filter(|(_, alarm)| alarm.time <= end)
            .min_by(|(_, left), (_, right)| {
                left.time
                    .total_cmp(&right.time)
                    .then(right.priority.cmp(&left.priority))
            })
            .map(|(index, _)| index);
        due.map(|index| alarms.remove(index))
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

    fn pause(&self, seconds: f64, priority: Priority) -> Operation<()> {
        let promise = Promise::default();
        let promised = promise.promised();
        self.alarms.borrow_mut().push(Alarm {
            time: self.now() + seconds,
            priority,
            promise,
        });
        promised.boxed_local()
    }

    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds * (0.9 + 0.2 * self.uniform()), priority)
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
        self.dice.one_in(10)
    }

    fn uniform(&self) -> f64 {
        self.dice.below(1 << 20) as f64 / f64::from(1 << 20)
    }

    fn between(&self, range: Range<i64>) -> i64 {
        range.start + self.dice.below((range.end - range.start) as u64) as i64
    }

    fn skewed(&self, range: Range<i64>) -> i64 {
        self.between(range)
    }

    fn report(&self, event: Event) {
        self.events.borrow_mut().push(event);
    }
}
