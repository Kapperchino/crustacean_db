use std::{
    cell::{Cell, RefCell},
    ops::Range,
    rc::Rc,
};

use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    promise::Promise,
    tasks::TaskId,
};
use futures::future::LocalBoxFuture;

use crate::dice::Dice;

type Finish = Box<dyn FnOnce()>;

struct Waiting {
    due: f64,
    finish: Finish,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Weather {
    Stormy,
    Calm,
}

struct State {
    now: Cell<f64>,
    weather: Cell<Weather>,
    waiting: RefCell<Vec<Waiting>>,
    faults: RefCell<Vec<String>>,
    turns: Cell<usize>,
}

#[derive(Clone)]
pub struct Clock {
    pub dice: Dice,
    state: Rc<State>,
}

impl Clock {
    pub fn new(dice: Dice) -> Self {
        Self {
            dice,
            state: Rc::new(State {
                now: Cell::new(100.0),
                weather: Cell::new(Weather::Stormy),
                waiting: RefCell::default(),
                faults: RefCell::default(),
                turns: Cell::default(),
            }),
        }
    }

    pub fn run_for(&self, seconds: f64) {
        let end = self.state.now.get() + seconds;
        while let Some(finish) = self.next_before(end) {
            finish();
        }
        self.state.now.set(end);
    }

    pub fn calm(&self) {
        self.state.weather.set(Weather::Calm);
    }

    pub fn weather(&self) -> Weather {
        self.state.weather.get()
    }

    pub fn faults(&self) -> Vec<String> {
        self.state.faults.borrow().clone()
    }

    pub fn turns(&self) -> usize {
        self.state.turns.get()
    }

    pub fn storms(&self, odds: u64) -> bool {
        self.weather() == Weather::Stormy && self.dice.one_in(odds)
    }

    pub fn after<T: Clone + 'static>(
        &self,
        seconds: f64,
        outcome: impl FnOnce() -> Result<T, Fault> + 'static,
    ) -> Operation<T> {
        let promise = Promise::default();
        let promised = promise.promised();
        self.state.waiting.borrow_mut().push(Waiting {
            due: self.state.now.get() + seconds,
            finish: Box::new(move || promise.settle(outcome())),
        });
        Box::pin(promised)
    }

    pub fn soon<T: Clone + 'static>(&self, value: T) -> Operation<T> {
        self.after(self.uniform() * 0.1, || Ok(value))
    }

    fn next_before(&self, end: f64) -> Option<Finish> {
        let mut waiting = self.state.waiting.borrow_mut();
        let soonest = waiting
            .iter()
            .map(|waiting| waiting.due)
            .fold(f64::INFINITY, f64::min);
        let ready: Vec<usize> = (0..waiting.len())
            .filter(|place| waiting[*place].due == soonest && soonest <= end)
            .collect();
        (!ready.is_empty()).then(|| {
            self.state.now.set(soonest);
            let chosen = ready[self.dice.below(ready.len() as u64) as usize];
            waiting.swap_remove(chosen).finish
        })
    }
}

impl Host for Clock {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }

    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        TaskId::detach(task);
    }

    fn now(&self) -> f64 {
        self.state.now.get()
    }

    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }

    fn set_priority(&self, _priority: Priority) {}

    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        self.after(seconds, || Ok(()))
    }

    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }

    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.pause(0.0, priority)
    }

    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        self.state.turns.set(self.state.turns.get() + 1);
        None
    }

    fn breathe(&self) -> Option<Operation<()>> {
        None
    }

    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        self.storms(20)
    }

    fn uniform(&self) -> f64 {
        self.dice.below(1 << 30) as f64 / f64::from(1 << 30)
    }

    fn between(&self, range: Range<i64>) -> i64 {
        range.start + self.dice.below((range.end - range.start) as u64) as i64
    }

    fn skewed(&self, range: Range<i64>) -> i64 {
        self.between(range)
    }

    fn report(&self, event: Event) {
        if event.severity == Severity::Error {
            self.state.faults.borrow_mut().push(format!("{event:?}"));
        }
    }
}
