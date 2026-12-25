#![allow(dead_code)]

use std::{
    cell::{Cell, RefCell},
    ops::Range,
    rc::Rc,
};

use crustacean_runtime::{
    event::{Event, Severity, Value},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    tasks::TaskId,
};
use futures::{FutureExt, future::LocalBoxFuture};

#[derive(Clone)]
pub struct Bench {
    pub setting: Setting,
    pub reports: Rc<RefCell<Vec<Event>>>,
    pub pauses: Rc<RefCell<Vec<f64>>>,
    pub rest: Rest,
    pub rests: Rc<Cell<usize>>,
    pub clock: Rc<Cell<f64>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rest {
    Over,
    Endless,
}

const UNLIMITED: usize = usize::MAX;

impl Bench {
    pub fn new(setting: Setting) -> Self {
        Self {
            setting,
            reports: Rc::default(),
            pauses: Rc::default(),
            rest: Rest::Over,
            rests: Rc::new(Cell::new(UNLIMITED)),
            clock: Rc::default(),
        }
    }

    pub fn kinds(&self) -> Vec<String> {
        self.reports
            .borrow()
            .iter()
            .map(|event| event.kind.to_str().unwrap().to_owned())
            .collect()
    }

    pub fn severities(&self) -> Vec<Severity> {
        let reports = self.reports.borrow();
        reports.iter().map(|event| event.severity).collect()
    }

    pub fn details(&self, index: usize) -> Vec<String> {
        self.reports.borrow()[index]
            .details
            .iter()
            .map(|detail| {
                let value = match &detail.value {
                    Value::Number(number) => number.to_string(),
                    Value::Real(real) => real.to_string(),
                    Value::Text(text) => String::from_utf8(text.to_vec()).unwrap(),
                };
                format!("{}={value}", detail.name.to_str().unwrap())
            })
            .collect()
    }
}

impl Host for Bench {
    fn setting(&self) -> Setting {
        self.setting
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

    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        self.pauses.borrow_mut().push(seconds);
        match (self.rest, self.rests.get()) {
            (Rest::Over, left @ 1..) => {
                self.rests.set(left - 1);
                ready(Ok(()))
            }
            _ => futures::future::pending().boxed_local(),
        }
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
        self.reports.borrow_mut().push(event);
    }
}

pub fn ready<T: 'static>(outcome: Result<T, Fault>) -> Operation<T> {
    futures::future::ready(outcome).boxed_local()
}
