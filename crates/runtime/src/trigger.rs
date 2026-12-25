use std::cell::RefCell;

use crate::promise::{Promise, Promised};

#[derive(Default)]
pub struct Trigger(RefCell<Promise<()>>);

impl Trigger {
    pub fn next(&self) -> Promised<()> {
        self.0.borrow().promised()
    }

    pub fn fire(&self) {
        let promise = self.0.take();
        promise.settle(Ok(()));
    }
}

#[derive(Default)]
pub struct Watched<V> {
    value: RefCell<V>,
    changed: Trigger,
}

impl<V: Clone + PartialEq> Watched<V> {
    pub fn new(value: V) -> Self {
        Self {
            value: RefCell::new(value),
            changed: Trigger::default(),
        }
    }

    pub fn get(&self) -> V {
        self.value.borrow().clone()
    }

    pub fn next_change(&self) -> Promised<()> {
        self.changed.next()
    }

    pub fn set(&self, value: V) {
        if self.value.replace(value.clone()) != value {
            self.changed.fire();
        }
    }
}
