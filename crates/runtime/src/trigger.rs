use std::cell::RefCell;

use crate::{
    fault::Fault,
    promise::{Promise, Promised},
};

#[derive(Default)]
pub struct Trigger(RefCell<Promise<()>>);

impl Trigger {
    pub fn next(&self) -> Promised<()> {
        self.0.borrow().promised()
    }

    pub fn fire(&self) {
        self.settle(Ok(()));
    }

    pub fn abandon(&self, fault: Fault) {
        self.settle(Err(fault));
    }

    fn settle(&self, outcome: Result<(), Fault>) {
        let promise = self.0.take();
        promise.settle(outcome);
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

    pub fn with<T>(&self, look: impl FnOnce(&V) -> T) -> T {
        look(&self.value.borrow())
    }

    pub fn next_change(&self) -> Promised<()> {
        self.changed.next()
    }

    pub fn renew(&self, value: V) {
        self.value.replace(value);
        self.changed.fire();
    }

    pub fn abandon(&self, fault: Fault) {
        self.changed.abandon(fault);
    }

    pub fn set(&self, value: V) {
        if self.value.replace(value.clone()) != value {
            self.changed.fire();
        }
    }
}
