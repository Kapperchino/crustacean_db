use std::{cell::RefCell, collections::VecDeque};

use crustacean_runtime::{fault::Fault, trigger::Trigger};

pub struct Tray<T> {
    waiting: RefCell<VecDeque<T>>,
    arrived: Trigger,
}

impl<T> Default for Tray<T> {
    fn default() -> Self {
        Self {
            waiting: RefCell::default(),
            arrived: Trigger::default(),
        }
    }
}

impl<T> Tray<T> {
    pub fn put(&self, item: T) {
        self.waiting.borrow_mut().push_back(item);
        self.arrived.fire();
    }

    pub async fn next(&self) -> Result<T, Fault> {
        let mut item = self.take();
        while item.is_none() {
            self.arrived.next().await?;
            item = self.take();
        }
        item.ok_or(Fault::INTERNAL)
    }

    fn take(&self) -> Option<T> {
        self.waiting.borrow_mut().pop_front()
    }
}
