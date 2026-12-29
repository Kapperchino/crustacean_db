use std::{cell::RefCell, collections::VecDeque};

use crustacean_core::error::ErrorCode;

use crate::{
    fault::Fault,
    promise::{Promise, Promised},
    trigger::Trigger,
};

struct Belt<T> {
    items: VecDeque<T>,
    ending: Option<Fault>,
}

pub struct Conveyor<T> {
    belt: RefCell<Belt<T>>,
    arrived: Trigger,
    emptied: Trigger,
    ended: Promise<()>,
    failed: Promise<()>,
}

impl<T> Default for Conveyor<T> {
    fn default() -> Self {
        Self {
            belt: RefCell::new(Belt {
                items: VecDeque::new(),
                ending: None,
            }),
            arrived: Trigger::default(),
            emptied: Trigger::default(),
            ended: Promise::default(),
            failed: Promise::default(),
        }
    }
}

impl<T> Belt<T> {
    fn put(&mut self, item: T) {
        if self.ending.is_none() {
            self.items.push_back(item);
        }
    }
}

impl<T> Conveyor<T> {
    pub fn put(&self, item: T) {
        self.belt.borrow_mut().put(item);
        self.arrived.fire();
    }

    pub fn end(&self, fault: Fault) {
        let earlier = self.ending();
        if earlier.is_none() {
            self.belt.borrow_mut().ending = Some(fault);
            self.ended.settle(Err(fault));
            if ![ErrorCode::END_OF_STREAM, ErrorCode::BROKEN_PROMISE].contains(&fault.code) {
                self.failed.settle(Err(fault));
            }
            self.arrived.fire();
        }
    }

    pub fn is_empty(&self) -> bool {
        self.belt.borrow().items.is_empty()
    }

    pub fn has_ended(&self) -> bool {
        self.ending().is_some()
    }

    fn ending(&self) -> Option<Fault> {
        self.belt.borrow().ending
    }

    pub fn ended(&self) -> Promised<()> {
        self.ended.promised()
    }

    pub fn failed(&self) -> Promised<()> {
        match self.ending() {
            Some(fault) if fault.code != ErrorCode::END_OF_STREAM => Promised::settled(Err(fault)),
            _ => self.failed.promised(),
        }
    }

    pub fn emptied(&self) -> Promised<()> {
        match self.is_empty() {
            true => Promised::settled(Ok(())),
            false => self.emptied.next(),
        }
    }

    fn take(&self) -> Option<Result<T, Fault>> {
        let mut belt = self.belt.borrow_mut();
        let item = belt.items.pop_front();
        let is_last = item.is_some() && belt.items.is_empty();
        let taken = item.map(Ok).or_else(|| belt.ending.map(Err));
        drop(belt);
        if is_last {
            self.emptied.fire();
        }
        taken
    }

    pub async fn next(&self) -> Result<T, Fault> {
        let mut taken = self.take();
        while taken.is_none() {
            self.arrived.next().await?;
            taken = self.take();
        }
        taken.unwrap_or(Err(Fault::INTERNAL))
    }
}

#[cfg(test)]
mod tests {
    use futures::{FutureExt, executor::block_on};

    use super::*;

    const FINISHED: Fault = Fault::genuine(ErrorCode::END_OF_STREAM);

    #[test]
    fn items_arrive_in_order_before_the_ending() {
        let conveyor = Conveyor::default();
        conveyor.put(1);
        conveyor.put(2);
        conveyor.end(FINISHED);
        conveyor.put(3);
        let emptied = conveyor.emptied();
        assert_eq!(block_on(conveyor.next()), Ok(1));
        assert_eq!(emptied.clone().now_or_never(), None);
        assert_eq!(block_on(conveyor.next()), Ok(2));
        assert_eq!(emptied.now_or_never(), Some(Ok(())));
        assert_eq!(block_on(conveyor.next()), Err(FINISHED));
        assert_eq!(block_on(conveyor.next()), Err(FINISHED));
        assert_eq!(conveyor.ended().now_or_never(), Some(Err(FINISHED)));
    }

    #[test]
    fn a_regular_ending_is_no_failure() {
        let [finished, failing] = [(); 2].map(|()| Conveyor::default());
        [&finished, &failing]
            .iter()
            .for_each(|conveyor| conveyor.put(1));
        let [first, second] = [&finished, &failing].map(Conveyor::failed);
        let lost = Fault::genuine(ErrorCode::CONNECTION_FAILED);
        finished.end(FINISHED);
        failing.end(lost);
        failing.end(FINISHED);
        assert_eq!(first.now_or_never(), None);
        assert_eq!(finished.failed().now_or_never(), None);
        assert_eq!(second.now_or_never(), Some(Err(lost)));
        assert_eq!(block_on(failing.next()), Ok(1));
        assert_eq!(block_on(failing.next()), Err(lost));
    }
}
