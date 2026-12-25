use std::{cell::RefCell, collections::BTreeMap};

use crustacean_core::tag::Tag;
use crustacean_runtime::promise::{Promise, Promised};

#[derive(Default)]
pub struct Arrivals(RefCell<BTreeMap<Tag, Promise<()>>>);

impl Arrivals {
    pub fn next(&self, tag: Tag) -> Promised<()> {
        self.0.borrow_mut().entry(tag).or_default().promised()
    }

    pub fn announce(&self, tag: Tag) {
        let awaited = self.0.borrow_mut().remove(&tag);
        if let Some(awaited) = awaited {
            awaited.settle(Ok(()));
        }
    }

    pub fn release(&self) -> Vec<Tag> {
        let awaited = self.0.take();
        awaited
            .into_iter()
            .map(|(tag, awaited)| {
                awaited.settle(Ok(()));
                tag
            })
            .collect()
    }
}
