use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
};

use crustacean_core::{tag::Tag, version::Version};
use crustacean_runtime::{promise::Promise, trigger::Trigger};
use itertools::Itertools;

#[derive(Default)]
pub struct Recovery {
    remaining: Cell<i64>,
    unpopped: RefCell<BTreeSet<Tag>>,
    older_generations: RefCell<BTreeMap<Tag, Vec<Version>>>,
    pub progressed: Trigger,
    pub complete: Promise<()>,
}

impl Recovery {
    pub fn expect(&self, tags: &[Tag], older_generations: &[Version]) {
        self.remaining.set(tags.len() as i64);
        self.unpopped.replace(tags.iter().copied().collect());
        if !older_generations.is_empty() {
            let generations = tags
                .iter()
                .map(|tag| (*tag, older_generations.to_vec()))
                .collect();
            self.older_generations.replace(generations);
        }
    }

    pub fn remaining(&self) -> i64 {
        self.remaining.get()
    }

    pub fn describe_unpopped(&self) -> String {
        let unpopped = self.unpopped.borrow();
        match unpopped.is_empty() {
            true => "[no items]".to_owned(),
            false => unpopped.iter().join(","),
        }
    }

    pub fn release(&self, tag: Tag) {
        self.remaining.set(self.remaining.get() - 1);
        self.unpopped.borrow_mut().remove(&tag);
    }

    pub fn retire_generations(&self, tag: Tag, popped: Version) {
        if self.drop_generations(tag, popped) > 0 {
            self.progressed.fire();
        }
    }

    fn drop_generations(&self, tag: Tag, popped: Version) -> usize {
        self.older_generations
            .borrow_mut()
            .get_mut(&tag)
            .map_or(0, |generations| {
                let retired = generations
                    .iter()
                    .rev()
                    .skip(1)
                    .take_while(|start| **start < popped)
                    .count();
                generations.truncate(generations.len() - retired);
                retired
            })
    }

    pub fn oldest_needed(&self) -> Option<Version> {
        self.older_generations
            .borrow()
            .values()
            .filter_map(|generations| generations.last())
            .min()
            .copied()
    }
}
