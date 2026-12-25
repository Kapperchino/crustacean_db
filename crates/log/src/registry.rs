use std::{
    cell::RefCell,
    collections::{BTreeMap, VecDeque},
    rc::Rc,
};

use crustacean_runtime::host::Host;

use crate::{generation::Generation, identity::LogId};

pub struct Registry<H: Host> {
    generations: RefCell<BTreeMap<LogId, Rc<Generation<H>>>>,
    spill_order: RefCell<VecDeque<LogId>>,
    pop_order: RefCell<VecDeque<LogId>>,
}

impl<H: Host> Default for Registry<H> {
    fn default() -> Self {
        Self {
            generations: RefCell::default(),
            spill_order: RefCell::default(),
            pop_order: RefCell::default(),
        }
    }
}

impl<H: Host> Registry<H> {
    pub fn enroll(&self, generation: Rc<Generation<H>>) {
        let id = generation.settings.id;
        let replaced = self.generations.borrow_mut().insert(id, generation);
        drop(replaced);
    }

    pub fn get(&self, id: LogId) -> Option<Rc<Generation<H>>> {
        self.generations.borrow().get(&id).cloned()
    }

    pub fn all(&self) -> Vec<Rc<Generation<H>>> {
        self.generations.borrow().values().cloned().collect()
    }

    pub fn count(&self) -> usize {
        self.generations.borrow().len()
    }

    pub fn remove(&self, id: LogId) {
        let removed = self.generations.borrow_mut().remove(&id);
        drop(removed);
        self.skip_removed(&self.pop_order);
    }

    pub fn clear(&self) {
        let removed = self.generations.take();
        drop(removed);
    }

    pub fn append_to_pop(&self, id: LogId) {
        self.pop_order.borrow_mut().push_back(id);
    }

    pub fn append_to_spill(&self, id: LogId) {
        let mut order = self.spill_order.borrow_mut();
        if order.back() != Some(&id) {
            order.push_back(id);
        }
    }

    pub fn next_to_pop(&self) -> Option<Rc<Generation<H>>> {
        let oldest = self.pop_order.borrow().front().copied()?;
        self.get(oldest)
    }

    pub fn next_to_spill(&self) -> Option<Rc<Generation<H>>> {
        self.skip_removed(&self.spill_order);
        let oldest = self.spill_order.borrow().front().copied()?;
        self.get(oldest)
    }

    pub fn is_last_to_spill(&self) -> bool {
        self.spill_order.borrow().len() == 1
    }

    pub fn finish_spilling(&self) {
        self.spill_order.borrow_mut().pop_front();
    }

    fn skip_removed(&self, order: &RefCell<VecDeque<LogId>>) {
        let generations = self.generations.borrow();
        let mut order = order.borrow_mut();
        let removed = order
            .iter()
            .take_while(|id| !generations.contains_key(id))
            .count();
        order.drain(..removed);
    }
}
