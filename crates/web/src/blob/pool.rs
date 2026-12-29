use std::{
    cell::RefCell,
    collections::{BTreeMap, VecDeque},
    rc::Rc,
};

use crate::destination::{Destination, Security};

pub struct Reusable<C> {
    pub connection: C,
    pub expires: f64,
}

pub struct Pool<C>(RefCell<VecDeque<Reusable<C>>>);

impl<C> Default for Pool<C> {
    fn default() -> Self {
        Self(RefCell::default())
    }
}

impl<C> Pool<C> {
    pub fn take(&self) -> Option<Reusable<C>> {
        self.0.borrow_mut().pop_front()
    }

    pub fn give_back(&self, reusable: Reusable<C>) {
        self.0.borrow_mut().push_back(reusable);
    }

    pub fn len(&self) -> usize {
        self.0.borrow().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PoolKey {
    pub destination: Destination,
    pub region: String,
    pub security: Security,
}

pub struct Pools<C>(RefCell<BTreeMap<PoolKey, Rc<Pool<C>>>>);

impl<C> Default for Pools<C> {
    fn default() -> Self {
        Self(RefCell::default())
    }
}

impl<C> Pools<C> {
    pub fn shared(&self, key: PoolKey) -> Rc<Pool<C>> {
        self.0.borrow_mut().entry(key).or_default().clone()
    }

    pub fn count(&self) -> usize {
        self.0.borrow().len()
    }

    pub fn connections(&self) -> usize {
        self.0.borrow().values().map(|pool| pool.len()).sum()
    }
}
