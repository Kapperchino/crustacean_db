use std::cell::RefCell;

use crate::promise::{Promise, Promised};

struct Waiter<V> {
    limit: V,
    promise: Promise<()>,
}

struct Waiters<V>(Vec<Waiter<V>>);

impl<V: Ord> Waiters<V> {
    fn push(&mut self, waiter: Waiter<V>) {
        self.0.push(waiter);
        self.rise(self.0.len() - 1);
    }

    fn pop_reached(&mut self, value: &V) -> Option<Promise<()>> {
        self.0
            .first()
            .is_some_and(|waiter| waiter.limit <= *value)
            .then(|| self.pop_first())
    }

    fn pop_first(&mut self) -> Promise<()> {
        let hole = self.sink();
        let first = self.0.swap_remove(hole);
        if hole < self.0.len() {
            self.rise(hole);
        }
        first.promise
    }

    fn rise(&mut self, from: usize) {
        let mut place = from;
        while let Some(parent) = self.later_parent(place) {
            self.0.swap(parent, place);
            place = parent;
        }
    }

    fn sink(&mut self) -> usize {
        let mut place = 0;
        while let Some(child) = self.earlier_child(place) {
            self.0.swap(place, child);
            place = child;
        }
        place
    }

    fn later_parent(&self, place: usize) -> Option<usize> {
        place
            .checked_sub(1)
            .map(|sibling| sibling / 2)
            .filter(|parent| self.0[*parent].limit > self.0[place].limit)
    }

    fn earlier_child(&self, place: usize) -> Option<usize> {
        let (left, right) = (2 * place + 1, 2 * place + 2);
        self.0.get(left).map(|first| match self.0.get(right) {
            Some(second) if first.limit > second.limit => right,
            _ => left,
        })
    }
}

struct State<V> {
    value: V,
    waiters: Waiters<V>,
}

pub struct Notified<V>(RefCell<State<V>>);

impl<V: Copy + Ord> Notified<V> {
    pub fn new(value: V) -> Self {
        Self(RefCell::new(State {
            value,
            waiters: Waiters(Vec::new()),
        }))
    }

    pub fn get(&self) -> V {
        self.0.borrow().value
    }

    pub fn at_least(&self, limit: V) -> Promised<()> {
        let mut state = self.0.borrow_mut();
        match state.value >= limit {
            true => Promised::settled(Ok(())),
            false => {
                let promise = Promise::default();
                let promised = promise.promised();
                state.waiters.push(Waiter { limit, promise });
                promised
            }
        }
    }

    pub fn set(&self, value: V) {
        self.advance(value)
            .into_iter()
            .for_each(|promise| promise.settle(Ok(())));
    }

    pub fn waiting(&self) -> usize {
        self.0.borrow().waiters.0.len()
    }

    fn advance(&self, value: V) -> Vec<Promise<()>> {
        let mut state = self.0.borrow_mut();
        assert!(value >= state.value, "a notified value never decreases");
        state.value = value;
        std::iter::from_fn(|| state.waiters.pop_reached(&value)).collect()
    }
}
