use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crate::promise::{Promise, Promised};

#[derive(Default)]
struct Tally {
    running: Cell<usize>,
    idle: RefCell<Promise<()>>,
}

#[derive(Clone, Default)]
pub struct Activity(Rc<Tally>);

pub struct Presence(Rc<Tally>);

impl Activity {
    pub fn enter(&self) -> Presence {
        self.0.running.set(self.0.running.get() + 1);
        Presence(self.0.clone())
    }

    pub fn idle(&self) -> Promised<()> {
        match self.0.running.get() {
            0 => Promised::settled(Ok(())),
            _ => self.0.idle.borrow().promised(),
        }
    }
}

impl Drop for Presence {
    fn drop(&mut self) {
        let remaining = self.0.running.get() - 1;
        self.0.running.set(remaining);
        if remaining == 0 {
            let idle = self.0.idle.take();
            idle.settle(Ok(()));
        }
    }
}
