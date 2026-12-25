use std::cell::Cell;

use crustacean_runtime::{promise::Promised, trigger::Watched};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Load {
    #[default]
    Light,
    Heavy,
}

pub struct Backlog {
    bytes: Cell<i64>,
    limit: i64,
    load: Watched<Load>,
}

impl Backlog {
    pub fn new(limit: i64) -> Self {
        Self {
            bytes: Cell::new(0),
            limit,
            load: Watched::default(),
        }
    }

    pub fn grow(&self, bytes: i64) {
        self.bytes.set(self.bytes.get() + bytes);
        if self.bytes.get() > self.limit {
            self.load.set(Load::Heavy);
        }
    }

    pub fn clear(&self) {
        self.bytes.set(0);
        self.load.set(Load::Light);
    }

    pub fn load(&self) -> Load {
        self.load.get()
    }

    pub fn next_change(&self) -> Promised<()> {
        self.load.next_change()
    }
}
