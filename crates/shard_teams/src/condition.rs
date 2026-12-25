use std::cell::Cell;

use crate::roster::{Configuration, Standing};

#[derive(Debug)]
pub struct Condition {
    standing: Cell<Standing>,
    configuration: Cell<Configuration>,
    priority: Cell<i32>,
}

impl Condition {
    pub fn healthy(priority: i32) -> Self {
        Self {
            standing: Cell::new(Standing::Healthy),
            configuration: Cell::new(Configuration::Right),
            priority: Cell::new(priority),
        }
    }

    pub fn standing(&self) -> Standing {
        self.standing.get()
    }

    pub fn assess(&self, standing: Standing) {
        self.standing.set(standing);
    }

    pub fn configuration(&self) -> Configuration {
        self.configuration.get()
    }

    pub fn configure(&self, configuration: Configuration) {
        self.configuration.set(configuration);
    }

    pub fn priority(&self) -> i32 {
        self.priority.get()
    }

    pub fn prioritize(&self, priority: i32) {
        self.priority.set(priority);
    }
}
