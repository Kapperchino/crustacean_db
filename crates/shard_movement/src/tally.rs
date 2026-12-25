use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
};

use crustacean_runtime::trigger::Watched;

use crate::{
    relocation::Relocation,
    tuning::Switch,
    urgency::{Condition, Motive, Priorities, Urgency},
};

pub struct Tally {
    priorities: Priorities,
    counts: RefCell<BTreeMap<Urgency, i64>>,
    unhealthy: Cell<i64>,
    pub healing: Watched<Switch>,
    pub wiggling: Watched<Switch>,
}

impl Tally {
    pub fn new(priorities: Priorities) -> Self {
        Self {
            priorities,
            counts: RefCell::default(),
            unhealthy: Cell::new(0),
            healing: Watched::new(Switch::Off),
            wiggling: Watched::new(Switch::Off),
        }
    }

    pub fn begin(&self, relocation: &Relocation) {
        match self.priorities.condition(relocation.claims.health) {
            Condition::Unhealthy => {
                self.unhealthy.set(self.unhealthy.get() + 1);
                self.healing.set(Switch::On);
            }
            Condition::Wiggling => self.wiggling.set(Switch::On),
            Condition::Steady => {}
        }
        self.count(relocation.urgency, 1);
    }

    pub fn finish(&self, relocation: &Relocation) {
        let condition = self.priorities.condition(relocation.claims.health);
        let healed = condition == Condition::Unhealthy;
        let unhealthy = self.unhealthy.get() - i64::from(healed);
        assert!(unhealthy >= 0, "every finished relocation was begun");
        self.unhealthy.set(unhealthy);
        if healed && unhealthy == 0 {
            self.healing.set(Switch::Off);
        }
        self.count(relocation.urgency, -1);
        if self.with_motive(Motive::PerpetualWiggle) == 0 {
            self.wiggling.set(Switch::Off);
        }
    }

    pub fn unhealthy(&self) -> i64 {
        self.unhealthy.get()
    }

    pub fn with_motive(&self, motive: Motive) -> i64 {
        self.counts
            .borrow()
            .get(&self.priorities.urgency(motive))
            .copied()
            .unwrap_or_default()
    }

    pub fn total(&self) -> i64 {
        self.counts.borrow().values().sum()
    }

    pub fn highest(&self) -> i32 {
        self.counts
            .borrow()
            .iter()
            .rev()
            .find(|(_, count)| **count > 0)
            .map_or(0, |(Urgency(urgency), _)| (*urgency).max(0))
    }

    fn count(&self, urgency: Urgency, change: i64) {
        *self.counts.borrow_mut().entry(urgency).or_default() += change;
    }
}
