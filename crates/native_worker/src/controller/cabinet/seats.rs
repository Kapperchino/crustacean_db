use std::cell::{Cell, RefCell};

use crustacean_cluster_controller::{office::Mandate, singletons::Office};
use crustacean_runtime::{eventual::Eventual, host::Operation, trigger::Watched};
use crustacean_wire::{interface::common::Void, uid::Uid};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Switch {
    Off,
    On,
}

pub struct Seat {
    pub mandate: Watched<Mandate>,
    pub recruit: Cell<Option<Uid>>,
    halting: RefCell<Option<Eventual<()>>>,
}

pub struct Seats([Seat; 6]);

impl Default for Seat {
    fn default() -> Self {
        Self {
            mandate: Watched::new(Mandate::Keep),
            recruit: Cell::default(),
            halting: RefCell::default(),
        }
    }
}

impl Seat {
    pub fn halt(&self, halting: Operation<Void>) {
        let halting = Eventual::launch(async move { halting.await.map(drop) });
        let former = self.halting.replace(Some(halting));
        drop(former);
    }

    pub fn adjourn(&self) {
        drop(self.halting.take());
    }
}

impl Default for Seats {
    fn default() -> Self {
        Self(std::array::from_fn(|_| Seat::default()))
    }
}

impl Seats {
    pub fn at(&self, office: Office) -> &Seat {
        &self.0[office as usize]
    }

    pub fn adjourn(&self) {
        self.0.iter().for_each(Seat::adjourn);
    }
}
