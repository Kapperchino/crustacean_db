use std::{cell::Cell, rc::Rc};

use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, future::ready};

#[derive(Clone, Default)]
pub struct Deferral(Rc<Cell<Option<Fault>>>);

impl From<Option<Fault>> for Deferral {
    fn from(fault: Option<Fault>) -> Self {
        Self(Rc::new(Cell::new(fault)))
    }
}

impl Deferral {
    pub fn fault(&self) -> Option<Fault> {
        self.0.get()
    }

    pub fn renew(&self, fault: Option<Fault>) {
        self.0.set(fault);
    }

    pub fn note(&self, change: impl FnOnce() -> Result<(), Fault>) {
        if self.fault().is_none() {
            self.renew(change().err());
        }
    }

    pub fn ask<T: 'static>(&self, question: impl FnOnce() -> Operation<T>) -> Operation<T> {
        self.fault()
            .map_or_else(question, |fault| ready(Err(fault)).boxed_local())
    }
}
