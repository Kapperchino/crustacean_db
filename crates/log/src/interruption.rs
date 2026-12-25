use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use crustacean_runtime::promise::{Promise, Promised};

#[derive(Default)]
struct Pending {
    next: u64,
    promises: BTreeMap<u64, Promise<()>>,
}

#[derive(Default)]
pub struct Interruptions(RefCell<Pending>);

impl Interruptions {
    pub fn enter(self: &Rc<Self>) -> Interruption {
        let promise = Promise::default();
        let promised = promise.promised();
        let mut pending = self.0.borrow_mut();
        let ticket = pending.next;
        pending.next += 1;
        pending.promises.insert(ticket, promise);
        Interruption {
            ticket,
            promised,
            source: self.clone(),
        }
    }

    pub fn interrupt(&self) {
        let interrupted = std::mem::take(&mut self.0.borrow_mut().promises);
        interrupted
            .into_values()
            .rev()
            .for_each(|promise| promise.settle(Ok(())));
    }

    pub fn waiting(&self) -> usize {
        self.0.borrow().promises.len()
    }
}

pub struct Interruption {
    ticket: u64,
    pub promised: Promised<()>,
    source: Rc<Interruptions>,
}

impl Drop for Interruption {
    fn drop(&mut self) {
        self.source.0.borrow_mut().promises.remove(&self.ticket);
    }
}
