use std::{cell::RefCell, collections::BTreeMap, future::Future, rc::Rc};

use crustacean_runtime::{
    fault::Fault,
    promise::{Promise, Promised},
    tasks::TaskId,
};

pub struct Worker(TaskId);

impl Worker {
    pub fn start<T: 'static>(
        work: impl Future<Output = Result<T, Fault>> + 'static,
        conclude: impl FnOnce(Result<T, Fault>) + 'static,
    ) -> Self {
        Self(TaskId::spawn(work, conclude))
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

enum Place {
    Starting,
    Working(#[allow(dead_code)] Worker),
}

#[derive(Default)]
struct Roster {
    started: u64,
    places: BTreeMap<u64, Place>,
}

#[derive(Default)]
struct Ward {
    roster: RefCell<Roster>,
    failure: Promise<()>,
}

impl Ward {
    fn enroll(&self) -> u64 {
        let mut roster = self.roster.borrow_mut();
        roster.started += 1;
        let number = roster.started;
        roster.places.insert(number, Place::Starting);
        number
    }

    fn settle(&self, number: u64, worker: Worker) {
        let mut roster = self.roster.borrow_mut();
        if let Some(place) = roster.places.get_mut(&number) {
            *place = Place::Working(worker);
        }
    }

    fn conclude(&self, number: u64, outcome: Result<(), Fault>) {
        let place = self.roster.borrow_mut().places.remove(&number);
        drop(place);
        match outcome {
            Ok(()) | Err(Fault::CANCELLED) => {}
            Err(fault) => self.failure.settle(Err(fault)),
        }
    }
}

#[derive(Default)]
pub struct Nursery(Rc<Ward>);

impl Nursery {
    pub fn add(&self, work: impl Future<Output = Result<(), Fault>> + 'static) {
        let ward = self.0.clone();
        let number = ward.enroll();
        let worker = Worker::start(work, move |outcome| ward.conclude(number, outcome));
        self.0.settle(number, worker);
    }

    pub fn failure(&self) -> Promised<()> {
        self.0.failure.promised()
    }
}

impl Drop for Nursery {
    fn drop(&mut self) {
        let roster = self.0.roster.take();
        roster.places.into_values().for_each(drop);
    }
}
