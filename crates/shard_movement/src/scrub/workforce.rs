use std::{
    cell::RefCell,
    collections::BTreeMap,
    future::Future,
    rc::{Rc, Weak},
};

use crustacean_runtime::{
    assertion::asserting,
    fault::Fault,
    promise::{Promise, Promised},
};

use crate::jobs::Job;

#[derive(Default)]
struct Muster {
    started: u64,
    working: BTreeMap<u64, Option<Job>>,
    finished: Promise<()>,
}

impl Muster {
    fn enlist(&mut self) -> u64 {
        self.started += 1;
        self.working.insert(self.started, None);
        self.started
    }
}

#[derive(Default)]
pub struct Workforce(Rc<RefCell<Muster>>);

fn conclude(muster: &Weak<RefCell<Muster>>, number: u64, outcome: Result<(), Fault>) {
    muster
        .upgrade()
        .into_iter()
        .for_each(|muster| settle(&muster, number, outcome));
}

fn settle(muster: &RefCell<Muster>, number: u64, outcome: Result<(), Fault>) {
    let (leaving, finished) = {
        let mut muster = muster.borrow_mut();
        let own = muster.working.remove(&number);
        let leaving: Vec<Option<Job>> = match outcome {
            Ok(()) => own.into_iter().collect(),
            Err(_) => {
                let others = std::mem::take(&mut muster.working);
                own.into_iter().chain(others.into_values()).collect()
            }
        };
        let finished = muster.working.is_empty().then(|| muster.finished.clone());
        (leaving, finished)
    };
    drop(leaving);
    finished
        .into_iter()
        .for_each(|finished| finished.settle(outcome));
}

impl Workforce {
    pub fn add(&self, work: impl Future<Output = Result<(), Fault>> + 'static) {
        let number = self.0.borrow_mut().enlist();
        let muster = Rc::downgrade(&self.0);
        let job = Job::start(async move {
            let outcome = asserting(work).await;
            conclude(&muster, number, outcome);
            Ok(())
        });
        if let Some(place) = self.0.borrow_mut().working.get_mut(&number) {
            *place = Some(job);
        }
    }

    pub fn finished(&self) -> Promised<()> {
        self.0.borrow().finished.promised()
    }

    pub fn dismiss(&self) {
        let working = {
            let mut muster = self.0.borrow_mut();
            muster.finished = Promise::default();
            std::mem::take(&mut muster.working)
        };
        drop(working);
    }
}
