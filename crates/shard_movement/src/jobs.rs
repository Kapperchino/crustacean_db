use std::{cell::RefCell, collections::BTreeMap, future::Future, rc::Rc};

use crustacean_runtime::{
    assertion::asserting,
    fault::Fault,
    promise::{Promise, Promised},
    tasks::TaskId,
};

struct Work<T> {
    task: TaskId,
    outcome: Promised<T>,
}

impl<T> Drop for Work<T> {
    fn drop(&mut self) {
        self.task.cancel();
    }
}

pub struct Job<T = ()>(Rc<Work<T>>);

impl<T> Clone for Job<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T: Clone + 'static> Job<T> {
    pub fn start(work: impl Future<Output = Result<T, Fault>> + 'static) -> Self {
        let promise = Promise::default();
        let outcome = promise.promised();
        let task = TaskId::spawn(work, move |outcome| promise.settle(outcome));
        Self(Rc::new(Work { task, outcome }))
    }

    pub fn outcome(&self) -> Promised<T> {
        self.0.outcome.clone()
    }

    pub fn is_running(&self) -> bool {
        self.0.outcome.outcome().is_none()
    }
}

#[derive(Default)]
struct Roster {
    started: u64,
    running: BTreeMap<u64, Job>,
}

#[derive(Clone, Default)]
pub struct Crew(Rc<RefCell<Roster>>);

impl Crew {
    pub fn start(&self, work: impl Future<Output = Result<(), Fault>> + 'static) {
        let number = {
            let mut roster = self.0.borrow_mut();
            roster.started += 1;
            roster.started
        };
        let roster = Rc::downgrade(&self.0);
        let job = Job::start(async move {
            let outcome = asserting(work).await;
            let finished = roster
                .upgrade()
                .and_then(|roster| roster.borrow_mut().running.remove(&number));
            drop(finished);
            outcome
        });
        if job.is_running() {
            self.0.borrow_mut().running.insert(number, job);
        }
    }

    pub fn dismiss(&self) {
        let running = std::mem::take(&mut self.0.borrow_mut().running);
        drop(running);
    }
}

#[derive(Default)]
pub struct Shifts(Vec<Job>);

impl Shifts {
    pub fn iter(&self) -> impl Iterator<Item = &Job> {
        self.0.iter()
    }

    pub fn add(&mut self, job: Job) {
        self.0.push(job);
    }
}

impl Drop for Shifts {
    fn drop(&mut self) {
        self.0.drain(..).rev().for_each(drop);
    }
}
