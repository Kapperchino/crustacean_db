use std::future::Future;

use crustacean_runtime::{
    fault::Fault,
    promise::{Promise, Promised},
    tasks::TaskId,
};

type Outcome<T> = Result<T, Fault>;

struct Ending<T>(Promise<T>);

impl<T> Drop for Ending<T> {
    fn drop(&mut self) {
        self.0.settle(Err(Fault::CANCELLED));
    }
}

pub struct Actor<T> {
    task: TaskId,
    promised: Promised<T>,
}

impl<T: Clone + 'static> Actor<T> {
    pub fn start(work: impl Future<Output = Outcome<T>> + 'static) -> Self {
        Self::start_reported(work, |_| {})
    }

    pub fn start_reported(
        work: impl Future<Output = Outcome<T>> + 'static,
        report: impl FnOnce(&Outcome<T>) + 'static,
    ) -> Self {
        let ending = Ending(Promise::default());
        let promised = ending.0.promised();
        let conclude = move |outcome: Outcome<T>| {
            report(&outcome);
            ending.0.settle(outcome);
        };
        let task = TaskId::spawn(work, conclude);
        Self { task, promised }
    }

    pub fn promised(&self) -> Promised<T> {
        self.promised.clone()
    }

    pub fn outcome(&self) -> Option<Outcome<T>> {
        self.promised.outcome()
    }
}

impl<T> Actor<T> {
    pub fn cancel(&self) {
        self.task.cancel();
    }
}

impl<T> Drop for Actor<T> {
    fn drop(&mut self) {
        self.cancel();
    }
}
