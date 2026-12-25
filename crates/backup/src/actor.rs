use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::Host,
    promise::{Promise, Promised},
    tasks::TaskId,
};

pub struct Announced<T> {
    pub value: T,
    pub event: Option<Event>,
}

pub struct Actor<T> {
    task: TaskId,
    outcome: Promised<T>,
}

impl<T: Clone + 'static> Actor<T> {
    pub fn launch(work: impl Future<Output = Result<T, Fault>> + 'static) -> Self {
        Self::started(work, |promise, settled| promise.settle(settled))
    }

    pub fn launch_announced(
        host: impl Host,
        work: impl Future<Output = Result<Announced<T>, Fault>> + 'static,
    ) -> Self {
        Self::started(work, move |promise, announced| match announced {
            Err(fault) => promise.settle(Err(fault)),
            Ok(Announced { value, event }) => {
                promise.settle(Ok(value));
                event.into_iter().for_each(|event| host.report(event));
            }
        })
    }

    fn started<R: 'static>(
        work: impl Future<Output = Result<R, Fault>> + 'static,
        conclude: impl FnOnce(Promise<T>, Result<R, Fault>) + 'static,
    ) -> Self {
        let promise = Promise::default();
        let outcome = promise.promised();
        let task = TaskId::spawn(work, |finished| conclude(promise, finished));
        Self { task, outcome }
    }

    pub fn outcome(&self) -> Option<Result<T, Fault>> {
        self.outcome.outcome()
    }

    pub fn promised(&self) -> Promised<T> {
        self.outcome.clone()
    }
}

impl<T: Clone> Future for Actor<T> {
    type Output = Result<T, Fault>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.outcome).poll(context)
    }
}

impl<T> Drop for Actor<T> {
    fn drop(&mut self) {
        self.task.cancel();
    }
}
