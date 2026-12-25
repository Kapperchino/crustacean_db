use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use crustacean_runtime::{
    fault::Fault,
    promise::{Promise, Promised},
    tasks::TaskId,
};

pub struct Child<T> {
    task: TaskId,
    outcome: Promised<T>,
}

impl<T: 'static> Child<T> {
    pub fn spawn(work: impl Future<Output = Result<T, Fault>> + 'static) -> Self {
        let promise = Promise::default();
        let outcome = promise.promised();
        let task = TaskId::spawn(work, move |finished| promise.settle(finished));
        Self { task, outcome }
    }
}

impl<T: Clone> Future for Child<T> {
    type Output = Result<T, Fault>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.outcome).poll(context)
    }
}

impl<T> Drop for Child<T> {
    fn drop(&mut self) {
        self.task.cancel();
    }
}
