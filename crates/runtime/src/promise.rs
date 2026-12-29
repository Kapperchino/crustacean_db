use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use futures::FutureExt;

use crate::{
    assertion::asserting,
    eventual::{Eventual, Listen, Settler},
    fault::Fault,
    host::Host,
};

type Outcome<T> = Result<T, Fault>;

pub struct Promise<T>(Settler<T>);

pub struct Promised<T>(Listen<T>);

impl<T> Clone for Promise<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> Clone for Promised<T> {
    fn clone(&self) -> Self {
        Self(self.0.anew())
    }
}

impl<T> Default for Promise<T> {
    fn default() -> Self {
        Self(Settler::default())
    }
}

impl<T> Promise<T> {
    pub fn promised(&self) -> Promised<T> {
        Promised(Listen::to(self.0.eventual()))
    }

    pub fn settle(&self, outcome: Outcome<T>) {
        self.0.settle(outcome);
    }

    pub fn is_settled(&self) -> bool {
        self.0.is_settled()
    }
}

impl<T> Promised<T> {
    pub fn never() -> Self {
        Promise::default().promised()
    }

    pub fn settled(outcome: Outcome<T>) -> Self {
        Self(Listen::to(Eventual::settled(outcome)))
    }
}

impl<T: Clone> Promised<T> {
    pub fn outcome(&self) -> Option<Outcome<T>> {
        self.0.outcome().cloned()
    }
}

impl<T: Clone + 'static> Promised<T> {
    pub fn launch<H: Host>(host: &H, work: impl Future<Output = Outcome<T>> + 'static) -> Self {
        let promise = Promise::default();
        let promised = promise.promised();
        host.spawn(Box::pin(async move {
            let outcome = asserting(work).await;
            promise.settle(outcome);
        }));
        promised
    }
}

impl<T: Clone> Future for Promised<T> {
    type Output = Outcome<T>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.poll_unpin(context)
    }
}
