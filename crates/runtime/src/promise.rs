use std::{
    cell::RefCell,
    future::Future,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, Waker},
};

use crate::{assertion::asserting, fault::Fault, host::Host, tasks::unless_doomed};

type Outcome<T> = Result<T, Fault>;

enum Slot<T> {
    Waiting(Vec<Waker>),
    Settled(Outcome<T>),
}

pub struct Promise<T>(Rc<RefCell<Slot<T>>>);

pub struct Promised<T>(Rc<RefCell<Slot<T>>>);

impl<T> Clone for Promise<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> Clone for Promised<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> Default for Promise<T> {
    fn default() -> Self {
        Self(Rc::new(RefCell::new(Slot::Waiting(Vec::new()))))
    }
}

impl<T> Promise<T> {
    pub fn promised(&self) -> Promised<T> {
        Promised(self.0.clone())
    }

    pub fn settle(&self, outcome: Outcome<T>) {
        self.waiters(outcome)
            .into_iter()
            .rev()
            .for_each(Waker::wake);
    }

    pub fn is_settled(&self) -> bool {
        matches!(*self.0.borrow(), Slot::Settled(_))
    }

    fn waiters(&self, outcome: Outcome<T>) -> Vec<Waker> {
        let mut slot = self.0.borrow_mut();
        let waiters = match &mut *slot {
            Slot::Waiting(waiters) => Some(std::mem::take(waiters)),
            Slot::Settled(_) => None,
        };
        waiters
            .inspect(|_| *slot = Slot::Settled(outcome))
            .unwrap_or_default()
    }
}

impl<T> Promised<T> {
    pub fn never() -> Self {
        Promise::default().promised()
    }

    pub fn settled(outcome: Outcome<T>) -> Self {
        Self(Rc::new(RefCell::new(Slot::Settled(outcome))))
    }
}

impl<T: Clone> Promised<T> {
    pub fn outcome(&self) -> Option<Outcome<T>> {
        match &*self.0.borrow() {
            Slot::Waiting(_) => None,
            Slot::Settled(outcome) => Some(outcome.clone()),
        }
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

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        unless_doomed(|| match &mut *self.0.borrow_mut() {
            Slot::Settled(outcome) => Poll::Ready(outcome.clone()),
            Slot::Waiting(waiters) => {
                let waker = context.waker();
                waiters.retain(|waiter| !waiter.will_wake(waker));
                waiters.push(waker.clone());
                Poll::Pending
            }
        })
    }
}
