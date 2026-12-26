use std::{
    cell::RefCell,
    future::Future,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
};

use crustacean_runtime::{
    fault::Fault,
    host::Operation,
    promise::{Promise, Promised},
    tasks::TaskId,
};
use futures::{future::select_all, poll};

struct Running(TaskId);

impl Drop for Running {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

pub struct Launched<T> {
    task: Option<Rc<Running>>,
    outcome: Promised<T>,
}

impl<T> Clone for Launched<T> {
    fn clone(&self) -> Self {
        Self {
            task: self.task.clone(),
            outcome: self.outcome.clone(),
        }
    }
}

impl<T: Clone + 'static> Launched<T> {
    pub fn start(work: impl Future<Output = Result<T, Fault>> + 'static) -> Self {
        let promise = Promise::default();
        let outcome = promise.promised();
        let task = TaskId::spawn(work, move |finished| promise.settle(finished));
        Self {
            task: Some(Rc::new(Running(task))),
            outcome,
        }
    }

    pub fn holding<H: 'static>(
        work: impl Future<Output = Result<(T, H), Fault>> + 'static,
    ) -> Self {
        let promise = Promise::default();
        let outcome = promise.promised();
        let task = TaskId::spawn(work, move |finished| {
            let (outcome, held) = match finished {
                Ok((outcome, held)) => (Ok(outcome), Some(held)),
                Err(fault) => (Err(fault), None),
            };
            promise.settle(outcome);
            drop(held);
        });
        Self {
            task: Some(Rc::new(Running(task))),
            outcome,
        }
    }

    pub fn settled(outcome: Result<T, Fault>) -> Self {
        Self {
            task: None,
            outcome: Promised::settled(outcome),
        }
    }

    pub fn never() -> Self {
        Self {
            task: None,
            outcome: Promised::never(),
        }
    }

    pub fn promised(&self) -> Promised<T> {
        self.outcome.clone()
    }

    pub fn is_ready(&self) -> bool {
        self.outcome.outcome().is_some()
    }
}

impl<T: Clone> Future for Launched<T> {
    type Output = Result<T, Fault>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.outcome).poll(context)
    }
}

#[derive(Default)]
pub struct Underway(RefCell<Option<Launched<()>>>);

impl Underway {
    pub fn pending(&self) -> Option<Launched<()>> {
        self.0
            .borrow()
            .as_ref()
            .filter(|launched| !launched.is_ready())
            .cloned()
    }

    pub fn replace(&self, launched: Launched<()>) -> Launched<()> {
        let _finished = self.0.replace(Some(launched.clone()));
        launched
    }

    pub fn give_up(&self) {
        let _unfinished = self.0.take();
    }
}

pub async fn either<T>(
    mut preferred: Operation<T>,
    otherwise: impl FnOnce() -> Operation<T>,
) -> Result<T, Fault> {
    match poll!(preferred.as_mut()) {
        Poll::Ready(outcome) => outcome,
        Poll::Pending => first(vec![preferred, otherwise()]).await,
    }
}

pub struct First<T> {
    pub outcome: T,
    pub unfinished: Vec<Operation<T>>,
}

pub async fn first_of<T>(candidates: Vec<Operation<T>>) -> Result<First<T>, Fault> {
    let mut race = select_all(candidates);
    let (outcome, unfinished) = match poll!(&mut race) {
        Poll::Ready((outcome, _, unfinished)) => (outcome, unfinished),
        Poll::Pending => (race.await.0, Vec::new()),
    };
    outcome.map(|outcome| First {
        outcome,
        unfinished,
    })
}

pub async fn first<T>(candidates: Vec<Operation<T>>) -> Result<T, Fault> {
    let (outcome, _, _) = select_all(candidates).await;
    outcome
}
