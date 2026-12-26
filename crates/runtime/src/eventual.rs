use std::{
    any::Any,
    cell::{Cell, OnceCell, RefCell},
    future::{Future, IntoFuture},
    pin::Pin,
    rc::{Rc, Weak},
    task::{Context, Poll, Waker},
};

use crate::{
    fault::Fault,
    tasks::{TaskId, unless_doomed},
};

type Outcome<T> = Result<T, Fault>;

enum Listener {
    Task(Waker),
    Tally(Rc<Tally>),
}

impl Listener {
    fn hear(self, fault: Option<Fault>) {
        match self {
            Self::Task(waker) => waker.wake(),
            Self::Tally(tally) => tally.count(fault),
        }
    }
}

struct Listening {
    ticket: u64,
    listener: Listener,
}

struct Tally {
    remaining: Cell<usize>,
    total: Weak<Shared<()>>,
}

impl Tally {
    fn count(&self, fault: Option<Fault>) {
        self.remaining.set(self.remaining.get() - 1);
        let total = self.total.upgrade();
        match (fault, total, self.remaining.get()) {
            (Some(fault), Some(total), _) => total.settle(Err(fault)),
            (None, Some(total), 0) => {
                drop(total.source.take());
                total.settle(Ok(()));
            }
            (_, None, _) | (None, Some(_), _) => {}
        }
    }
}

struct Labour(TaskId);

impl Drop for Labour {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

#[derive(Default)]
enum Source {
    #[default]
    Settler,
    Labour(Labour),
    Parts(Box<dyn Any>),
}

enum Halt {
    Impossible,
    Performed,
}

impl Source {
    fn halt(self) -> Halt {
        match self {
            Self::Settler => Halt::Impossible,
            Self::Labour(labour) => {
                drop(labour);
                Halt::Performed
            }
            Self::Parts(parts) => {
                drop(parts);
                Halt::Performed
            }
        }
    }
}

struct Shared<T> {
    outcome: OnceCell<Outcome<T>>,
    listeners: RefCell<Vec<Listening>>,
    tickets: Cell<u64>,
    source: RefCell<Source>,
}

impl<T> Default for Shared<T> {
    fn default() -> Self {
        Self {
            outcome: OnceCell::new(),
            listeners: RefCell::default(),
            tickets: Cell::default(),
            source: RefCell::default(),
        }
    }
}

impl<T> Shared<T> {
    fn settle(&self, outcome: Outcome<T>) {
        if self.outcome.set(outcome).is_ok() {
            while let Some(listener) = self.latest_listener() {
                listener.hear(self.fault());
            }
        }
    }

    fn fault(&self) -> Option<Fault> {
        self.outcome
            .get()
            .and_then(|outcome| outcome.as_ref().err().copied())
    }

    fn latest_listener(&self) -> Option<Listener> {
        let latest = self.listeners.borrow_mut().pop();
        latest.map(|listening| listening.listener)
    }

    fn listen(&self, listener: Listener) -> u64 {
        let ticket = self.tickets.get();
        self.tickets.set(ticket + 1);
        self.listeners
            .borrow_mut()
            .push(Listening { ticket, listener });
        ticket
    }

    fn forget(&self, ticket: u64) {
        let forgotten = {
            let mut listeners = self.listeners.borrow_mut();
            listeners
                .binary_search_by_key(&ticket, |listening| listening.ticket)
                .ok()
                .map(|place| listeners.remove(place))
        };
        drop(forgotten);
    }
}

struct Registration<T> {
    shared: Rc<Shared<T>>,
    ticket: u64,
}

impl<T> Drop for Registration<T> {
    fn drop(&mut self) {
        self.shared.forget(self.ticket);
    }
}

pub struct Settler<T>(Rc<Shared<T>>);

pub struct Eventual<T>(Rc<Shared<T>>);

pub struct Listen<T> {
    eventual: Eventual<T>,
    registration: Option<Registration<T>>,
}

impl<T> Clone for Settler<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> Clone for Eventual<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> Default for Settler<T> {
    fn default() -> Self {
        Self(Rc::default())
    }
}

impl<T> Settler<T> {
    pub fn eventual(&self) -> Eventual<T> {
        Eventual(self.0.clone())
    }

    pub fn settle(&self, outcome: Outcome<T>) {
        self.0.settle(outcome);
    }

    pub fn is_settled(&self) -> bool {
        self.0.outcome.get().is_some()
    }
}

impl<T> Eventual<T> {
    pub fn settled(outcome: Outcome<T>) -> Self {
        let settler = Settler::default();
        settler.settle(outcome);
        settler.eventual()
    }

    pub fn ready(value: T) -> Self {
        Self::settled(Ok(value))
    }

    pub fn is_settled(&self) -> bool {
        self.0.outcome.get().is_some()
    }

    pub fn outcome(&self) -> Option<&Outcome<T>> {
        self.0.outcome.get()
    }

    pub fn cancel(&self) {
        let shared = self.0.clone();
        if shared.outcome.get().is_none()
            && let Halt::Performed = shared.source.take().halt()
        {
            shared.settle(Err(Fault::CANCELLED));
        }
    }
}

impl<T: 'static> Eventual<T> {
    pub fn launch(work: impl Future<Output = Outcome<T>> + 'static) -> Self {
        Self::launch_reported(work, |_| {})
    }

    pub fn launch_reported(
        work: impl Future<Output = Outcome<T>> + 'static,
        report: impl FnOnce(&Outcome<T>) + 'static,
    ) -> Self {
        let shared = Rc::new(Shared::default());
        let task = Self::spawn(&shared, work, report);
        shared.source.replace(Source::Labour(Labour(task)));
        Self(shared)
    }

    pub fn launch_regardless(work: impl Future<Output = Outcome<T>> + 'static) -> Self {
        let shared = Rc::new(Shared::default());
        Self::spawn(&shared, work, |_| {});
        Self(shared)
    }

    pub fn all(parts: Vec<Self>) -> Eventual<()> {
        let total = Rc::new(Shared::default());
        if parts.is_empty() {
            total.settle(Ok(()));
        }
        let tally = Rc::new(Tally {
            remaining: Cell::new(parts.len()),
            total: Rc::downgrade(&total),
        });
        let registrations: Vec<Registration<T>> = parts
            .into_iter()
            .filter_map(|part| part.report_to(&tally))
            .collect();
        total.source.replace(Source::Parts(Box::new(registrations)));
        Eventual(total)
    }

    fn spawn(
        shared: &Rc<Shared<T>>,
        work: impl Future<Output = Outcome<T>> + 'static,
        report: impl FnOnce(&Outcome<T>) + 'static,
    ) -> TaskId {
        let landing = Rc::downgrade(shared);
        let conclude = move |outcome: Outcome<T>| {
            report(&outcome);
            if let Some(shared) = landing.upgrade() {
                shared.settle(outcome);
            }
        };
        TaskId::spawn(work, conclude)
    }

    fn report_to(self, tally: &Rc<Tally>) -> Option<Registration<T>> {
        match self.is_settled() {
            true => {
                tally.count(self.0.fault());
                None
            }
            false => Some(Registration {
                ticket: self.0.listen(Listener::Tally(tally.clone())),
                shared: self.0,
            }),
        }
    }
}

impl Eventual<()> {
    pub fn and(self, other: Self) -> Self {
        match (self.outcome(), other.outcome()) {
            (Some(Err(fault)), _) => Self::settled(Err(*fault)),
            (Some(Ok(())), _) => other,
            (None, Some(Err(fault))) => Self::settled(Err(*fault)),
            (None, Some(Ok(()))) => self,
            (None, None) => Self::all(vec![self, other]),
        }
    }
}

impl<T: Clone> IntoFuture for Eventual<T> {
    type Output = Outcome<T>;
    type IntoFuture = Listen<T>;

    fn into_future(self) -> Listen<T> {
        Listen {
            eventual: self,
            registration: None,
        }
    }
}

impl<T: Clone> Future for Listen<T> {
    type Output = Outcome<T>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Outcome<T>> {
        let outcome = self.eventual.outcome().cloned();
        match (outcome, &self.registration) {
            (Some(outcome), _) => unless_doomed(|| Poll::Ready(outcome)),
            (None, Some(_)) => Poll::Pending,
            (None, None) => {
                let shared = self.eventual.0.clone();
                let ticket = shared.listen(Listener::Task(context.waker().clone()));
                self.registration = Some(Registration { shared, ticket });
                Poll::Pending
            }
        }
    }
}
