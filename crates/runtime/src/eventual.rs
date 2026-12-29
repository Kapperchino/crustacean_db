use std::{
    any::Any,
    cell::{Cell, OnceCell, RefCell},
    future::{Future, IntoFuture},
    pin::Pin,
    rc::{Rc, Weak},
    task::{Context, Poll, Waker},
};

use futures::FutureExt;

use crate::{
    alternatives::Alternatives,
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

    fn wakes(&self, waker: &Waker) -> bool {
        match self {
            Self::Task(known) => known.will_wake(waker),
            Self::Tally(_) => false,
        }
    }
}

struct Listening {
    ticket: u64,
    listener: Listener,
}

struct Tally {
    needed: Cell<usize>,
    pending: Cell<usize>,
    total: Weak<Handle<()>>,
}

impl Tally {
    fn count(&self, fault: Option<Fault>) {
        self.pending.set(self.pending.get() - 1);
        let succeeded = usize::from(fault.is_none());
        self.needed.set(self.needed.get().saturating_sub(succeeded));
        let outcome = match (fault, self.needed.get()) {
            (Some(fault), _) => Some(Err(fault)),
            (None, 0) => Some(Ok(())),
            (None, _) => None,
        };
        let total = self.release_when_done();
        total
            .zip(outcome)
            .into_iter()
            .for_each(|(total, outcome)| total.settle(outcome));
    }

    fn release_when_done(&self) -> Option<Rc<Shared<()>>> {
        let total = self.total.upgrade()?;
        if self.pending.get() == 0 {
            drop(total.source.take());
        }
        Some(total.shared.clone())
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
}

impl<T> Default for Shared<T> {
    fn default() -> Self {
        Self {
            outcome: OnceCell::new(),
            listeners: RefCell::default(),
            tickets: Cell::default(),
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

    fn renew(&self, ticket: u64, waker: &Waker) {
        let mut listeners = self.listeners.borrow_mut();
        let outdated = listeners
            .binary_search_by_key(&ticket, |listening| listening.ticket)
            .ok()
            .map(|place| &mut listeners[place].listener)
            .filter(|listener| !listener.wakes(waker))
            .map(|listener| std::mem::replace(listener, Listener::Task(waker.clone())));
        drop(listeners);
        drop(outdated);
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

struct Handle<T> {
    shared: Rc<Shared<T>>,
    source: RefCell<Source>,
}

impl<T> Handle<T> {
    fn over(shared: Rc<Shared<T>>) -> Rc<Self> {
        Rc::new(Self {
            shared,
            source: RefCell::default(),
        })
    }
}

struct Registration<T> {
    handle: Rc<Handle<T>>,
    ticket: u64,
}

impl<T> Drop for Registration<T> {
    fn drop(&mut self) {
        self.handle.shared.forget(self.ticket);
    }
}

pub struct Settler<T>(Rc<Shared<T>>);

pub struct Eventual<T>(Rc<Handle<T>>);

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
        Eventual(Handle::over(self.0.clone()))
    }

    pub fn settle(&self, outcome: Outcome<T>) {
        self.0.settle(outcome);
    }

    pub fn is_settled(&self) -> bool {
        self.0.outcome.get().is_some()
    }

    pub fn is_awaited(&self) -> bool {
        Rc::strong_count(&self.0) > 1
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
        self.outcome().is_some()
    }

    pub fn outcome(&self) -> Option<&Outcome<T>> {
        self.0.shared.outcome.get()
    }

    pub fn cancel(&self) {
        let shared = self.0.shared.clone();
        if shared.outcome.get().is_none()
            && let Halt::Performed = self.0.source.take().halt()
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
        let handle = Handle::over(Rc::default());
        let task = Self::spawn(&handle.shared, work, report);
        handle.source.replace(Source::Labour(Labour(task)));
        Self(handle)
    }

    pub fn launch_regardless(work: impl Future<Output = Outcome<T>> + 'static) -> Self {
        let handle = Handle::over(Rc::default());
        Self::spawn(&handle.shared, work, |_| {});
        Self(handle)
    }

    pub fn all(parts: Vec<Self>) -> Eventual<()> {
        let needed = parts.len();
        Self::quorum(parts, needed)
    }

    pub fn quorum(parts: Vec<Self>, needed: usize) -> Eventual<()> {
        let total = Handle::over(Rc::default());
        if needed == 0 {
            total.shared.settle(Ok(()));
        }
        let tally = Rc::new(Tally {
            needed: Cell::new(needed),
            pending: Cell::new(parts.len()),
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
                tally.count(self.0.shared.fault());
                None
            }
            false => Some(Registration {
                ticket: self.0.shared.listen(Listener::Tally(tally.clone())),
                handle: self.0,
            }),
        }
    }
}

impl<T: Clone + 'static> Eventual<T> {
    pub fn concluded(&self) -> Eventual<()> {
        let awaited = self.clone();
        Eventual::launch(async move { awaited.await.map_or(Ok(()), |_| Ok(())) })
    }
}

impl Eventual<()> {
    pub fn or(self, other: Self) -> Self {
        match (self.outcome(), other.is_settled()) {
            (Some(Ok(())), true) => other,
            (Some(_), _) => self,
            (None, _) => {
                let [earlier, later] = [self, other].map(|side| side.into_future().boxed_local());
                Self::launch(Alternatives::of(earlier, later))
            }
        }
    }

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

impl<T> Listen<T> {
    pub fn to(eventual: Eventual<T>) -> Self {
        Self {
            eventual,
            registration: None,
        }
    }

    pub fn anew(&self) -> Self {
        Self::to(self.eventual.clone())
    }

    pub fn outcome(&self) -> Option<&Outcome<T>> {
        self.eventual.outcome()
    }
}

impl<T: Clone> IntoFuture for Eventual<T> {
    type Output = Outcome<T>;
    type IntoFuture = Listen<T>;

    fn into_future(self) -> Listen<T> {
        Listen::to(self)
    }
}

impl<T: Clone> Future for Listen<T> {
    type Output = Outcome<T>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Outcome<T>> {
        let outcome = self.eventual.outcome().cloned();
        match (outcome, &self.registration) {
            (Some(outcome), _) => unless_doomed(|| Poll::Ready(outcome)),
            (None, Some(registration)) => {
                registration
                    .handle
                    .shared
                    .renew(registration.ticket, context.waker());
                Poll::Pending
            }
            (None, None) => {
                let handle = self.eventual.0.clone();
                let ticket = handle
                    .shared
                    .listen(Listener::Task(context.waker().clone()));
                self.registration = Some(Registration { handle, ticket });
                Poll::Pending
            }
        }
    }
}
