#![allow(dead_code)]

use std::{
    cell::{Cell, RefCell},
    future::poll_fn,
    ops::Range,
    rc::Rc,
};

use crustacean_encryption::{
    fault::KEY_NOT_FOUND,
    inquiry::{Inquiry, ProxyRequest, Reply, UniqueId},
    key::{CheckValue, CipherKey, DomainId, Grant, KeyAddress, KeyId},
    metadata::Metadata,
    proxy::{Duty, KeyProxy, Lookup, Port, Settings, Tally},
};
use crustacean_runtime::{
    event::{Event, Length},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    promise::{Promise, Promised},
    tasks::TaskId,
};
use futures::{
    FutureExt, StreamExt,
    channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded},
    future::LocalBoxFuture,
};

pub const LONGEST_EVENT: i32 = 100_000;

struct Timer {
    at: f64,
    promise: Promise<()>,
}

#[derive(Default)]
struct Moment {
    now: Cell<f64>,
    timers: RefCell<Vec<Timer>>,
    events: RefCell<Vec<Event>>,
}

#[derive(Clone, Default)]
pub struct Clock(Rc<Moment>);

impl Clock {
    pub fn advance(&self, seconds: f64) {
        let end = self.0.now.get() + seconds;
        while let Some(timer) = self.due(end) {
            self.0.now.set(timer.at);
            timer.promise.settle(Ok(()));
        }
        self.0.now.set(end);
    }

    pub fn kinds(&self) -> Vec<String> {
        self.0
            .events
            .borrow()
            .iter()
            .map(|event| event.kind.to_string_lossy().into_owned())
            .collect()
    }

    pub fn told(&self) -> String {
        format!("{:?}", self.0.events.borrow())
    }

    pub fn length_of(&self, kind: &str) -> Option<Length> {
        let events = self.0.events.borrow();
        let event = events
            .iter()
            .find(|event| event.kind.to_bytes() == kind.as_bytes());
        event.map(|event| event.length)
    }

    fn due(&self, end: f64) -> Option<Timer> {
        let mut timers = self.0.timers.borrow_mut();
        let first = timers
            .iter()
            .enumerate()
            .filter(|(_, timer)| timer.at <= end)
            .min_by(|(_, one), (_, other)| one.at.total_cmp(&other.at))
            .map(|(index, _)| index);
        first.map(|index| timers.remove(index))
    }
}

impl Host for Clock {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }

    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        TaskId::detach(task);
    }

    fn now(&self) -> f64 {
        self.0.now.get()
    }

    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }

    fn set_priority(&self, _priority: Priority) {}

    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        let promise = Promise::default();
        let promised = promise.promised();
        let at = self.now() + seconds;
        self.0.timers.borrow_mut().push(Timer { at, promise });
        promised.boxed_local()
    }

    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }

    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.pause(0.0, priority)
    }

    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        None
    }

    fn breathe(&self) -> Option<Operation<()>> {
        None
    }

    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        false
    }

    fn uniform(&self) -> f64 {
        0.5
    }

    fn between(&self, range: Range<i64>) -> i64 {
        range.start
    }

    fn skewed(&self, range: Range<i64>) -> i64 {
        range.start
    }

    fn report(&self, event: Event) {
        self.0.events.borrow_mut().push(event);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Behaviour {
    Serving,
    Failing(Fault),
    Corrupting,
    Uncheckable(Fault),
    Broken,
    Silent,
    Owing,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Call {
    Known(Vec<KeyAddress>),
    Latest(Vec<DomainId>),
    Metadata(Vec<DomainId>),
}

#[derive(Default)]
struct Debts(RefCell<Vec<Promise<()>>>);

struct Creditor(Rc<Debts>);

impl Drop for Creditor {
    fn drop(&mut self) {
        self.0
            .0
            .take()
            .into_iter()
            .for_each(|debt| debt.settle(Err(Fault::ABANDONED)));
    }
}

struct Desk {
    behaviour: Cell<Behaviour>,
    generation: Cell<u64>,
    refresh_after: Cell<Option<i64>>,
    expire_after: Cell<Option<i64>>,
    calls: RefCell<Vec<Call>>,
    owed: Rc<Debts>,
    tallies: RefCell<Vec<(Tally, usize)>>,
    inbox: RefCell<UnboundedReceiver<ProxyRequest>>,
}

#[derive(Clone)]
pub struct Kms(Rc<Desk>);

pub fn secret(address: KeyAddress) -> Vec<u8> {
    format!("secret {} {}", address.domain.0, address.key.0).into_bytes()
}

fn digest(secret: &[u8]) -> CheckValue {
    CheckValue(secret.iter().map(|byte| u32::from(*byte)).sum())
}

impl Kms {
    pub fn behave(&self, behaviour: Behaviour) {
        self.0.behaviour.set(behaviour);
    }

    pub fn rotate(&self) {
        self.0.generation.set(self.0.generation.get() + 1);
    }

    pub fn grant_for(&self, refresh_after: Option<i64>, expire_after: Option<i64>) {
        self.0.refresh_after.set(refresh_after);
        self.0.expire_after.set(expire_after);
    }

    pub fn take_calls(&self) -> Vec<Call> {
        self.0.calls.take()
    }

    pub fn total(&self, wanted: Tally) -> usize {
        self.0
            .tallies
            .borrow()
            .iter()
            .filter(|(tally, _)| *tally == wanted)
            .map(|(_, amount)| amount)
            .sum()
    }

    fn answer<T: 'static>(&self, call: Call, value: impl FnOnce() -> T) -> Operation<T> {
        self.0.calls.borrow_mut().push(call);
        match self.0.behaviour.get() {
            Behaviour::Serving
            | Behaviour::Corrupting
            | Behaviour::Uncheckable(_)
            | Behaviour::Broken => futures::future::ok(value()).boxed_local(),
            Behaviour::Failing(fault) => futures::future::err(fault).boxed_local(),
            Behaviour::Silent => futures::future::pending().boxed_local(),
            Behaviour::Owing => {
                let debt = Promise::default();
                let paid = debt.promised();
                self.0.owed.0.borrow_mut().push(debt);
                let value = value();
                async move { paid.await.map(|()| value) }.boxed_local()
            }
        }
    }

    fn grant(&self, address: KeyAddress) -> Grant {
        let secret = secret(address);
        let CheckValue(check) = digest(&secret);
        Grant {
            key: CipherKey {
                address,
                secret: secret.into(),
                check: match self.0.behaviour.get() {
                    Behaviour::Corrupting => CheckValue(check + 1),
                    _ => CheckValue(check),
                },
            },
            refresh_after: self.0.refresh_after.get(),
            expire_after: self.0.expire_after.get(),
        }
    }
}

impl Port for Kms {
    fn next_request(&self) -> Operation<ProxyRequest> {
        let desk = self.0.clone();
        poll_fn(move |context| desk.inbox.borrow_mut().poll_next_unpin(context))
            .map(|request| request.ok_or(Fault::CANCELLED))
            .boxed_local()
    }

    fn companions(&self) -> Operation<()> {
        let creditor = Creditor(self.0.owed.clone());
        async move {
            let _creditor = creditor;
            futures::future::pending().await
        }
        .boxed_local()
    }

    fn known_keys(&self, wanted: &[KeyAddress], _trace: Option<UniqueId>) -> Operation<Vec<Grant>> {
        self.answer(Call::Known(wanted.to_vec()), || {
            wanted.iter().map(|address| self.grant(*address)).collect()
        })
    }

    fn latest_keys(&self, wanted: &[DomainId], _trace: Option<UniqueId>) -> Operation<Vec<Grant>> {
        let key = KeyId(self.0.generation.get());
        self.answer(Call::Latest(wanted.to_vec()), || {
            wanted
                .iter()
                .map(|domain| {
                    self.grant(KeyAddress {
                        domain: *domain,
                        key,
                    })
                })
                .collect()
        })
    }

    fn metadata(&self, wanted: &[DomainId], _trace: Option<UniqueId>) -> Operation<Vec<Metadata>> {
        self.answer(Call::Metadata(wanted.to_vec()), || {
            wanted
                .iter()
                .map(|domain| Metadata {
                    domain: *domain,
                    base: None,
                    partitions: Vec::new(),
                    refresh_at: f64::MAX,
                    expire_at: 1e9,
                })
                .collect()
        })
    }

    fn check_value(&self, secret: &[u8]) -> Result<CheckValue, Fault> {
        match self.0.behaviour.get() {
            Behaviour::Uncheckable(fault) => Err(fault),
            Behaviour::Broken => panic!("the key cannot be checked"),
            _ => Ok(digest(secret)),
        }
    }

    fn unique_id(&self) -> UniqueId {
        UniqueId([1, 2])
    }

    fn count(&self, tally: Tally, amount: usize) {
        self.0.tallies.borrow_mut().push((tally, amount));
    }

    fn time(&self, _lookup: Lookup, _seconds: f64) {}
}

pub struct Bench {
    pub clock: Clock,
    pub kms: Kms,
    pub serving: Promised<()>,
    clients: UnboundedSender<ProxyRequest>,
}

impl Bench {
    pub fn new(duty: Duty) -> Self {
        let (clients, inbox) = unbounded();
        let clock = Clock::default();
        let kms = Kms(Rc::new(Desk {
            behaviour: Cell::new(Behaviour::Serving),
            generation: Cell::new(1),
            refresh_after: Cell::new(None),
            expire_after: Cell::new(None),
            calls: RefCell::default(),
            owed: Rc::default(),
            tallies: RefCell::default(),
            inbox: RefCell::new(inbox),
        }));
        let settings = Settings {
            id: UniqueId([3, 4]),
            kms: UniqueId([5, 6]),
            duty,
            key_lifetime: 600,
            key_refresh_interval: 60,
            health_interval: 10,
            health_timeout: 2.0,
            metadata_lifetime: 60,
            metadata_refresh_interval: 1_000_000,
            longest_event: Length::UpTo(LONGEST_EVENT),
        };
        let proxy = KeyProxy::new(clock.clone(), kms.clone(), settings);
        Self {
            serving: Promised::launch(&clock, proxy.serve()),
            clock,
            kms,
            clients,
        }
    }

    pub fn ask<R: Clone + 'static>(
        &self,
        request: impl FnOnce(Reply<R>) -> ProxyRequest,
    ) -> Promised<R> {
        let promise = Promise::default();
        let promised = promise.promised();
        let reply = Reply::through(move |outcome| promise.settle(outcome));
        self.clients
            .unbounded_send(request(reply))
            .unwrap_or_default();
        promised
    }

    pub fn inquire<T, R: Clone + 'static>(
        &self,
        kind: impl FnOnce(Inquiry<T, R>) -> ProxyRequest,
        wanted: Vec<T>,
    ) -> Promised<R> {
        self.ask(|reply| {
            kind(Inquiry {
                wanted,
                trace: None,
                reply,
            })
        })
    }
}

pub fn address(domain: i64, key: u64) -> KeyAddress {
    KeyAddress {
        domain: DomainId(domain),
        key: KeyId(key),
    }
}

pub const REFUSAL: Fault = KEY_NOT_FOUND;
