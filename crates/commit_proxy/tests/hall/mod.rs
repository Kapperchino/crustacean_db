#![allow(dead_code)]

#[path = "../town/mod.rs"]
pub mod town;

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashMap, VecDeque},
    ops::Range,
    rc::Rc,
};

use crustacean_commit_proxy::{
    books::Books,
    catalog::Catalog,
    proxy::{Burstiness, Meter, Pace, Proxy, Recovery, Tuning},
    queries::Question,
    whitelist::Whitelist,
    world::World,
};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    notified::Notified,
    priority::Priority,
    promise::Promise,
    tasks::TaskId,
};
use fastrand::Rng;
use futures::{FutureExt, future::LocalBoxFuture};
use town::{Office, Town, staffed};

#[derive(Default)]
struct Clock {
    now: f64,
    alarms: BTreeMap<(u64, u64), Promise<()>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Weather {
    Calm,
    Rough,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Crowd {
    Absent,
    Waiting,
}

#[derive(Clone)]
pub struct Bench {
    clock: Rc<RefCell<Clock>>,
    town: Town,
    pub weather: Rc<Cell<Weather>>,
    pub crowd: Rc<Cell<Crowd>>,
    pub setting: Rc<Cell<Setting>>,
}

impl Bench {
    pub fn new(town: Town) -> Self {
        Self {
            clock: Rc::default(),
            town,
            weather: Rc::new(Cell::new(Weather::Calm)),
            crowd: Rc::new(Cell::new(Crowd::Absent)),
            setting: Rc::new(Cell::new(Setting::Simulated)),
        }
    }

    pub fn step(&self) -> bool {
        let next = self.clock.borrow_mut().alarms.pop_first();
        next.map(|((time, _), alarm)| {
            self.clock.borrow_mut().now = f64::from_bits(time);
            alarm.settle(Ok(()));
        })
        .is_some()
    }

    pub fn settle(&self) {
        while self.step() {}
    }
}

impl Host for Bench {
    fn setting(&self) -> Setting {
        self.setting.get()
    }

    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        TaskId::detach(task);
    }

    fn now(&self) -> f64 {
        self.clock.borrow().now
    }

    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }

    fn set_priority(&self, _priority: Priority) {}

    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        let alarm = Promise::default();
        let rung = alarm.promised();
        let mut clock = self.clock.borrow_mut();
        let ticket = clock.alarms.len() as u64;
        let at = (clock.now + seconds).to_bits();
        let latest = clock.alarms.range((at, 0)..=(at, u64::MAX)).next_back();
        let ticket = latest.map_or(ticket, |((_, last), _)| last + 1);
        clock.alarms.insert((at, ticket), alarm);
        rung.boxed_local()
    }

    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }

    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.pause(0.0, priority)
    }

    fn give_way(&self, priority: Priority) -> Option<Operation<()>> {
        match self.crowd.get() {
            Crowd::Absent => None,
            Crowd::Waiting => Some(self.pause(0.0, priority)),
        }
    }

    fn breathe(&self) -> Option<Operation<()>> {
        None
    }

    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        self.weather.get() == Weather::Rough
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
        World::report(&self.town, event);
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome<T> {
    Answered(T),
    Refused(ErrorCode),
    Abandoned,
}

pub struct Ledger<T>(Rc<RefCell<Vec<Outcome<T>>>>);

impl<T> Clone for Ledger<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> Default for Ledger<T> {
    fn default() -> Self {
        Self(Rc::default())
    }
}

impl<T> Ledger<T> {
    pub fn take(&self) -> Vec<Outcome<T>> {
        self.0.take()
    }
}

pub struct Slip<Q, T> {
    pub asked: Q,
    outcome: Option<Outcome<T>>,
    ledger: Ledger<T>,
}

impl<Q, T> Slip<Q, T> {
    pub fn new(asked: Q, ledger: &Ledger<T>) -> Self {
        Self {
            asked,
            outcome: Some(Outcome::Abandoned),
            ledger: ledger.clone(),
        }
    }

    pub fn answered(mut self, answer: T) {
        self.outcome = Some(Outcome::Answered(answer));
    }
}

impl<Q, T> Drop for Slip<Q, T> {
    fn drop(&mut self) {
        self.ledger.0.borrow_mut().extend(self.outcome.take());
    }
}

impl<Q: 'static, T: 'static> Question for Slip<Q, T> {
    fn refuse(mut self, fault: Fault) {
        self.outcome = Some(Outcome::Refused(fault.code));
    }
}

pub struct Inbox<Q> {
    questions: Rc<RefCell<VecDeque<Q>>>,
    arrival: Rc<RefCell<Promise<()>>>,
}

impl<Q> Clone for Inbox<Q> {
    fn clone(&self) -> Self {
        Self {
            questions: self.questions.clone(),
            arrival: self.arrival.clone(),
        }
    }
}

impl<Q> Default for Inbox<Q> {
    fn default() -> Self {
        Self {
            questions: Rc::default(),
            arrival: Rc::default(),
        }
    }
}

impl<Q: 'static> Inbox<Q> {
    pub fn send(&self, question: Q) {
        self.questions.borrow_mut().push_back(question);
        self.arrival.take().settle(Ok(()));
    }

    pub fn close(&self, code: ErrorCode) {
        self.arrival.borrow().settle(Err(Fault::genuine(code)));
    }

    pub fn next(&self) -> Operation<Q> {
        let inbox = self.clone();
        async move {
            let mut arrived = inbox.questions.borrow_mut().pop_front();
            while arrived.is_none() {
                let arrival = inbox.arrival.borrow().promised();
                arrival.await?;
                arrived = inbox.questions.borrow_mut().pop_front();
            }
            arrived.ok_or(Fault::INTERNAL)
        }
        .boxed_local()
    }
}

struct Interior {
    bench: Bench,
    office: RefCell<Office>,
    ready: Promise<()>,
    version: Notified<Version>,
    last_assigned: Cell<Version>,
    commits_requested: Cell<usize>,
    books: Books,
    recovery: Cell<Recovery>,
    change: RefCell<Promise<()>>,
    meters: RefCell<HashMap<Meter, i64>>,
    tuning: Cell<Tuning>,
    pace: Cell<Pace>,
    staff: RefCell<Vec<TaskId>>,
    failure: Cell<Option<Fault>>,
}

#[derive(Clone)]
pub struct Hall<D> {
    interior: Rc<Interior>,
    pub desk: D,
}

impl<D: Clone + Default + 'static> Hall<D> {
    pub fn staffed() -> Self {
        let office = staffed();
        let bench = Bench::new(office.town.clone());
        let books = Books::new(Whitelist::read(&bench, b"/bin/snap,,  /bin/copy, "));
        let interior = Interior {
            bench,
            office: RefCell::new(office),
            ready: Promise::default(),
            version: Notified::new(Version(100)),
            last_assigned: Cell::new(Version(100)),
            commits_requested: Cell::new(0),
            books,
            recovery: Cell::new(Recovery::FULLY_RECOVERED),
            change: RefCell::default(),
            meters: RefCell::default(),
            tuning: Cell::new(Tuning {
                tenants_waiting: 10,
                locations_waiting: 10,
                granules_waiting: 10,
                longest_wait: 1.0,
                distribution_limit: 100,
                granule_limit: 20,
                remote_log_interval: 2.0,
                cost_report_interval: 3.0,
                quota_interval: 4.0,
                idempotency_lifetime: 10.0,
                burstiness_interval: 5.0,
                snapshot_backoff: 0.5,
                snapshot_retries: 2,
                restored_rows: 3,
                restored_bytes: 1000,
                burstiness: Burstiness::Logged,
            }),
            pace: Cell::new(Pace::Unhurried),
            staff: RefCell::default(),
            failure: Cell::new(None),
        };
        interior.office.borrow().town.gazette();
        Self {
            interior: Rc::new(interior),
            desk: D::default(),
        }
    }

    pub fn open() -> Self {
        let hall = Self::staffed();
        hall.make_ready();
        hall
    }
}

impl<D: Clone + 'static> Hall<D> {
    pub fn make_ready(&self) {
        self.interior.ready.settle(Ok(()));
    }

    pub fn bench(&self) -> &Bench {
        &self.interior.bench
    }

    pub fn town(&self) -> Town {
        self.interior.office.borrow().town.clone()
    }

    pub fn office(&self) -> std::cell::RefMut<'_, Office> {
        self.interior.office.borrow_mut()
    }

    pub fn gazette(&self) -> Vec<String> {
        self.town().gazette()
    }

    pub fn advance(&self, version: i64) {
        self.interior
            .last_assigned
            .set(self.interior.last_assigned.get().max(Version(version)));
        self.interior.version.set(Version(version));
    }

    pub fn assign(&self, version: i64) {
        self.interior.last_assigned.set(Version(version));
    }

    pub fn recover(&self, recovery: Recovery) {
        self.interior.recovery.set(recovery);
        self.change();
    }

    pub fn change(&self) {
        self.interior.change.take().settle(Ok(()));
    }

    pub fn meter(&self, meter: Meter, total: i64) {
        self.interior.meters.borrow_mut().insert(meter, total);
    }

    pub fn commits_requested(&self) -> usize {
        self.interior.commits_requested.get()
    }

    pub fn tune(&self, adjust: impl FnOnce(&mut Tuning)) {
        let mut tuning = self.interior.tuning.get();
        adjust(&mut tuning);
        self.interior.tuning.set(tuning);
    }

    pub fn hurry(&self) {
        self.interior.pace.set(Pace::Hurried);
    }

    pub fn counted(&self, meters: [Meter; 3]) -> [i64; 3] {
        meters.map(|meter| self.total(meter))
    }

    pub fn failure(&self) -> Option<ErrorCode> {
        self.interior.failure.get().map(|fault| fault.code)
    }

    pub fn close(&self) {
        let staff = self.interior.staff.take();
        staff.into_iter().rev().for_each(TaskId::cancel);
    }

    pub fn close_at_random(&self, rng: &mut Rng) {
        for _ in 0..rng.usize(0..6) {
            self.bench().step();
        }
        self.close();
        self.bench().settle();
    }
}

impl<D: Clone + 'static> Proxy for Hall<D> {
    type Host = Bench;
    type World = Town;

    fn host(&self) -> &Bench {
        &self.interior.bench
    }

    fn tuning(&self) -> Tuning {
        self.interior.tuning.get()
    }

    fn pace(&self) -> Pace {
        self.interior.pace.get()
    }

    fn books(&self) -> &Books {
        &self.interior.books
    }

    fn recovery(&self) -> Recovery {
        self.interior.recovery.get()
    }

    fn changed(&self) -> Operation<()> {
        self.interior.change.borrow().promised().boxed_local()
    }

    fn store(&self) -> Town {
        self.town()
    }

    fn consult<T>(&self, read: impl FnOnce(&Catalog<Town>) -> T) -> T {
        read(&self.interior.office.borrow().catalog)
    }

    fn ready(&self) -> Operation<()> {
        self.interior.ready.promised().boxed_local()
    }

    fn last_assigned(&self) -> Version {
        self.interior.last_assigned.get()
    }

    fn version(&self) -> Version {
        self.interior.version.get()
    }

    fn reached(&self, version: Version) -> Operation<()> {
        self.interior.version.at_least(version).boxed_local()
    }

    fn request_commit(&self) {
        self.interior
            .commits_requested
            .set(self.interior.commits_requested.get() + 1);
    }

    fn count(&self, meter: Meter) {
        *self.interior.meters.borrow_mut().entry(meter).or_default() += 1;
    }

    fn total(&self, meter: Meter) -> i64 {
        self.interior
            .meters
            .borrow()
            .get(&meter)
            .copied()
            .unwrap_or_default()
    }

    fn adopt(&self, work: Operation<()>) {
        let interior = Rc::downgrade(&self.interior);
        let task = TaskId::spawn(work, move |outcome| {
            let failure = outcome.err();
            interior
                .upgrade()
                .zip(failure)
                .into_iter()
                .for_each(|(hall, fault)| hall.failure.set(Some(fault)));
        });
        self.interior.staff.borrow_mut().push(task);
    }
}
