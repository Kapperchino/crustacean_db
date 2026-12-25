#![allow(dead_code)]

pub mod lab;

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ops::Range,
    panic::Location,
    rc::Rc,
};

use crustacean_redwood_pager::{
    ids::PageId,
    page::{Dimensions, Page, XorKey},
};
use crustacean_runtime::{
    assertion::{Surroundings, install},
    event::Event,
    eventual::{Eventual, Settler},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    tasks::TaskId,
};
use futures::{FutureExt, future::LocalBoxFuture};

thread_local! {
    static VIOLATIONS: RefCell<Vec<String>> = RefCell::default();
}

fn call(work: &mut dyn FnMut()) -> Result<(), Fault> {
    work();
    Ok(())
}

fn note_violation(expectation: &str, _place: &Location<'_>) {
    VIOLATIONS.with_borrow_mut(|violations| violations.push(expectation.to_owned()));
}

fn watch_violations() {
    install(Surroundings {
        catcher: call,
        witness: note_violation,
    });
}

pub fn violations() -> Vec<String> {
    VIOLATIONS.take()
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Moment {
    nanoseconds: u64,
    ticket: u64,
}

struct Clock {
    now: Cell<u64>,
    tickets: Cell<u64>,
    alarms: RefCell<BTreeMap<Moment, Settler<()>>>,
    random: Cell<u64>,
    events: RefCell<Vec<Event>>,
}

#[derive(Clone)]
pub struct World(Rc<Clock>);

impl World {
    pub fn new(seed: u64) -> Self {
        watch_violations();
        Self(Rc::new(Clock {
            now: Cell::new(0),
            tickets: Cell::new(0),
            alarms: RefCell::default(),
            random: Cell::new(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1),
            events: RefCell::default(),
        }))
    }

    pub fn next(&self) -> u64 {
        let mut state = self.0.random.get();
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        self.0.random.set(state);
        state >> 20
    }

    pub fn below(&self, limit: u64) -> u64 {
        self.next() % limit
    }

    pub fn alarm(&self, nanoseconds: u64) -> Eventual<()> {
        let settler = Settler::default();
        let moment = Moment {
            nanoseconds: self.0.now.get() + nanoseconds,
            ticket: self.0.tickets.replace(self.0.tickets.get() + 1),
        };
        self.0.alarms.borrow_mut().insert(moment, settler.clone());
        settler.eventual()
    }

    pub fn latency(&self) -> Eventual<()> {
        self.alarm(1 + self.below(50_000))
    }

    pub fn erratic_latency(&self) -> Eventual<()> {
        let slowness = [1, 1, 1, 60][self.below(4) as usize];
        self.alarm(slowness * (1 + self.below(50_000)))
    }

    pub fn run(&self) {
        while let Some((moment, settler)) = self.next_alarm() {
            self.0.now.set(moment.nanoseconds);
            settler.settle(Ok(()));
        }
    }

    pub fn finish<T: Clone + 'static>(&self, work: Eventual<T>) -> Result<T, Fault> {
        while let (None, Some((moment, settler))) = (work.outcome(), self.pending_alarm(&work)) {
            self.0.now.set(moment.nanoseconds);
            settler.settle(Ok(()));
        }
        work.outcome().cloned().expect("the work finishes")
    }

    pub fn step(&self) {
        if let Some((moment, settler)) = self.next_alarm() {
            self.0.now.set(moment.nanoseconds);
            settler.settle(Ok(()));
        }
    }

    pub fn events(&self) -> Vec<Event> {
        self.0.events.borrow().clone()
    }

    fn pending_alarm<T>(&self, work: &Eventual<T>) -> Option<(Moment, Settler<()>)> {
        match work.is_settled() {
            true => None,
            false => self.next_alarm(),
        }
    }

    fn next_alarm(&self) -> Option<(Moment, Settler<()>)> {
        self.0.alarms.borrow_mut().pop_first()
    }
}

impl Host for World {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }

    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        TaskId::detach(task);
    }

    fn now(&self) -> f64 {
        self.0.now.get() as f64 / 1e9
    }

    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }

    fn set_priority(&self, _priority: Priority) {}

    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        self.alarm((seconds * 1e9) as u64)
            .into_future()
            .boxed_local()
    }

    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }

    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.pause(0.0, priority)
    }

    fn give_way(&self, priority: Priority) -> Option<Operation<()>> {
        (self.below(4) == 0).then(|| self.pause(0.0, priority))
    }

    fn breathe(&self) -> Option<Operation<()>> {
        None
    }

    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        false
    }

    fn uniform(&self) -> f64 {
        self.below(1 << 40) as f64 / (1_u64 << 40) as f64
    }

    fn between(&self, range: Range<i64>) -> i64 {
        range.start + self.below((range.end - range.start) as u64) as i64
    }

    fn skewed(&self, range: Range<i64>) -> i64 {
        self.between(range)
    }

    fn report(&self, event: Event) {
        self.0.events.borrow_mut().push(event);
    }
}

struct Sheet {
    bytes: RefCell<Vec<u8>>,
    dimensions: Dimensions,
    key: Cell<XorKey>,
}

#[derive(Clone)]
pub struct TestPage(Rc<Sheet>);

impl TestPage {
    pub fn new(dimensions: Dimensions) -> Self {
        Self::from_bytes(dimensions, vec![0; dimensions.physical])
    }

    pub fn from_bytes(dimensions: Dimensions, bytes: Vec<u8>) -> Self {
        Self(Rc::new(Sheet {
            bytes: RefCell::new(bytes),
            dimensions,
            key: Cell::new(XorKey { key: 1, partner: 2 }),
        }))
    }

    pub fn raw(&self) -> Vec<u8> {
        self.0.bytes.borrow().clone()
    }

    pub fn fill(&self, start: usize, bytes: &[u8]) {
        self.0.bytes.borrow_mut()[start..start + bytes.len()].copy_from_slice(bytes);
    }

    pub fn holders(&self) -> usize {
        Rc::strong_count(&self.0)
    }
}

impl Page for TestPage {
    fn dimensions(&self) -> Dimensions {
        self.0.dimensions
    }

    fn read<R>(&self, inspect: impl FnOnce(&[u8]) -> R) -> R {
        inspect(&self.0.bytes.borrow()[..self.0.dimensions.logical])
    }

    fn write<R>(&self, change: impl FnOnce(&mut [u8]) -> R) -> R {
        change(&mut self.0.bytes.borrow_mut()[..self.0.dimensions.logical])
    }

    fn portion(&self, range: Range<usize>) -> Result<Self, Fault> {
        let size = Dimensions {
            logical: range.len(),
            physical: range.len(),
        };
        let bytes = self.0.bytes.borrow();
        let portion = bytes.get(range).ok_or(Fault::INTERNAL)?;
        Ok(Self::from_bytes(size, portion.to_vec()))
    }

    fn duplicate(&self) -> Self {
        let copy = Self::from_bytes(self.0.dimensions, self.raw());
        copy.0.key.set(self.0.key.get());
        copy
    }

    fn reveal(&self) {}

    fn xor_key(&self) -> XorKey {
        self.0.key.get()
    }

    fn encrypt(&self, _id: PageId) -> Result<(), Fault> {
        Ok(())
    }

    fn decrypt(&self, _id: PageId) -> Result<(), Fault> {
        Ok(())
    }
}
