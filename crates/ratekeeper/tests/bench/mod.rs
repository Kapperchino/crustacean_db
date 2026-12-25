#![allow(dead_code)]

use std::{
    cell::{Cell, RefCell},
    ffi::CStr,
    hash::{DefaultHasher, Hash, Hasher},
    ops::Range,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_ratekeeper::tag::Tag;
use crustacean_runtime::{
    event::Event,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    promise::Promised,
    tasks::TaskId,
};
use futures::{FutureExt, future::LocalBoxFuture};

pub fn tag(name: impl AsRef<[u8]>) -> Tag {
    let mut hasher = DefaultHasher::new();
    name.as_ref().hash(&mut hasher);
    Tag::new(Bytes::copy_from_slice(name.as_ref()), hasher.finish())
}

pub fn is_near(desired: f64, actual: f64) -> bool {
    (desired - actual).abs() * 10.0 < desired
}

#[derive(Default)]
struct Desk {
    clock: Cell<f64>,
    draws: Cell<u64>,
    events: RefCell<Vec<Event>>,
}

#[derive(Clone, Default)]
pub struct Bench(Rc<Desk>);

impl Bench {
    pub fn seeded(seed: u64) -> Self {
        let bench = Self::default();
        bench.0.draws.set(seed);
        bench
    }

    pub fn move_to(&self, time: f64) {
        self.0.clock.set(time);
    }

    pub fn reported(&self, kind: &CStr) -> usize {
        self.0
            .events
            .borrow()
            .iter()
            .filter(|event| event.kind == kind)
            .count()
    }

    pub fn events(&self) -> Vec<Event> {
        self.0.events.borrow().clone()
    }

    fn draw(&self) -> u64 {
        let state = self.0.draws.get().wrapping_add(0x9e37_79b9_7f4a_7c15);
        self.0.draws.set(state);
        let mixed = (state ^ (state >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }
}

impl Host for Bench {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }

    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        TaskId::detach(task);
    }

    fn now(&self) -> f64 {
        self.0.clock.get()
    }

    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }

    fn set_priority(&self, _priority: Priority) {}

    fn pause(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        Promised::settled(Ok(())).boxed_local()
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
        (self.draw() >> 11) as f64 / (1_u64 << 53) as f64
    }

    fn between(&self, range: Range<i64>) -> i64 {
        range.start + (self.draw() % range.end.abs_diff(range.start)) as i64
    }

    fn skewed(&self, range: Range<i64>) -> i64 {
        self.between(range)
    }

    fn report(&self, event: Event) {
        self.0.events.borrow_mut().push(event);
    }
}
