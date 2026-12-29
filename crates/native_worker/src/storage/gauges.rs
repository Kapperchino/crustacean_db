use std::{
    cell::{Cell, Ref, RefCell},
    collections::VecDeque,
    rc::{Rc, Weak},
};

use bytes::Bytes;
use crustacean_core::{
    key::KeyRange,
    range_map::{RangeMap, Segment},
    treap::Measure,
};
use crustacean_runtime::{
    fault::Fault,
    host::Host,
    promise::{Promise, Promised},
    trigger::Trigger,
};
use crustacean_storage_server::{
    load::Load,
    meters::{Expired, Meters, Scales},
    sample::{Removed, Sampling, Weight},
    sample_update::{Before, Clearance, Restoration},
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Boundaries;

impl<V> Measure<V> for Boundaries {
    fn of(_: &Bytes, _: &V) -> Self {
        Self
    }

    fn combine(&self, _: &Self) -> Self {
        Self
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Knowledge {
    #[default]
    Stored,
    Settled,
}

#[derive(Default)]
pub struct Mailbox {
    changes: RefCell<VecDeque<Load>>,
    arrived: Trigger,
}

impl Mailbox {
    fn send(&self, change: Load) {
        self.changes.borrow_mut().push_back(change);
        self.arrived.fire();
    }

    pub fn arrived(&self) -> &Trigger {
        &self.arrived
    }

    pub fn take(&self) -> Option<Load> {
        self.changes.borrow_mut().pop_front()
    }
}

#[derive(Clone, Default)]
struct Audience(Rc<Vec<Weak<Mailbox>>>);

impl PartialEq for Audience {
    fn eq(&self, other: &Self) -> bool {
        self.0.len() == other.0.len()
            && self
                .0
                .iter()
                .zip(other.0.iter())
                .all(|(one, other)| one.ptr_eq(other))
    }
}

impl Audience {
    fn with(&self, mailbox: &Rc<Mailbox>) -> Self {
        let own = [Rc::downgrade(mailbox)];
        Self(Rc::new(self.0.iter().cloned().chain(own).collect()))
    }

    fn without(&self, mailbox: *const Mailbox) -> Self {
        let others = self.0.iter().filter(|known| known.as_ptr() != mailbox);
        Self(Rc::new(others.cloned().collect()))
    }

    fn tell(&self, change: Load) {
        let present = self.0.iter().filter_map(Weak::upgrade);
        present.for_each(|mailbox| mailbox.send(change));
    }

    fn deny(&self, fault: Fault) {
        let present = self.0.iter().filter_map(Weak::upgrade);
        present.for_each(|mailbox| mailbox.arrived.abandon(fault));
    }
}

pub struct Listening {
    gauges: Rc<Gauges>,
    range: KeyRange,
    mailbox: Rc<Mailbox>,
}

impl Listening {
    pub fn mailbox(&self) -> &Mailbox {
        &self.mailbox
    }
}

impl Drop for Listening {
    fn drop(&mut self) {
        let mailbox = Rc::as_ptr(&self.mailbox);
        self.gauges
            .change_audience(&self.range, |audience| audience.without(mailbox));
    }
}

pub struct Gauges {
    meters: RefCell<Meters>,
    sampling: Sampling,
    clears: RefCell<RangeMap<Knowledge, Boundaries>>,
    most_clears: usize,
    restoration: Cell<Restoration>,
    restored: Promise<()>,
    audiences: RefCell<RangeMap<Audience, Boundaries>>,
}

impl Gauges {
    pub fn new(scales: Scales, sampling: Sampling, most_clears: usize) -> Self {
        Self {
            meters: RefCell::new(Meters::new(scales)),
            sampling,
            clears: RefCell::default(),
            most_clears,
            restoration: Cell::new(Restoration::Pending),
            restored: Promise::default(),
            audiences: RefCell::default(),
        }
    }

    pub fn meters(&self) -> Ref<'_, Meters> {
        self.meters.borrow()
    }

    pub fn weigh(&self, key: &[u8], value: &[u8]) -> Weight {
        self.sampling.weigh(key, (key.len() + value.len()) as i64)
    }

    pub fn exchange(&self, key: &[u8], size: Before) -> Before {
        let amount = match size {
            Before::Unsampled => None,
            Before::Sampled(size) => Some(size),
        };
        let mut meters = self.meters.borrow_mut();
        let before = meters.bytes.replace(key, amount);
        before.map_or(Before::Unsampled, Before::Sampled)
    }

    pub fn restore(&self, key: &[u8], amount: i64) {
        self.meters.borrow_mut().bytes.restore(key, amount);
    }

    pub fn bytes(&self, range: &KeyRange) -> i64 {
        let meters = self.meters.borrow();
        meters.bytes.estimate(range.begin(), range.end())
    }

    pub fn forget(&self, range: &KeyRange) -> Removed {
        self.meters.borrow_mut().bytes.remove_range(range)
    }

    pub fn restoration(&self) -> Restoration {
        self.restoration.get()
    }

    pub fn finish_restoration(&self) {
        self.restoration.set(Restoration::Finished);
        self.clears.take();
        self.restored.settle(Ok(()));
    }

    pub fn is_settled(&self, key: &[u8]) -> bool {
        self.clears.borrow().at(key) == Knowledge::Settled
    }

    pub fn settle(&self, range: &KeyRange) {
        let settled = self.clears.borrow().assign(range, Knowledge::Settled);
        self.clears.replace(settled);
    }

    pub fn note_clearance(&self, range: &KeyRange) -> Clearance {
        let is_new = {
            let clears = self.clears.borrow();
            let mut segments = clears.segments(range);
            segments.any(|Segment { value, .. }| value == Knowledge::Stored)
        };
        match is_new {
            true => {
                self.settle(range);
                Clearance::Noted
            }
            false => Clearance::AlreadyNoted,
        }
    }

    pub fn restored(&self) -> Promised<()> {
        self.restored.promised()
    }

    pub fn relief(&self) -> Option<Promised<()>> {
        let is_crowded = self.clears.borrow().boundaries() > self.most_clears;
        (is_crowded && !self.restored.is_settled()).then(|| self.restored.promised())
    }

    pub fn record(&self, host: &impl Host, key: &[u8], load: Load) {
        let mut meters = self.meters.borrow_mut();
        let change = meters.record(key, load, host.now(), || host.uniform());
        drop(meters);
        if change != Load::default() {
            self.tell(key, change);
        }
    }

    pub fn expire(&self, now: f64) {
        while let Some(expired) = self.next_expired(now) {
            self.tell(&expired.key, expired.change);
        }
    }

    fn next_expired(&self, now: f64) -> Option<Expired> {
        self.meters.borrow_mut().expire_next(now)
    }

    pub fn tell(&self, key: &[u8], change: Load) {
        let audience = self.audiences.borrow().at(key);
        audience.tell(change);
    }

    pub fn tell_cleared(&self, range: &KeyRange) {
        let audiences = self.audiences.borrow().clone();
        audiences
            .segments(range)
            .filter(|segment| segment.value != Audience::default())
            .for_each(|Segment { range, value }| {
                let bytes = -self.bytes(&range);
                value.tell(Load {
                    bytes,
                    ..Load::default()
                });
            });
    }

    pub fn deny(&self, range: &KeyRange, fault: Fault) {
        let audiences = self.audiences.borrow().clone();
        audiences
            .segments(range)
            .for_each(|segment| segment.value.deny(fault));
    }

    pub fn listen(self: &Rc<Self>, range: &KeyRange) -> Listening {
        let mailbox = Rc::new(Mailbox::default());
        self.change_audience(range, |audience| audience.with(&mailbox));
        Listening {
            gauges: self.clone(),
            range: range.clone(),
            mailbox,
        }
    }

    fn change_audience(&self, range: &KeyRange, change: impl Fn(&Audience) -> Audience) {
        let audiences = self.audiences.borrow().clone();
        let changed = audiences
            .segments(range)
            .fold(audiences.clone(), |changed, segment| {
                changed.assign(&segment.range, change(&segment.value))
            });
        self.audiences.replace(changed);
    }
}
