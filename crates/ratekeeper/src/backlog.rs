use crate::{
    rate::RateKnobs,
    smoother::{Smoother, greater, lesser},
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct DiskSpace {
    pub free: i64,
    pub total: i64,
    pub used: i64,
    pub available: i64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct QueueReport {
    pub instance: i64,
    pub durable: i64,
    pub input: i64,
    pub space: DiskSpace,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Buffer {
    pub target: i64,
    pub spring: i64,
}

impl Buffer {
    pub fn strain(self, queue: i64) -> f64 {
        let spring = self.spring as f64;
        lesser(2.0, (queue - self.target + self.spring) as f64 / spring)
    }

    pub fn write_rate(self, window: f64) -> f64 {
        (self.target - self.spring) as f64 / window
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shortage {
    None,
    Space,
    SpaceRatio,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Room {
    pub reserve: i64,
    pub spare: i64,
    pub buffer: Buffer,
    pub shortage: Shortage,
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct Folding {
    pub usual: f64,
    pub slow: f64,
}

#[derive(Debug)]
pub struct Backlog {
    last: QueueReport,
    durable: Smoother,
    settled: Smoother,
    input: Smoother,
    available: Smoother,
    capacity: Smoother,
}

impl Backlog {
    pub fn new(folding: Folding) -> Self {
        let usual = Smoother::new(folding.usual);
        Self {
            last: QueueReport {
                instance: -1,
                ..QueueReport::default()
            },
            durable: usual.clone(),
            settled: Smoother::new(folding.slow),
            input: usual.clone(),
            available: usual.clone(),
            capacity: usual,
        }
    }

    pub fn absorb(&mut self, report: QueueReport, now: f64) -> Option<f64> {
        let previous = std::mem::replace(&mut self.last, report);
        let QueueReport {
            instance,
            durable,
            input,
            space,
        } = report;
        let totals = [
            (&mut self.durable, durable),
            (&mut self.settled, durable),
            (&mut self.input, input),
            (&mut self.available, space.available),
            (&mut self.capacity, space.total),
        ];
        let is_continued = previous.instance == instance;
        totals.into_iter().for_each(|(smoother, total)| {
            match is_continued {
                true => smoother.set_total(total as f64, now),
                false => smoother.reset(total as f64),
            };
        });
        is_continued.then(|| (durable - previous.durable) as f64)
    }

    pub fn last(&self) -> &QueueReport {
        &self.last
    }

    pub fn durable(&self, now: f64) -> f64 {
        self.durable.estimate(now)
    }

    pub fn available(&self, now: f64) -> f64 {
        self.available.estimate(now)
    }

    pub fn capacity(&self, now: f64) -> f64 {
        self.capacity.estimate(now)
    }

    pub fn queue(&self, now: f64) -> i64 {
        (self.last.input as f64 - self.durable(now)) as i64
    }

    pub fn input_rate(&self, now: f64) -> f64 {
        self.input.rate(now)
    }

    pub fn durable_rate(&self, now: f64) -> f64 {
        self.settled.rate(now)
    }

    pub fn room(&self, wanted: Buffer, knobs: &RateKnobs, now: f64) -> Room {
        let share = (knobs.least_space_ratio * self.capacity(now)) as i64;
        let reserve = greater(knobs.least_space, share);
        let available = self.available(now);
        let spare = available as i64 - reserve;
        let slack = ((available - reserve as f64) * 0.2) as i64;
        let buffer = Buffer {
            target: greater(1, lesser(wanted.target, spare)),
            spring: greater(1, lesser(wanted.spring, slack)),
        };
        let shortage = match (buffer.target == wanted.target, reserve == knobs.least_space) {
            (true, _) => Shortage::None,
            (false, true) => Shortage::Space,
            (false, false) => Shortage::SpaceRatio,
        };
        Room {
            reserve,
            spare: greater(spare, 0),
            buffer,
            shortage,
        }
    }
}
