use bytes::Bytes;
use crustacean_core::key::KeyRange;

use crate::{fading::Fading, load::Load, sample::Sample};

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct Scales {
    pub seconds: f64,
    pub per_kilosecond: f64,
    pub written: i64,
    pub operations: i64,
    pub read: i64,
    pub reads: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Measured {
    Bytes,
    Read,
    Reads,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Hot {
    pub begin: Bytes,
    pub end: Bytes,
    pub bytes: i64,
    pub read: f64,
    pub reads: f64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Expired {
    pub key: Bytes,
    pub change: Load,
}

pub struct Meters {
    scales: Scales,
    pub bytes: Sample,
    pub written: Fading,
    pub operations: Fading,
    pub read: Fading,
    pub reads: Fading,
}

impl Meters {
    pub fn new(scales: Scales) -> Self {
        Self {
            scales,
            bytes: Sample::default(),
            written: Fading::new(scales.written),
            operations: Fading::new(scales.operations),
            read: Fading::new(scales.read),
            reads: Fading::new(scales.reads),
        }
    }

    pub fn per_kilosecond(&self) -> f64 {
        self.scales.per_kilosecond
    }

    fn rate(&self, amount: i64) -> i64 {
        (amount as f64 * self.scales.per_kilosecond) as i64
    }

    pub fn load(&self, begin: &[u8], end: &[u8]) -> Load {
        let rate = |fading: &Fading| self.rate(fading.sample().estimate(begin, end));
        Load {
            bytes: self.bytes.estimate(begin, end),
            written: rate(&self.written),
            operations: rate(&self.operations),
            read: rate(&self.read),
            reads: 0,
        }
    }

    pub fn record(&mut self, key: &[u8], load: Load, now: f64, roll: impl Fn() -> f64) -> Load {
        let expires = now + self.scales.seconds;
        let sampled = Load {
            bytes: 0,
            written: self.written.add(key, load.written, expires, &roll),
            operations: self.operations.add(key, load.operations, expires, &roll),
            read: self.read.add(key, load.read, expires, &roll),
            reads: self.reads.add(key, load.reads, expires, &roll),
        };
        Load {
            bytes: 0,
            written: self.rate(sampled.written),
            operations: self.rate(sampled.operations),
            read: self.rate(sampled.read),
            reads: self.rate(sampled.reads),
        }
    }

    pub fn expire_next(&mut self, now: f64) -> Option<Expired> {
        let whole_rate = self.scales.per_kilosecond as i64;
        let written = |change| Load {
            written: change,
            ..Load::default()
        };
        let operations = |change| Load {
            operations: change,
            ..Load::default()
        };
        let read = |change| Load {
            read: change,
            ..Load::default()
        };
        let expired = |fading: &mut Fading, load: fn(i64) -> Load| {
            fading.expire_next(now).map(|expiry| Expired {
                change: load(whole_rate * expiry.change),
                key: expiry.key,
            })
        };
        expired(&mut self.written, written)
            .or_else(|| expired(&mut self.operations, operations))
            .or_else(|| expired(&mut self.read, read))
    }

    pub fn hot_ranges(&self, range: &KeyRange, chunks: i32, measured: Measured) -> Vec<Hot> {
        let sample = match measured {
            Measured::Bytes => &self.bytes,
            Measured::Read => self.read.sample(),
            Measured::Reads => self.reads.sample(),
        };
        let total = sample.estimate(range.begin(), range.end());
        let chunk = (total as f64 / f64::from(chunks)).max(1.0);
        let mut next = Some(range.begin().clone()).filter(|begin| range.contains(begin));
        std::iter::from_fn(|| {
            let begin = next.take()?;
            let first = sample.first_from(&begin)?;
            let reach = sample.total_before(first) as f64 + chunk - 1.0;
            let end = sample
                .first_beyond(reach as i64)
                .and_then(|key| sample.first_after(key));
            next = end.filter(|end| range.contains(end)).cloned();
            Some(self.hot(begin, end.unwrap_or(range.end()).clone()))
        })
        .collect()
    }

    fn hot(&self, begin: Bytes, end: Bytes) -> Hot {
        let per_second =
            |fading: &Fading| fading.sample().estimate(&begin, &end) as f64 / self.scales.seconds;
        Hot {
            bytes: self.bytes.estimate(&begin, &end),
            read: per_second(&self.read),
            reads: per_second(&self.reads),
            begin,
            end,
        }
    }
}
