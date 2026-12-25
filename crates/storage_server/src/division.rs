use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::fault::Fault;

use crate::{load::Load, meters::Meters, sample::Sample};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tail {
    LastShard,
    MoreShards,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteSplits {
    From(i64),
    Never,
}

pub struct Division {
    pub range: KeyRange,
    pub limits: Load,
    pub unlimited: i64,
    pub used: Load,
    pub estimated: Load,
    pub least_bytes: i64,
    pub write_splits: WriteSplits,
    pub tail: Tail,
    pub jitter: f64,
    pub most_splits: usize,
    pub longest_key: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Complete(Load),
    More,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Splits {
    pub keys: Vec<Bytes>,
    pub outcome: Outcome,
}

#[derive(Clone, Copy)]
struct Quantity {
    remaining: i64,
    estimated: i64,
    limit: i64,
    used: i64,
    scale: f64,
}

impl Quantity {
    fn checked(self) -> Result<Self, Fault> {
        (self.remaining >= 0 && self.limit > 0 && self.scale > 0.0)
            .then_some(self)
            .ok_or_else(|| Fault::violated("a load is divided by a positive limit"))
    }

    fn fair_share(&self, tail: Tail) -> i64 {
        let whole = match tail == Tail::LastShard || self.remaining > self.estimated {
            true => self.remaining,
            false => self.estimated,
        };
        let shares = whole as f64 / self.limit as f64 + 0.5;
        (self.remaining as f64 / shares) as i64
    }
}

struct Divider<'a, R> {
    meters: &'a Meters,
    request: &'a Division,
    roll: R,
    used: Load,
    remaining: Load,
    estimated: Load,
    last: Bytes,
}

impl Division {
    pub fn split(&self, meters: &Meters, roll: impl Fn() -> f64) -> Result<Splits, Fault> {
        let (begin, end) = (self.range.begin(), self.range.end());
        let mut divider = Divider {
            meters,
            request: self,
            roll,
            used: self.used,
            remaining: meters.load(begin, end) + self.used,
            estimated: self.estimated,
            last: begin.clone(),
        };
        let keys: Vec<_> = std::iter::from_fn(|| divider.next_split().transpose())
            .take(self.most_splits + 1)
            .collect::<Result<_, _>>()?;
        let outcome = match keys.len() > self.most_splits {
            true => Outcome::More,
            false => Outcome::Complete(meters.load(&divider.last, end) + divider.used),
        };
        Ok(Splits { keys, outcome })
    }

    fn is_worthwhile(&self, remaining: &Load) -> bool {
        let by_writes = match self.write_splits {
            WriteSplits::From(least) => remaining.written >= least,
            WriteSplits::Never => false,
        };
        remaining.bytes >= self.least_bytes.saturating_mul(2) || by_writes
    }
}

impl<R: Fn() -> f64> Divider<'_, R> {
    fn next_split(&mut self) -> Result<Option<Bytes>, Fault> {
        let next = match self.request.is_worthwhile(&self.remaining) {
            true => Some(self.next_key()?).filter(|key| key != self.request.range.end()),
            false => None,
        };
        next.iter().for_each(|key| self.advance(key));
        Ok(next)
    }

    fn advance(&mut self, key: &Bytes) {
        let taken = self.meters.load(&self.last, key) + self.used;
        self.remaining = self.remaining - taken;
        self.estimated = self.estimated - taken;
        self.used = Load::default();
        self.last = key.clone();
    }

    fn next_key(&self) -> Result<Bytes, Fault> {
        let by_bytes = self.limited(
            &self.meters.bytes,
            self.request.range.end().clone(),
            1.0,
            |load| load.bytes,
        )?;
        let large_enough = match self.request.least_bytes.wrapping_sub(self.used.bytes) {
            missing @ 1.. => {
                by_bytes.max(self.cut(&self.meters.bytes, self.request.range.end(), missing)?)
            }
            _ => by_bytes,
        };
        let rate = self.meters.per_kilosecond();
        let by_operations = self.limited(
            self.meters.operations.sample(),
            large_enough,
            rate,
            |load| load.operations,
        )?;
        let key = self.limited(self.meters.written.sample(), by_operations, rate, |load| {
            load.written
        })?;
        (key != self.last || self.used.is_started())
            .then_some(key)
            .ok_or_else(|| Fault::violated("every split makes progress"))
    }

    fn limited(
        &self,
        sample: &Sample,
        key: Bytes,
        scale: f64,
        amount: impl Fn(&Load) -> i64,
    ) -> Result<Bytes, Fault> {
        let quantity = Quantity {
            remaining: amount(&self.remaining),
            estimated: amount(&self.estimated),
            limit: amount(&self.request.limits),
            used: amount(&self.used),
            scale,
        }
        .checked()?;
        let fair = quantity.fair_share(self.request.tail);
        let offset = fair.wrapping_sub(quantity.used) as f64 / quantity.scale;
        let limited = quantity.limit < self.request.unlimited / 2 && quantity.remaining > fair;
        match (limited, offset > 0.0, self.used.is_started()) {
            (false, _, _) | (true, false, false) => Ok(key),
            (true, false, true) => Ok(self.last.clone()),
            (true, true, _) => {
                let jitter = self.request.jitter;
                let spread = (2.0 * (self.roll)()).mul_add(jitter, 1.0 - jitter);
                self.cut(sample, &key, (offset * spread) as i64)
            }
        }
    }

    fn cut(&self, sample: &Sample, end: &Bytes, offset: i64) -> Result<Bytes, Fault> {
        let range = KeyRange::new(self.last.clone(), end.clone())
            .map_err(|_| Fault::violated("a split lies after the previous one"))?;
        Ok(sample.cut(&range, offset, self.request.longest_key))
    }
}
