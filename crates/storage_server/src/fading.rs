use std::collections::VecDeque;

use bytes::Bytes;

use crate::sample::Sample;

#[derive(Clone, Debug, PartialEq)]
pub struct Expiry {
    at: f64,
    pub key: Bytes,
    pub change: i64,
}

pub struct Fading {
    sample: Sample,
    units: i64,
    expiries: VecDeque<Expiry>,
}

impl Fading {
    pub fn new(units: i64) -> Self {
        Self {
            sample: Sample::default(),
            units,
            expiries: VecDeque::new(),
        }
    }

    pub fn sample(&self) -> &Sample {
        &self.sample
    }

    pub fn waiting(&self) -> usize {
        self.expiries.len()
    }

    pub fn add(&mut self, key: &[u8], amount: i64, expires: f64, roll: impl Fn() -> f64) -> i64 {
        let sampled = self.sampled(amount, roll);
        if sampled != 0 {
            self.sample.add(key, sampled);
            self.expiries.push_back(Expiry {
                at: expires,
                key: Bytes::copy_from_slice(key),
                change: -sampled,
            });
        }
        sampled
    }

    fn sampled(&self, amount: i64, roll: impl Fn() -> f64) -> i64 {
        match amount.abs() {
            0 => 0,
            size if size >= self.units => amount,
            size => match roll() < size as f64 / self.units as f64 {
                true => self.units * amount.signum(),
                false => 0,
            },
        }
    }

    pub fn expire_next(&mut self, now: f64) -> Option<Expiry> {
        let expiry = self.expiries.pop_front_if(|expiry| expiry.at <= now)?;
        self.sample.add(&expiry.key, expiry.change);
        Some(expiry)
    }
}
