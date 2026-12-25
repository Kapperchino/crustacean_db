use std::collections::VecDeque;

use bytes::Bytes;
use crustacean_core::{
    key::KeyRange,
    treap::{Measure, Treap},
};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    host::Host,
};
use itertools::Itertools;

use crate::split::{Edge, Split, SplitRequest};

#[derive(Clone, Default)]
struct Total(i64);

impl Measure<i64> for Total {
    fn of(_key: &Bytes, amount: &i64) -> Self {
        Self(*amount)
    }

    fn combine(&self, other: &Self) -> Self {
        Self(self.0 + other.0)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Sampling {
    pub unit: i64,
    pub longest_key: usize,
}

struct Expiry {
    at: f64,
    key: Bytes,
    amount: i64,
}

pub struct LoadSample {
    sampling: Sampling,
    amounts: Treap<i64, Total>,
    expiries: VecDeque<Expiry>,
}

impl LoadSample {
    pub fn new(sampling: Sampling) -> Self {
        Self {
            sampling,
            amounts: Treap::default(),
            expiries: VecDeque::new(),
        }
    }

    pub fn add<H: Host>(&mut self, host: &H, key: &[u8], amount: i64, until: f64) {
        let sampled = match amount < self.sampling.unit {
            false => Some(amount),
            true => (host.uniform() < amount as f64 / self.sampling.unit as f64)
                .then_some(self.sampling.unit),
        };
        if let Some(amount) = sampled {
            let key = Bytes::copy_from_slice(key);
            self.change(&key, amount);
            self.expiries.push_back(Expiry {
                at: until,
                key,
                amount,
            });
        }
    }

    pub fn expire(&mut self, now: f64) {
        while let Some(expired) = self.next_expired(now) {
            self.change(&expired.key, -expired.amount);
        }
    }

    pub fn total(&self, range: &KeyRange) -> i64 {
        self.before(range.end()) - self.before(range.begin())
    }

    pub fn split<H: Host>(&self, host: &H, request: &SplitRequest) -> Split {
        let key = self.middle(request).unwrap_or_else(|| {
            host.report(
                Event::new(Severity::Warning, c"CannotSplitLastSampleKey")
                    .by(Reporter::Nobody)
                    .detail(c"Range", &request.range)
                    .detail(c"Offset", request.amount),
            );
            request.far_end().clone()
        });
        Split {
            used: self.total(&request.taken(&key)),
            key,
        }
    }

    fn next_expired(&mut self, now: f64) -> Option<Expiry> {
        self.expiries
            .front()
            .is_some_and(|expiry| expiry.at <= now)
            .then(|| self.expiries.pop_front())
            .flatten()
    }

    fn change(&mut self, key: &Bytes, amount: i64) {
        let changed = self.amounts.get(key).copied().unwrap_or_default() + amount;
        let amounts = std::mem::take(&mut self.amounts);
        self.amounts = match changed {
            0 => amounts.without(&KeyRange::single(key.clone())),
            _ => amounts.insert(key.clone(), changed),
        };
    }

    fn before(&self, key: &[u8]) -> i64 {
        self.amounts.measure_before(key).0
    }

    fn key(&self, place: usize) -> Option<&Bytes> {
        self.amounts.nth(place).map(|entry| entry.key)
    }

    fn middle(&self, request: &SplitRequest) -> Option<Bytes> {
        let range = &request.range;
        let target = match request.edge {
            Edge::Front => self.before(range.begin()) + request.amount,
            Edge::Back => self.before(range.end()) - request.amount,
        };
        let start = self
            .amounts
            .first_reaching(&|total: &Total| target < total.0);
        match (self.key(start), request.edge) {
            (None, _) => Some(range.end().clone()),
            (Some(key), _) if key >= range.end() => Some(range.end().clone()),
            (Some(key), Edge::Back) if key <= range.begin() => Some(range.begin().clone()),
            (Some(_), _) => self
                .borders_below(range, start)
                .interleave(self.borders_above(range, start))
                .find(|border| self.suits(request, border))
                .map(|border| border.key),
        }
    }

    fn borders_below<'a>(
        &'a self,
        range: &'a KeyRange,
        start: usize,
    ) -> impl Iterator<Item = Border> + 'a {
        (1..=start)
            .rev()
            .filter_map(|place| self.key(place).map(|key| (place, key)))
            .take_while(|(_, key)| *key > range.begin())
            .map(|(place, key)| {
                let below = match place {
                    1 => range.begin(),
                    _ => self
                        .key(place - 1)
                        .map_or(range.begin(), |below| below.max(range.begin())),
                };
                Border {
                    key: self.between(below, key),
                    side: Edge::Back,
                }
            })
    }

    fn borders_above<'a>(
        &'a self,
        range: &'a KeyRange,
        start: usize,
    ) -> impl Iterator<Item = Border> + 'a {
        (start..self.amounts.len())
            .filter_map(|place| self.key(place).map(|key| (place, key)))
            .take_while(|(_, key)| *key < range.end())
            .map(|(place, key)| {
                let above = self
                    .key(place + 1)
                    .map_or(range.end(), |above| above.min(range.end()));
                Border {
                    key: self.between(key, above),
                    side: Edge::Front,
                }
            })
    }

    fn suits(&self, request: &SplitRequest, border: &Border) -> bool {
        let rest = match border.side {
            Edge::Back => request.range.until(&border.key),
            Edge::Front => request.range.since(&border.key),
        };
        border.side == request.edge
            || (self.total(&rest) > 0 && border.key.len() <= self.sampling.longest_key)
    }

    fn between(&self, below: &Bytes, above: &Bytes) -> Bytes {
        let limit = self.sampling.longest_key;
        let shorter = below.len().min(above.len());
        let shared = below
            .iter()
            .zip(above)
            .take(limit)
            .take_while(|(left, right)| left == right)
            .count();
        let differs = shared < shorter.min(limit);
        let extends = shared < limit && below.len() < above.len();
        match differs || extends {
            true => above.slice(..=shared),
            false => above.clone(),
        }
    }
}

struct Border {
    key: Bytes,
    side: Edge,
}
