use std::mem::take;

use bytes::Bytes;
use crustacean_core::{
    key::{KeyRange, successor},
    treap::{Carved, Measure, Remains, Treap},
};
use crustacean_storage::checksum::{Digest, lookup3};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Total(i64);

impl Measure<i64> for Total {
    fn of(_key: &Bytes, value: &i64) -> Self {
        Self(*value)
    }

    fn combine(&self, other: &Self) -> Self {
        Self(self.0 + other.0)
    }
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct Sampling {
    pub overhead: i64,
    pub factor: i64,
    pub least_probability: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Choice {
    Sampled,
    Skipped,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Weight {
    pub probability: f64,
    pub amount: i64,
    pub choice: Choice,
}

impl Weight {
    const NOTHING: Self = Self {
        probability: 0.0,
        amount: 0,
        choice: Choice::Skipped,
    };

    pub fn sampled(&self) -> Option<i64> {
        match self.choice {
            Choice::Sampled => Some(self.amount),
            Choice::Skipped => None,
        }
    }
}

impl Sampling {
    pub fn weigh(&self, key: &[u8], size: i64) -> Weight {
        match size {
            0 => Weight::NOTHING,
            size => self.weigh_present(key, size),
        }
    }

    fn weigh_present(&self, key: &[u8], size: i64) -> Weight {
        let room = key.len() as i64 + self.overhead;
        let portion = size as f64 / room as f64 / self.factor as f64;
        let probability = portion.clamp(self.least_probability, 1.0);
        let place = f64::from(lookup3(key, Digest::default()).primary) / 2_f64.powi(32);
        Weight {
            probability,
            amount: (size as f64 / probability) as i64,
            choice: match place < probability {
                true => Choice::Sampled,
                false => Choice::Skipped,
            },
        }
    }
}

pub struct Removed(Remains<i64, Total>);

impl Removed {
    pub fn release(&mut self, most: usize) -> usize {
        self.0.release(most)
    }
}

#[derive(Default)]
pub struct Sample(Treap<i64, Total>);

impl Sample {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn get(&self, key: &[u8]) -> Option<i64> {
        self.0.get(key).copied()
    }

    pub fn set(&mut self, key: &[u8], amount: i64) {
        self.0 = take(&mut self.0).insert(Bytes::copy_from_slice(key), amount);
    }

    pub fn replace(&mut self, key: &[u8], amount: Option<i64>) -> Option<i64> {
        let previous = self.get(key);
        match (amount, previous) {
            (Some(amount), _) => self.set(key, amount),
            (None, Some(_)) => {
                self.remove(key);
            }
            (None, None) => {}
        }
        previous
    }

    pub fn restore(&mut self, key: &[u8], amount: i64) {
        if self.get(key).is_none() {
            self.set(key, amount);
        }
    }

    pub fn add(&mut self, key: &[u8], change: i64) {
        match self.get(key).unwrap_or(0) + change {
            0 => {
                self.remove(key);
            }
            amount => self.set(key, amount),
        }
    }

    pub fn remove(&mut self, key: &[u8]) -> usize {
        let range = KeyRange::new(Bytes::copy_from_slice(key), successor(key));
        self.remove_range(&range.expect("a key precedes its successor"))
            .release(1)
    }

    pub fn remove_range(&mut self, range: &KeyRange) -> Removed {
        let Carved { taken, rest } = take(&mut self.0).carve(range);
        self.0 = rest;
        Removed(taken.into())
    }

    pub fn total_before(&self, key: &[u8]) -> i64 {
        self.0.measure_before(key).0
    }

    pub fn estimate(&self, begin: &[u8], end: &[u8]) -> i64 {
        self.total_before(end) - self.total_before(begin)
    }

    pub fn first_beyond(&self, amount: i64) -> Option<&Bytes> {
        let place = self.0.first_reaching(&|total| amount < total.0);
        self.0.nth(place).map(|entry| entry.key)
    }

    pub fn first_from(&self, key: &[u8]) -> Option<&Bytes> {
        self.0.starting_at(key).next().map(|entry| entry.key)
    }

    pub fn first_after(&self, key: &[u8]) -> Option<&Bytes> {
        self.0
            .starting_at(key)
            .map(|entry| entry.key)
            .find(|other| other.as_ref() > key)
    }

    fn inner_before(&self, key: &Bytes) -> Option<&Bytes> {
        self.0
            .rank(key)
            .checked_sub(1)
            .filter(|index| *index > 0)
            .and_then(|index| self.0.nth(index))
            .map(|entry| entry.key)
    }

    pub fn cut(&self, range: &KeyRange, offset: i64, longest: usize) -> Bytes {
        self.first_beyond(self.total_before(range.begin()) + offset)
            .filter(|middle| *middle < range.end())
            .map_or(range.end().clone(), |middle| {
                self.cut_below(range, middle, longest)
                    .unwrap_or_else(|| self.cut_above(range, middle, longest))
            })
    }

    fn cut_below(&self, range: &KeyRange, middle: &Bytes, longest: usize) -> Option<Bytes> {
        let begin = range.begin();
        let lower = self
            .inner_before(middle)
            .map_or(begin, |key| key.max(begin));
        (self.0.rank(middle) > 0 && middle > begin)
            .then(|| shortest_between(lower, middle, longest))
            .filter(|cut| self.estimate(begin, cut) > 0 && cut.len() <= longest)
    }

    fn cut_above(&self, range: &KeyRange, middle: &Bytes, longest: usize) -> Bytes {
        let end = range.end();
        let upper = self.first_after(middle).map_or(end, |key| key.min(end));
        shortest_between(middle, upper, longest)
    }

    pub fn split_points(&self, range: &KeyRange, chunk: i64) -> Vec<Bytes> {
        let next = |begin: &Bytes| {
            self.first_beyond(self.total_before(begin) + chunk)
                .and_then(|found| match found == begin {
                    true => self.first_after(found),
                    false => Some(found),
                })
                .filter(|key| *key <= range.end())
                .cloned()
        };
        std::iter::successors(next(range.begin()), next).collect()
    }
}

fn shortest_between(begin: &Bytes, end: &Bytes, longest: usize) -> Bytes {
    let shared = begin
        .iter()
        .zip(end)
        .take(longest)
        .take_while(|(left, right)| left == right)
        .count();
    let differs = shared < begin.len().min(end.len()).min(longest);
    let extends = shared < longest && begin.len() < end.len();
    match differs || extends {
        true => end.slice(..=shared),
        false => end.clone(),
    }
}
