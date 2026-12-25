use std::{
    collections::{BTreeMap, VecDeque},
    ops::Range,
};

use crustacean_core::version::Version;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shards {
    Unchanged,
    Changed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Activity {
    Quiet,
    Eventful,
}

#[derive(Clone, Debug)]
pub struct StateRecord<S> {
    pub shards: Shards,
    pub transactions: usize,
    pub bytes: i64,
    pub state: S,
}

impl<S> StateRecord<S> {
    pub fn activity(&self) -> Activity {
        match (self.shards, self.transactions) {
            (Shards::Unchanged, 0) => Activity::Quiet,
            _ => Activity::Eventful,
        }
    }
}

struct Weight {
    version: Version,
    bytes: i64,
}

pub struct StateHistory<S> {
    records: BTreeMap<Version, StateRecord<S>>,
    weights: VecDeque<Weight>,
    oldest: Version,
}

impl<S> Default for StateHistory<S> {
    fn default() -> Self {
        Self {
            records: BTreeMap::new(),
            weights: VecDeque::new(),
            oldest: Version(0),
        }
    }
}

impl<S> StateHistory<S> {
    pub fn oldest(&self) -> Version {
        self.oldest
    }

    pub fn first_heavy(&self) -> Option<Version> {
        self.weights.front().map(|weight| weight.version)
    }

    pub fn record(&mut self, version: Version, record: StateRecord<S>) {
        if record.bytes > 0 {
            self.weights.push_back(Weight {
                version,
                bytes: record.bytes,
            });
        }
        self.records.insert(version, record);
    }

    pub fn within(&self, versions: Range<Version>) -> impl Iterator<Item = &StateRecord<S>> {
        self.records.range(versions).map(|(_, record)| record)
    }

    pub fn forget_through(&mut self, version: Version) -> i64 {
        self.oldest = Version(version.0 + 1);
        self.records = self.records.split_off(&self.oldest);
        std::iter::from_fn(|| self.forget_weight(version)).sum()
    }

    fn forget_weight(&mut self, version: Version) -> Option<i64> {
        self.weights
            .front()
            .is_some_and(|weight| weight.version <= version)
            .then(|| self.weights.pop_front())
            .flatten()
            .map(|weight| weight.bytes)
    }
}
