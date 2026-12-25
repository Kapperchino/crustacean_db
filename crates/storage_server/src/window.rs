use bytes::Bytes;
use crustacean_core::{
    key::{KeyRange, successor},
    version::Version,
};

use crate::history::{Discarded, Draw, Entry, History, Shape, Snapshot};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    Set(Bytes),
    ClearTo(Bytes),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Recent {
    pub change: Change,
    pub inserted: Version,
}

impl Recent {
    pub fn cleared_to(&self) -> Option<&Bytes> {
        match &self.change {
            Change::Set(_) => None,
            Change::ClearTo(end) => Some(end),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Sighting {
    Value(Bytes),
    Cleared,
    Unseen,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Placement {
    Beside,
    Splitting,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reach {
    Engulfing(Bytes),
    Unlimited,
    Until { key: Bytes, resume: Bytes },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Widened {
    pub begin: Option<Bytes>,
    pub reach: Reach,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trace {
    Set,
    Clear,
}

pub struct Window(History<Recent>);

impl Window {
    pub fn new(draw: Draw) -> Self {
        Self(History::new(draw))
    }

    pub fn oldest_version(&self) -> Version {
        self.0.oldest_version()
    }

    pub fn latest_version(&self) -> Version {
        self.0.latest_version()
    }

    pub fn advance(&mut self, version: Version) {
        self.0.advance(version);
    }

    pub fn forget_before(&mut self, oldest: Version) -> Discarded<Recent> {
        self.0.forget_before(oldest)
    }

    pub fn at(&self, version: Version) -> Snapshot<Recent> {
        self.0.at(version)
    }

    pub fn find(&self, version: Version, key: &[u8]) -> Sighting {
        Self::sight(&self.0.at(version), key)
    }

    pub fn find_latest(&self, key: &[u8]) -> Sighting {
        Self::sight(self.0.latest(), key)
    }

    fn sight(snapshot: &Snapshot<Recent>, key: &[u8]) -> Sighting {
        snapshot
            .floor(key)
            .map_or(Sighting::Unseen, |entry| match &entry.value().change {
                Change::Set(value) if entry.key() == key => Sighting::Value(value.clone()),
                Change::ClearTo(end) if end.as_ref() > key => Sighting::Cleared,
                Change::Set(_) | Change::ClearTo(_) => Sighting::Unseen,
            })
    }

    pub fn widen(&self, begin: &[u8], end: &[u8]) -> Widened {
        let latest = self.0.latest();
        Widened {
            begin: latest
                .before(begin)
                .filter(|entry| reaches(entry, begin))
                .map(|entry| entry.key().clone()),
            reach: latest
                .floor(end)
                .filter(|entry| reaches(entry, end))
                .and_then(|entry| entry.value().cleared_to().cloned())
                .map_or_else(|| Self::reach_beyond(latest, end), Reach::Engulfing),
        }
    }

    fn reach_beyond(latest: &Snapshot<Recent>, end: &[u8]) -> Reach {
        latest
            .ceiling(end)
            .map_or(Reach::Unlimited, |entry| Reach::Until {
                key: entry.key().clone(),
                resume: entry.value().cleared_to().unwrap_or(entry.key()).clone(),
            })
    }

    pub fn set(&mut self, key: Bytes, value: Bytes) -> Placement {
        let covering = self.0.latest().floor(&key).filter(|entry| {
            entry
                .value()
                .cleared_to()
                .is_some_and(|end| end.as_ref() > key.as_ref())
        });
        let placement = match &covering {
            None => Placement::Beside,
            Some(clear) => {
                self.split(clear, &key);
                Placement::Splitting
            }
        };
        self.record(key, Change::Set(value));
        placement
    }

    fn split(&mut self, clear: &Entry<Recent>, key: &Bytes) {
        let earlier = Recent {
            change: Change::ClearTo(key.clone()),
            inserted: clear.value().inserted,
        };
        let next = successor(key);
        self.0.insert(clear.key().clone(), earlier);
        if let Some(end) = clear.value().cleared_to().filter(|end| **end != next) {
            self.record(next, Change::ClearTo(end.clone()));
        }
    }

    pub fn clear(&mut self, range: &KeyRange) {
        assert!(!range.is_empty(), "a clear covers at least one key");
        self.0.remove_range(range.begin(), range.end());
        self.record(range.begin().clone(), Change::ClearTo(range.end().clone()));
    }

    fn record(&mut self, key: Bytes, change: Change) {
        let inserted = self.latest_version();
        self.0.insert(key, Recent { change, inserted });
    }

    pub fn retire(&mut self, key: &[u8], trace: Trace, durable: Version) {
        let own = self
            .0
            .latest()
            .floor(key)
            .filter(|entry| entry.key() == key);
        self.retire_entry(own, durable);
        match trace {
            Trace::Clear => {}
            Trace::Set => self.retire_entry(self.0.latest().after(key), durable),
        }
    }

    fn retire_entry(&mut self, entry: Option<Entry<Recent>>, durable: Version) {
        if let Some(entry) = entry {
            let inserted = entry.value().inserted;
            assert!(inserted >= durable, "older changes were already retired");
            if inserted == durable {
                self.0.remove(entry.key());
            }
        }
    }

    pub fn overhang(&self, end: &[u8]) -> Option<Bytes> {
        self.0
            .latest()
            .before(end)
            .and_then(|entry| entry.value().cleared_to().cloned())
            .filter(|cleared| cleared.as_ref() > end)
    }

    pub fn exclude(&mut self, range: &KeyRange) {
        if let Some(end) = self.overhang(range.end()) {
            self.record(range.end().clone(), Change::ClearTo(end));
        }
        let preceding = self.0.latest().before(range.begin()).filter(|entry| {
            entry
                .value()
                .cleared_to()
                .is_some_and(|end| end > range.begin())
        });
        if let Some(entry) = preceding {
            let shortened = Recent {
                change: Change::ClearTo(range.begin().clone()),
                inserted: entry.value().inserted,
            };
            self.0.insert(entry.key().clone(), shortened);
        }
        self.0.remove_range(range.begin(), range.end());
    }

    pub fn first_from(&self, key: &[u8]) -> Option<Entry<Recent>> {
        self.0.latest().ceiling(key)
    }

    pub fn first_after(&self, key: &[u8]) -> Option<Entry<Recent>> {
        self.0.latest().after(key)
    }

    pub fn last_before(&self, key: &[u8]) -> Option<Entry<Recent>> {
        self.0.latest().before(key)
    }

    pub fn shape(&self) -> Option<Shape> {
        self.0.latest().shape()
    }
}

fn reaches(entry: &Entry<Recent>, key: &[u8]) -> bool {
    entry
        .value()
        .cleared_to()
        .is_some_and(|end| end.as_ref() >= key)
}
