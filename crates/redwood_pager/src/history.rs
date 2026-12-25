use std::collections::VecDeque;

use crate::ids::Version;

struct Entry<S> {
    version: Version,
    snapshot: S,
}

pub struct History<S> {
    entries: VecDeque<Entry<S>>,
    oldest: Version,
}

impl<S> Default for History<S> {
    fn default() -> Self {
        Self {
            entries: VecDeque::new(),
            oldest: Version::INVALID,
        }
    }
}

impl<S: Clone> History<S> {
    pub fn oldest(&self) -> Version {
        self.oldest
    }

    pub fn add(&mut self, version: Version, snapshot: S) {
        match self.entries.back() {
            None => self.oldest = version,
            Some(latest) => assert!(latest.version != version, "versions are committed once"),
        }
        self.entries.push_back(Entry { version, snapshot });
    }

    pub fn at(&self, version: Version) -> Option<S> {
        let later = self
            .entries
            .partition_point(|entry| entry.version <= version);
        later
            .checked_sub(1)
            .map(|place| self.entries[place].snapshot.clone())
    }

    pub fn expire(&mut self, before: Version, is_idle: impl Fn(&S) -> bool) -> Option<S> {
        let expired = self
            .entries
            .front()
            .filter(|entry| entry.version < before && is_idle(&entry.snapshot))
            .is_some();
        (expired && self.entries.len() > 1).then_some(())?;
        let expired = self.entries.pop_front().map(|entry| entry.snapshot);
        self.oldest = self
            .entries
            .front()
            .map_or(self.oldest, |entry| entry.version);
        expired
    }
}
