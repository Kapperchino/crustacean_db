use std::{collections::BTreeMap, ops::Bound};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};

use crate::change::{Change, Kind};

const KEYS_END: &[u8] = b"\xff\xff";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeVersions(BTreeMap<Bytes, Version>);

impl Default for RangeVersions {
    fn default() -> Self {
        Self(BTreeMap::from([
            (Bytes::new(), Version(0)),
            (Bytes::from_static(KEYS_END), Version(0)),
        ]))
    }
}

impl RangeVersions {
    pub fn starting_at(version: Version) -> Self {
        Self(BTreeMap::from([
            (Bytes::new(), version),
            (Bytes::from_static(KEYS_END), Version(0)),
        ]))
    }

    pub fn raised(mut self, range: &KeyRange, version: Version) -> Self {
        let bounds = [range.begin(), range.end()].map(|key| (key.clone(), self.at(key)));
        bounds.into_iter().for_each(|(key, version)| {
            self.0.entry(key).or_insert(version);
        });
        self.0
            .iter_mut()
            .filter(|(start, _)| range.contains(start))
            .for_each(|(_, own)| *own = version.max(*own));
        self
    }

    pub fn entries(&self) -> impl Iterator<Item = (KeyRange, Version)> {
        let ends = self.0.keys().skip(1);
        self.0.iter().zip(ends).map(|((begin, version), end)| {
            let range = KeyRange::new(begin.clone(), end.clone());
            (range.expect("starts are in order"), *version)
        })
    }

    pub fn with(mut self, range: &KeyRange, version: Version) -> Self {
        if !range.is_empty() {
            let after = self.at(range.end());
            self.0.retain(|start, _| !range.contains(start));
            self.0.insert(range.begin().clone(), version);
            self.0.entry(range.end().clone()).or_insert(after);
        }
        self
    }

    fn at(&self, key: &Bytes) -> Version {
        self.0
            .range(..=key.clone())
            .next_back()
            .map_or(Version(0), |(_, version)| *version)
    }

    pub fn supersede(&self, change: &Change, version: Version) -> bool {
        let first = self.at(&change.first);
        let oldest = match change.kind == Kind::CLEAR_RANGE && change.first < change.second {
            true => {
                let begin = Bound::Excluded(&change.first);
                self.0
                    .range::<Bytes, _>((begin, Bound::Excluded(&change.second)))
                    .fold(first, |oldest, (_, version)| oldest.min(*version))
            }
            false => first,
        };
        oldest >= version
    }
}
