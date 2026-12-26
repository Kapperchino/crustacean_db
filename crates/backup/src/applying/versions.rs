use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};

pub const NEVER: Version = Version(-1);
const EVERYTHING_END: &[u8] = b"\xff\xff";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stretch {
    pub begin: Bytes,
    pub end: Bytes,
    pub version: Version,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Versions(BTreeMap<Bytes, Version>);

impl Default for Versions {
    fn default() -> Self {
        let bounds = [Bytes::new(), Bytes::from_static(EVERYTHING_END)];
        Self(bounds.map(|bound| (bound, Version(0))).into())
    }
}

impl Versions {
    pub fn set_from(&mut self, begin: Bytes, version: Version) {
        self.0.insert(begin, version);
    }

    pub fn erase(&mut self, begin: &[u8], end: &[u8]) {
        self.0
            .retain(|bound, _| bound.as_ref() < begin || bound.as_ref() >= end);
    }

    pub fn cover(&mut self, range: &KeyRange, version: Version) {
        let after = self.version_at(range.end());
        self.0.entry(range.end().clone()).or_insert(after);
        self.erase(range.begin(), range.end());
        self.set_from(range.begin().clone(), version);
    }

    pub fn version_at(&self, key: &Bytes) -> Version {
        self.0
            .range(..=key.clone())
            .next_back()
            .map_or(Version(0), |(_, version)| *version)
    }

    pub fn stretches(&self) -> impl Iterator<Item = Stretch> + '_ {
        self.0
            .iter()
            .zip(self.0.keys().skip(1))
            .map(|((begin, version), end)| Stretch {
                begin: begin.clone(),
                end: end.clone(),
                version: *version,
            })
    }

    pub fn meeting<'a>(&'a self, range: &'a KeyRange) -> impl Iterator<Item = Stretch> + 'a {
        self.stretches()
            .skip_while(|stretch| stretch.end <= *range.begin())
            .take_while(|stretch| stretch.begin < *range.end())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(text: &'static str) -> Bytes {
        Bytes::from_static(text.as_bytes())
    }

    fn range(begin: &'static str, end: &'static str) -> KeyRange {
        KeyRange::new(key(begin), key(end)).expect("ordered keys")
    }

    #[test]
    fn covering_a_range_keeps_the_version_behind_it() {
        let mut versions = Versions::default();
        versions.set_from(key("b"), Version(5));
        versions.cover(&range("c", "d"), Version(9));
        let versions_at = ["a", "b", "c", "d"].map(|text| versions.version_at(&key(text)).0);
        assert_eq!(versions_at, [0, 5, 9, 5]);
    }

    #[test]
    fn only_stretches_inside_the_range_meet_it() {
        let mut versions = Versions::default();
        versions.set_from(key("b"), Version(5));
        versions.set_from(key("d"), Version(6));
        let met = |begin, end| -> Vec<i64> {
            let range = range(begin, end);
            versions
                .meeting(&range)
                .map(|stretch| stretch.version.0)
                .collect()
        };
        assert_eq!(met("a", "b"), [0]);
        assert_eq!(met("b", "e"), [5, 6]);
        assert_eq!(met("c", "c"), [5]);
        assert_eq!(met("b", "b"), [0i64; 0]);
    }

    #[test]
    fn erasing_joins_a_range_with_the_one_before_it() {
        let mut versions = Versions::default();
        versions.set_from(key("b"), Version(5));
        versions.set_from(key("d"), Version(6));
        versions.erase(b"b", b"d");
        assert_eq!(versions.version_at(&key("c")), Version(0));
        assert_eq!(versions.version_at(&key("d")), Version(6));
    }
}
