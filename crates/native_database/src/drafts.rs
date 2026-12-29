use std::{
    collections::BTreeMap,
    ops::Bound::{Included, Unbounded},
};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_special_keys::draft::{Change, Draft};

#[derive(Clone, Debug, Default)]
pub struct Drafts(BTreeMap<Bytes, Option<Change>>);

impl Drafts {
    pub fn at(&self, key: &[u8]) -> Option<Change> {
        let mut before = self.0.range::<[u8], _>((Unbounded, Included(key)));
        before.next_back().and_then(|(_, change)| change.clone())
    }

    pub fn assign(&mut self, range: &KeyRange, change: Option<Change>) {
        if !range.is_empty() {
            let after = self.at(range.end());
            self.0.retain(|key, _| !range.contains(key));
            self.0.entry(range.end().clone()).or_insert(after);
            self.0.insert(range.begin().clone(), change);
        }
    }

    pub fn within(&self, range: &KeyRange) -> Vec<Draft> {
        let boundaries = self.0.iter().zip(self.0.keys().skip(1));
        boundaries
            .filter(|((begin, _), end)| range.contains(begin) && *end <= range.end())
            .filter_map(|((begin, change), end)| {
                let range = KeyRange::new(begin.clone(), end.clone()).ok()?;
                Some(Draft {
                    range,
                    change: change.clone(),
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn range(begin: &'static [u8], end: &'static [u8]) -> KeyRange {
        KeyRange::new(begin.into(), end.into()).unwrap()
    }

    fn set(value: &'static [u8]) -> Option<Change> {
        Some(Change::Set(value.into()))
    }

    #[test]
    fn later_drafts_cover_earlier_ones() {
        let mut drafts = Drafts::default();
        drafts.assign(&KeyRange::single("b".into()), set(b"1"));
        drafts.assign(&KeyRange::single("d".into()), set(b"2"));
        drafts.assign(&range(b"a", b"c"), Some(Change::Clear));
        assert_eq!(drafts.at(b"b"), Some(Change::Clear));
        assert_eq!(drafts.at(b"c"), None);
        assert_eq!(drafts.at(b"d"), set(b"2"));
        assert_eq!(drafts.at(b"d\0"), None);
        let changed: Vec<Draft> = drafts
            .within(&range(b"", b"z"))
            .into_iter()
            .filter(|draft| draft.change.is_some())
            .collect();
        let kept = [
            (range(b"a", b"c"), Some(Change::Clear)),
            (range(b"d", b"d\0"), set(b"2")),
        ];
        let kept = kept.map(|(range, change)| Draft { range, change });
        assert_eq!(changed, kept);
    }

    #[test]
    fn a_draft_that_reaches_beyond_the_range_is_left_out() {
        let mut drafts = Drafts::default();
        drafts.assign(&range(b"a", b"m"), Some(Change::Clear));
        assert_eq!(drafts.within(&range(b"a", b"c")), []);
        assert_eq!(drafts.within(&range(b"a", b"m")).len(), 1);
    }
}
