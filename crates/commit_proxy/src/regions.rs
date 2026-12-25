use std::{
    collections::{BTreeMap, btree_map::Range},
    ops::Bound::{Excluded, Included, Unbounded},
};

use bytes::Bytes;
use crustacean_core::{interval::Interval, key::KeyRange};

use crate::system::DATABASE_END;

#[derive(Debug, PartialEq, Eq)]
pub struct Region<'a, V> {
    pub begin: &'a Bytes,
    pub end: &'a Bytes,
    pub value: &'a V,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Clip<'a, V> {
    pub keys: Interval<'a>,
    pub value: &'a V,
}

pub struct Regions<V> {
    starts: BTreeMap<Bytes, V>,
    end: Bytes,
}

impl<V: Clone> Regions<V> {
    pub fn everywhere(value: V) -> Self {
        Self {
            starts: BTreeMap::from([(Bytes::new(), value)]),
            end: Bytes::from_static(DATABASE_END),
        }
    }

    pub fn count(&self) -> usize {
        self.starts.len()
    }

    pub fn containing(&self, key: &[u8]) -> Region<'_, V> {
        let (begin, value) = self
            .starts
            .range::<[u8], _>((Unbounded, Included(key)))
            .next_back()
            .expect("the first region starts at the empty key");
        self.region(begin, value)
    }

    pub fn before(&self, key: &[u8]) -> Region<'_, V> {
        let (begin, value) = self
            .starts
            .range::<[u8], _>((Unbounded, Excluded(key)))
            .next_back()
            .or_else(|| self.starts.first_key_value())
            .expect("the first region starts at the empty key");
        self.region(begin, value)
    }

    pub fn at(&self, key: &[u8]) -> &V {
        self.containing(key).value
    }

    pub fn within(&self, interval: Interval) -> impl DoubleEndedIterator<Item = &V> {
        self.starting_between(interval.begin(), interval.end())
            .map(|(_, value)| value)
    }

    pub fn between(
        &self,
        begin: &[u8],
        end: &[u8],
    ) -> impl DoubleEndedIterator<Item = Region<'_, V>> {
        self.starting_between(begin, end)
            .map(|(begin, value)| self.region(begin, value))
    }

    fn starting_between(&self, begin: &[u8], end: &[u8]) -> Range<'_, Bytes, V> {
        let first: &[u8] = match begin < self.end.as_ref() {
            true => self.containing(begin).begin,
            false => &self.end,
        };
        self.starts
            .range::<[u8], _>((Included(first), Excluded(end.max(first))))
    }

    pub fn clipped<'a>(&'a self, interval: Interval<'a>) -> impl Iterator<Item = Clip<'a, V>> {
        let regions = self.starting_between(interval.begin(), interval.end());
        let ends = regions.clone().skip(1).map(|(begin, _)| begin.as_ref());
        regions
            .zip(ends.chain([interval.end()]))
            .map(move |((begin, value), end)| {
                let begin = interval.begin().max(begin);
                let keys = Interval::new(begin, end).expect("regions are ordered");
                Clip { keys, value }
            })
    }

    pub fn values_mut(&mut self) -> impl Iterator<Item = &mut V> {
        self.starts.values_mut()
    }

    pub fn start(&mut self, begin: Bytes, value: V) {
        self.starts.insert(begin, value);
    }

    pub fn insert(&mut self, range: &KeyRange, value: V) {
        if !range.is_empty() {
            self.split_at(range.end());
            self.starts
                .extract_if(range.begin().clone()..range.end().clone(), |_, _| true)
                .for_each(drop);
            self.starts.insert(range.begin().clone(), value);
        }
    }

    pub fn carve(&mut self, range: &KeyRange) -> impl Iterator<Item = &mut V> {
        self.split_at(range.begin());
        self.split_at(range.end());
        self.starts
            .range_mut(range.begin().clone()..range.end().clone())
            .map(|(_, value)| value)
    }

    fn split_at(&mut self, key: &Bytes) {
        if *key < self.end && !self.starts.contains_key(key) {
            let value = self.at(key).clone();
            self.starts.insert(key.clone(), value);
        }
    }

    fn region<'a>(&'a self, begin: &'a Bytes, value: &'a V) -> Region<'a, V> {
        let end = self
            .starts
            .range::<[u8], _>((Excluded(begin.as_ref()), Unbounded))
            .next()
            .map_or(&self.end, |(next, _)| next);
        Region { begin, end, value }
    }
}

impl<V: Clone + PartialEq> Regions<V> {
    pub fn assert_coalesced(&self) {
        let neighbours = self.starts.values().zip(self.starts.values().skip(1));
        neighbours.for_each(|(first, second)| assert!(first != second, "neighbours differ"));
    }

    pub fn coalesce(&mut self) {
        let mut previous = None;
        self.starts.retain(|_, value| {
            let distinct = previous.as_ref() != Some(value);
            if distinct {
                previous = Some(value.clone());
            }
            distinct
        });
    }
}
