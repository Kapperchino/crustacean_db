use std::{
    collections::BTreeMap,
    iter::once,
    ops::Bound::{Excluded, Unbounded},
};

use bytes::Bytes;
use crustacean_core::key::KeyRange;

pub fn span(begin: &Bytes, end: &Bytes) -> KeyRange {
    KeyRange::new(begin.clone(), end.clone()).expect("boundaries ascend")
}

pub fn covers(outer: &KeyRange, inner: &KeyRange) -> bool {
    outer.begin() <= inner.begin() && inner.end() <= outer.end()
}

#[derive(Debug)]
pub struct Segment<'a, V> {
    pub begin: &'a Bytes,
    pub end: &'a Bytes,
    pub value: &'a V,
}

impl<V> Segment<'_, V> {
    pub fn range(&self) -> KeyRange {
        span(self.begin, self.end)
    }
}

pub struct Partition<V> {
    starts: BTreeMap<Bytes, V>,
    end: Bytes,
}

impl<V: Clone> Partition<V> {
    pub fn new(whole: &KeyRange, value: V) -> Self {
        Self {
            starts: BTreeMap::from([(whole.begin().clone(), value)]),
            end: whole.end().clone(),
        }
    }

    pub fn len(&self) -> usize {
        self.starts.len()
    }

    pub fn is_empty(&self) -> bool {
        self.starts.is_empty()
    }

    pub fn containing(&self, key: &Bytes) -> Segment<'_, V> {
        self.since(self.floor(key))
            .next()
            .expect("a partition covers every key")
    }

    pub fn preceding(&self, key: &Bytes) -> Segment<'_, V> {
        self.starts
            .range::<Bytes, _>(..key)
            .next_back()
            .and_then(|(begin, _)| self.since(begin).next())
            .expect("another segment comes first")
    }

    pub fn value_mut(&mut self, key: &Bytes) -> &mut V {
        self.starts
            .range_mut::<Bytes, _>(..=key)
            .next_back()
            .map(|(_, value)| value)
            .expect("a partition covers every key")
    }

    pub fn segments(&self) -> impl Iterator<Item = Segment<'_, V>> {
        self.since(self.floor(&Bytes::new()))
    }

    pub fn intersecting(&self, range: &KeyRange) -> impl Iterator<Item = Segment<'_, V>> {
        self.since(self.floor(range.begin()))
            .take_while(|segment| segment.begin < range.end())
    }

    pub fn contained(&self, range: &KeyRange) -> impl Iterator<Item = Segment<'_, V>> {
        self.since(range.begin())
            .take_while(|segment| segment.end <= range.end())
    }

    pub fn affected(&self, range: &KeyRange) -> Vec<KeyRange> {
        let first = self.containing(range.begin());
        let before = (first.begin != range.begin()).then(|| span(first.begin, range.begin()));
        let after = (*range.end() < self.end)
            .then(|| self.containing(range.end()))
            .filter(|last| last.begin != range.end())
            .map(|last| span(range.end(), last.end));
        before
            .into_iter()
            .chain(once(range.clone()))
            .chain(after)
            .collect()
    }

    pub fn assign(&mut self, range: &KeyRange, value: V) -> Vec<V> {
        match range.is_empty() {
            true => Vec::new(),
            false => {
                self.divide(range.end());
                let replaced: Vec<Bytes> = self
                    .starts
                    .range::<Bytes, _>(range.begin()..range.end())
                    .map(|(begin, _)| begin.clone())
                    .collect();
                let values = replaced
                    .iter()
                    .filter_map(|begin| self.starts.remove(begin))
                    .collect();
                self.starts.insert(range.begin().clone(), value);
                values
            }
        }
    }

    pub fn into_values(self) -> impl Iterator<Item = V> {
        self.starts.into_values()
    }

    fn divide(&mut self, key: &Bytes) {
        if *key < self.end && !self.starts.contains_key(key) {
            let value = self.containing(key).value.clone();
            self.starts.insert(key.clone(), value);
        }
    }

    fn floor(&self, key: &Bytes) -> &Bytes {
        self.starts
            .range::<Bytes, _>(..=key)
            .next_back()
            .map(|(begin, _)| begin)
            .expect("a partition covers every key")
    }

    fn since(&self, key: &Bytes) -> impl Iterator<Item = Segment<'_, V>> {
        let begins = self.starts.range::<Bytes, _>(key..);
        let first = begins.clone().next().map_or(&self.end, |(begin, _)| begin);
        let ends = self
            .starts
            .range::<Bytes, _>((Excluded(first), Unbounded))
            .map(|(begin, _)| begin)
            .chain(once(&self.end));
        begins
            .zip(ends)
            .map(|((begin, value), end)| Segment { begin, end, value })
    }
}
