use std::iter::{once, successors};

use bytes::Bytes;
use crustacean_core::key::KeyRange;

use crate::arbor::{Arbor, Entry};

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
    starts: Arbor<V>,
    len: usize,
    end: Bytes,
}

impl<V: Clone> Partition<V> {
    pub fn new(whole: &KeyRange, value: V) -> Self {
        let mut starts = Arbor::default();
        starts.plant(whole.begin().clone(), value.clone());
        starts.plant(whole.end().clone(), value);
        Self {
            starts,
            len: 1,
            end: whole.end().clone(),
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn containing(&self, key: &Bytes) -> Segment<'_, V> {
        self.starts
            .last_at_or_before(key)
            .and_then(|start| self.segment(start))
            .expect("a partition covers every key")
    }

    pub fn preceding(&self, key: &Bytes) -> Segment<'_, V> {
        self.starts
            .last_before(key)
            .and_then(|start| self.segment(start))
            .expect("another segment comes first")
    }

    pub fn value_mut(&mut self, key: &Bytes) -> &mut V {
        let begin = self.containing(key).begin.clone();
        self.starts
            .get_mut(&begin)
            .expect("a partition covers every key")
    }

    pub fn segments(&self) -> impl Iterator<Item = Segment<'_, V>> {
        self.since(self.containing(&Bytes::new()).begin)
    }

    pub fn intersecting(&self, range: &KeyRange) -> impl Iterator<Item = Segment<'_, V>> {
        self.since(self.containing(range.begin()).begin)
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
                let replaced = self.starts.fell(range);
                self.starts.plant(range.begin().clone(), value);
                self.len = self.len + 1 - replaced.len();
                replaced
            }
        }
    }

    fn divide(&mut self, key: &Bytes) {
        let value = self
            .starts
            .last_at_or_before(key)
            .filter(|start| start.key != key)
            .map(|start| start.value.clone());
        self.len += usize::from(value.is_some());
        value
            .into_iter()
            .for_each(|value| self.starts.plant(key.clone(), value));
    }

    fn segment<'a>(&'a self, start: Entry<'a, V>) -> Option<Segment<'a, V>> {
        (*start.key < self.end).then(|| Segment {
            begin: start.key,
            end: self
                .starts
                .first_after(start.key)
                .map_or(&self.end, |next| next.key),
            value: start.value,
        })
    }

    fn since(&self, key: &Bytes) -> impl Iterator<Item = Segment<'_, V>> {
        let start = |entry| self.segment(entry);
        successors(
            self.starts.first_at_or_after(key).and_then(start),
            move |segment| self.starts.first_at_or_after(segment.end).and_then(start),
        )
    }
}
