use bytes::Bytes;

use crate::{
    key::{KeyRange, successor},
    treap::{Iter, Measure, Treap},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Segment<V> {
    pub range: KeyRange,
    pub value: V,
}

pub struct RangeMap<V, M>(Treap<V, M>);

impl<V, M> Clone for RangeMap<V, M> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<V, M> Default for RangeMap<V, M> {
    fn default() -> Self {
        Self(Treap::default())
    }
}

impl<V: Clone + Default + PartialEq, M: Measure<V>> RangeMap<V, M> {
    pub fn at(&self, key: &[u8]) -> V {
        self.0
            .floor(key)
            .map(|entry| entry.value.clone())
            .unwrap_or_default()
    }

    pub fn assign(&self, range: &KeyRange, value: V) -> Self {
        match range.is_empty() {
            true => self.clone(),
            false => {
                let before = self.0.clone().split(range.begin()).before;
                let after = self.0.clone().split(&successor(range.end())).after;
                let preceding = before
                    .last()
                    .map(|entry| entry.value.clone())
                    .unwrap_or_default();
                let opening = boundary(range.begin(), &preceding, value.clone());
                let closing = boundary(range.end(), &value, self.at(range.end()));
                Self(before.join(opening).join(closing).join(after))
            }
        }
    }

    pub fn segments(&self, range: &KeyRange) -> Segments<'_, V, M> {
        Segments {
            opening: self.at(range.begin()),
            boundaries: self.0.within(&range.since(&successor(range.begin()))),
            remaining: range.clone(),
        }
    }

    pub fn boundaries(&self) -> usize {
        self.0.len()
    }
}

pub struct Segments<'a, V, M> {
    remaining: KeyRange,
    opening: V,
    boundaries: Iter<'a, V, M>,
}

impl<V: Clone, M: Measure<V>> Iterator for Segments<'_, V, M> {
    type Item = Segment<V>;

    fn next(&mut self) -> Option<Segment<V>> {
        let boundary = self.boundaries.next();
        let end = boundary
            .as_ref()
            .map_or(self.remaining.end(), |entry| entry.key)
            .clone();
        let next = boundary
            .as_ref()
            .map_or(&self.opening, |entry| entry.value)
            .clone();
        let segment = Segment {
            range: self.remaining.until(&end),
            value: std::mem::replace(&mut self.opening, next),
        };
        self.remaining = self.remaining.since(&end);
        Some(segment).filter(|segment| !segment.range.is_empty())
    }
}

impl<V: Clone, M: Measure<V>> DoubleEndedIterator for Segments<'_, V, M> {
    fn next_back(&mut self) -> Option<Segment<V>> {
        let boundary = self.boundaries.next_back();
        let begin = boundary
            .as_ref()
            .map_or(self.remaining.begin(), |entry| entry.key)
            .clone();
        let segment = Segment {
            range: self.remaining.since(&begin),
            value: boundary
                .as_ref()
                .map_or(&self.opening, |entry| entry.value)
                .clone(),
        };
        self.remaining = self.remaining.until(&begin);
        Some(segment).filter(|segment| !segment.range.is_empty())
    }
}

fn boundary<V: Clone + PartialEq, M: Measure<V>>(
    key: &Bytes,
    previous: &V,
    next: V,
) -> Treap<V, M> {
    match *previous == next {
        true => Treap::default(),
        false => Treap::singleton(key.clone(), next),
    }
}
