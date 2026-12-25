use std::{
    collections::BTreeMap,
    ops::Bound::{Excluded, Included, Unbounded},
};

use crate::{error::ErrorCode, key::KeyRange};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Interval<'a> {
    begin: &'a [u8],
    end: &'a [u8],
}

impl<'a> From<&'a KeyRange> for Interval<'a> {
    fn from(range: &'a KeyRange) -> Self {
        Self {
            begin: range.begin(),
            end: range.end(),
        }
    }
}

impl<'a> Interval<'a> {
    pub fn new(begin: &'a [u8], end: &'a [u8]) -> Result<Self, ErrorCode> {
        (begin <= end)
            .then_some(Self { begin, end })
            .ok_or(ErrorCode::INVERTED_RANGE)
    }

    pub fn begin(&self) -> &'a [u8] {
        self.begin
    }

    pub fn end(&self) -> &'a [u8] {
        self.end
    }

    pub fn is_empty(&self) -> bool {
        self.begin == self.end
    }
}

#[derive(Default)]
pub struct Coverage<'a>(BTreeMap<&'a [u8], &'a [u8]>);

impl<'a> Coverage<'a> {
    pub fn touches(&self, interval: Interval) -> bool {
        self.0
            .range::<[u8], _>((Unbounded, Excluded(interval.end)))
            .next_back()
            .is_some_and(|(_, end)| *end > interval.begin)
    }

    pub fn cover(&mut self, interval: Interval<'a>) {
        let begin = self
            .0
            .range::<[u8], _>((Unbounded, Included(interval.begin)))
            .next_back()
            .filter(|(_, end)| **end >= interval.begin)
            .map_or(interval.begin, |(begin, _)| *begin);
        let absorbed: Vec<_> = self
            .0
            .range::<[u8], _>((Included(begin), Included(interval.end)))
            .map(|(begin, end)| (*begin, *end))
            .collect();
        let end = absorbed
            .iter()
            .fold(interval.end, |furthest, (begin, end)| {
                self.0.remove(begin);
                furthest.max(end)
            });
        self.0.insert(begin, end);
    }

    pub fn intervals(&self) -> impl Iterator<Item = Interval<'a>> + '_ {
        self.0.iter().map(|(begin, end)| Interval { begin, end })
    }
}
