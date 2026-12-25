use crustacean_core::key::KeyRange;

use crate::partition::span;

pub fn coalesced(mut ranges: Vec<KeyRange>) -> Vec<KeyRange> {
    ranges.sort_by(|left, right| left.begin().cmp(right.begin()));
    let mut merged: Vec<KeyRange> = Vec::with_capacity(ranges.len());
    ranges
        .into_iter()
        .for_each(|range| match merged.last_mut() {
            Some(last) if range.begin() <= last.end() => {
                let end = last.end().max(range.end()).clone();
                *last = span(last.begin(), &end);
            }
            Some(_) | None => merged.push(range),
        });
    merged
}

pub fn overlap(left: &KeyRange, right: &KeyRange) -> KeyRange {
    let begin = left.begin().max(right.begin());
    let end = left.end().min(right.end());
    match begin < end {
        true => span(begin, end),
        false => span(begin, begin),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mismatch {
    pub left: Option<KeyRange>,
    pub right: Option<KeyRange>,
}

impl Mismatch {
    fn between(left: Option<&KeyRange>, right: Option<&KeyRange>) -> Self {
        Self {
            left: left.cloned(),
            right: right.cloned(),
        }
    }

    pub fn find(left: &[KeyRange], right: &[KeyRange]) -> Option<Self> {
        let ends = |ranges: &[KeyRange]| {
            let begin = ranges.first().map(|range| range.begin().clone());
            let end = ranges.last().map(|range| range.end().clone());
            [begin, end]
        };
        let ([left_begin, left_end], [right_begin, right_end]) = (ends(left), ends(right));
        match (left_begin == right_begin, left_end == right_end) {
            (false, _) => Some(Self::between(left.first(), right.first())),
            (true, false) => Some(Self::between(left.last(), right.last())),
            (true, true) => Self::walk(left, right),
        }
    }

    fn walk(mut left: &[KeyRange], mut right: &[KeyRange]) -> Option<Self> {
        let mut found = None;
        let mut seen = None;
        while let (None, [first, others @ ..], [second, rest @ ..]) = (&found, left, right) {
            let begins = [first, second].map(|range| Some(range.begin()).max(seen));
            let end = first.end().min(second.end());
            found = (begins[0] != begins[1]).then(|| Self::between(Some(first), Some(second)));
            seen = Some(end);
            left = match first.end() == end {
                true => others,
                false => left,
            };
            right = match second.end() == end {
                true => rest,
                false => right,
            };
        }
        found
    }
}
