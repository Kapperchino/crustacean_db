use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    protocol::Direction,
    selector::{Anchor, KeySelector},
};
use crustacean_runtime::fault::Fault;

use crate::{
    edge::Edge,
    page::{Page, Rest},
    written::{Claim, Cursor, END_OF_KEYS, Segment},
};

const RANGE_SIZE: usize = 24;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tolerance {
    AnyWrites,
    NoWrites,
}

const FEWEST_RECENT: usize = 1_024;

#[derive(Clone, Default)]
pub struct Conflicts {
    merged: Vec<KeyRange>,
    recent: Vec<KeyRange>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stretch {
    pub begin: Bytes,
    pub claim: Claim,
}

fn tolerated(at: &Cursor, tolerance: Tolerance) -> Result<(), Fault> {
    match (tolerance, at.segment()) {
        (Tolerance::NoWrites, Segment::Cleared | Segment::Independent | Segment::Dependent) => {
            Err(Fault::genuine(ErrorCode::MAPPED_RANGE_READS_OWN_WRITES))
        }
        _ => Ok(()),
    }
}

fn past(selector: &KeySelector) -> Bytes {
    match selector.anchor {
        Anchor::BeforeKey => selector.key.clone(),
        Anchor::AfterKey => following(&selector.key),
    }
}

fn following(key: &Bytes) -> Bytes {
    match key == END_OF_KEYS {
        true => key.clone(),
        false => successor(key),
    }
}

pub fn read_for_key(selector: &KeySelector, found: &Bytes) -> Result<KeyRange, Fault> {
    let range = match selector.offset {
        ..=0 => KeyRange::new(found.clone(), past(selector)),
        _ => KeyRange::new(past(selector), following(found)),
    };
    range.map_err(Fault::genuine)
}

#[derive(Clone, Copy, Debug)]
pub struct Bounds<'a> {
    pub begin: &'a KeySelector,
    pub end: &'a KeySelector,
    pub last: &'a Bytes,
}

impl Bounds<'_> {
    pub fn read(&self, page: &Page, direction: Direction) -> Result<KeyRange, Fault> {
        let Self { begin, end, last } = self;
        let has_more = page.rest == Rest::More;
        let (low, high) = match (begin.key < end.key, direction) {
            (true, Direction::Forward) if end.offset > 0 && has_more => (&begin.key, &begin.key),
            (true, Direction::Reverse) if begin.offset <= 1 && has_more => (&end.key, &end.key),
            (true, _) => (&begin.key, &end.key),
            (false, _) => (&end.key, &begin.key),
        };
        let mut low = match page.extremes.begin && begin.offset <= 0 {
            true => Bytes::new(),
            false => low.clone(),
        };
        let mut high = match page.extremes.end && end.offset > 0 {
            true => Bytes::clone(last),
            false => high.clone(),
        };
        if let Some((first, final_row)) = page.rows.first().zip(page.rows.last()) {
            let (smallest, greatest) = match direction {
                Direction::Forward => (&first.key, &final_row.key),
                Direction::Reverse => (&final_row.key, &first.key),
            };
            let (lowers, raises) = match direction {
                Direction::Forward => (begin.offset <= 0, true),
                Direction::Reverse => (true, end.offset > 0),
            };
            if lowers {
                low = low.min(smallest.clone());
            }
            if raises && high <= *greatest {
                high = following(greatest);
            }
        }
        KeyRange::new(low, high).map_err(Fault::genuine)
    }
}

impl FromIterator<KeyRange> for Conflicts {
    fn from_iter<I: IntoIterator<Item = KeyRange>>(ranges: I) -> Self {
        ranges
            .into_iter()
            .fold(Self::default(), |mut conflicts, range| {
                conflicts.insert(&range);
                conflicts
            })
    }
}

fn merged(mut ranges: Vec<KeyRange>) -> Vec<KeyRange> {
    ranges.sort_unstable_by(|left, right| left.begin().cmp(right.begin()));
    let mut merged: Vec<KeyRange> = Vec::with_capacity(ranges.len());
    ranges
        .into_iter()
        .for_each(|range| match merged.last_mut() {
            Some(last) if range.begin() <= last.end() => {
                let end = range.end().max(last.end()).clone();
                *last = KeyRange::covering(last.begin().clone(), [end]);
            }
            _ => merged.push(range),
        });
    merged
}

impl Conflicts {
    fn insert(&mut self, range: &KeyRange) {
        if !range.is_empty() {
            self.recent.push(range.clone());
        }
        if self.recent.len() > self.merged.len().max(FEWEST_RECENT) {
            self.merged = self.ranges();
            self.recent.clear();
        }
    }

    pub fn read_key(
        &mut self,
        key: &Bytes,
        at: &Cursor,
        tolerance: Tolerance,
    ) -> Result<usize, Fault> {
        tolerated(at, tolerance)?;
        Ok(match at.reads_database() {
            true => self.note_key(key),
            false => 0,
        })
    }

    pub fn note_key(&mut self, key: &Bytes) -> usize {
        self.insert(&KeyRange::single(key.clone()));
        2 * key.len() + 1 + RANGE_SIZE
    }

    pub fn read_range(
        &mut self,
        range: &KeyRange,
        at: &mut Cursor,
        tolerance: Tolerance,
    ) -> Result<usize, Fault> {
        at.seek(range.begin())?;
        let mut size = 0;
        while at.begin() < *range.end() {
            tolerated(at, tolerance)?;
            let begin = at.begin().max(range.begin().into());
            let end = at.end().min(range.end().into());
            if at.reads_database() && begin < end {
                let read = KeyRange::new(begin.key(), end.key()).map_err(Fault::genuine)?;
                self.insert(&read);
                size += range.begin().len() + range.end().len() + RANGE_SIZE;
            }
            at.advance()?;
        }
        Ok(size)
    }

    pub fn ranges(&self) -> Vec<KeyRange> {
        merged([&self.merged[..], &self.recent].concat())
    }

    pub fn stretches(&self, range: &KeyRange) -> Vec<Stretch> {
        let edges = self.ranges().into_iter().flat_map(|read| {
            [
                (read.begin().clone(), Claim::Conflicting),
                (read.end().clone(), Claim::Free),
            ]
        });
        let everything = KeyRange::everything();
        edges
            .filter(|(begin, _)| range.contains(begin) && everything.contains(begin))
            .map(|(begin, claim)| Stretch { begin, claim })
            .collect()
    }
}

pub fn claimed_by(mut at: Cursor, end: &Edge) -> Result<Vec<KeyRange>, Fault> {
    let mut claimed: Vec<KeyRange> = Vec::new();
    while at.begin() < *end {
        if at.claim() == Claim::Conflicting {
            let range = KeyRange::new(at.begin().key(), at.end().key()).map_err(Fault::genuine)?;
            claimed.push(range);
        }
        at.advance()?;
    }
    Ok(claimed)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn range(begin: &'static [u8], end: &'static [u8]) -> KeyRange {
        KeyRange::new(begin.into(), end.into()).unwrap()
    }

    #[test]
    fn touching_ranges_are_listed_as_one_stretch() {
        let ranges = [
            range(b"c", b"d"),
            range(b"a", b"b"),
            range(b"b", b"c"),
            range(b"x", b"x"),
        ];
        let conflicts: Conflicts = ranges.into_iter().collect();
        let listed = conflicts.stretches(&range(b"", b"\xff\xff"));
        let stretch = |begin: &'static [u8], claim| Stretch {
            begin: begin.into(),
            claim,
        };
        assert_eq!(
            listed,
            [
                stretch(b"a", Claim::Conflicting),
                stretch(b"d", Claim::Free)
            ]
        );
        assert_eq!(
            conflicts.stretches(&range(b"b", b"z")),
            [stretch(b"d", Claim::Free)]
        );
    }

    #[test]
    fn many_ranges_become_the_same_stretches_as_a_map_of_keys() {
        let mut number = 7u32;
        let mut draw = |sides: u32| {
            number = number.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            (number >> 16) % sides
        };
        let mut conflicts = Conflicts::default();
        let mut read = vec![false; 5_000];
        for _ in 0..6_000 {
            let begin = draw(4_990);
            let end = begin + draw(3);
            let key = |place: u32| Bytes::from(format!("{place:05}"));
            conflicts.insert(&KeyRange::new(key(begin), key(end)).unwrap());
            read[begin as usize..end as usize].fill(true);
        }
        let place = |key: &Bytes| -> usize { std::str::from_utf8(key).unwrap().parse().unwrap() };
        let ranges = conflicts.ranges();
        let mut found = vec![false; 5_000];
        ranges.iter().for_each(|range| {
            found[place(range.begin())..place(range.end())].fill(true);
        });
        assert_eq!(found, read);
        assert!(
            ranges
                .windows(2)
                .all(|pair| pair[0].end() < pair[1].begin())
        );
    }
}
