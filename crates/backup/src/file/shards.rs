use std::{collections::BTreeMap, ops::Bound};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::fault::Fault;

pub const LAST: &[u8] = b"\xff\xff";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Coverage {
    Skipped,
    Done,
    Pending(u64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Shards {
    starts: BTreeMap<Bytes, Coverage>,
    boundaries: u64,
}

impl Default for Shards {
    fn default() -> Self {
        Self {
            starts: BTreeMap::from([(Bytes::new(), Coverage::Pending(0))]),
            boundaries: 0,
        }
    }
}

impl Shards {
    pub fn split(&mut self, boundary: Bytes) {
        self.boundaries += 1;
        self.starts
            .insert(boundary, Coverage::Pending(self.boundaries));
    }

    pub fn within(&mut self, range: &KeyRange) -> impl Iterator<Item = &mut Coverage> {
        self.cut(range.begin());
        self.cut(range.end());
        let bounds = (Bound::Included(range.begin()), Bound::Excluded(range.end()));
        self.starts
            .range_mut::<Bytes, _>(bounds)
            .map(|(_, coverage)| coverage)
    }

    pub fn skip(&mut self, range: &KeyRange) {
        if !range.is_empty() {
            self.cut(range.end());
            let bounds = (Bound::Included(range.begin()), Bound::Excluded(range.end()));
            let inside: Vec<Bytes> = self
                .starts
                .range::<Bytes, _>(bounds)
                .map(|(start, _)| start.clone())
                .collect();
            inside.iter().for_each(|start| {
                self.starts.remove(start);
            });
            self.starts.insert(range.begin().clone(), Coverage::Skipped);
        }
    }

    pub fn coverages(&self) -> impl Iterator<Item = Coverage> {
        self.starts.values().copied()
    }

    fn cut(&mut self, key: &Bytes) {
        let own = self.at(key);
        if key != LAST {
            self.starts.entry(key.clone()).or_insert(own);
        }
    }

    fn at(&self, key: &Bytes) -> Coverage {
        self.starts
            .range::<Bytes, _>((Bound::Unbounded, Bound::Included(key)))
            .next_back()
            .map_or(Coverage::Skipped, |(_, coverage)| *coverage)
    }
}

#[derive(Clone, Copy, Debug)]
struct Links {
    before: usize,
    after: usize,
}

#[derive(Clone, Debug)]
pub struct Board {
    starts: Vec<Bytes>,
    coverages: Vec<Coverage>,
    links: Vec<Links>,
    counts: Vec<usize>,
    size: usize,
}

impl From<Shards> for Board {
    fn from(shards: Shards) -> Self {
        let mut coalesced: Vec<(Bytes, Coverage)> = Vec::with_capacity(shards.starts.len());
        shards.starts.into_iter().for_each(|(start, coverage)| {
            if coalesced.last().is_none_or(|(_, last)| *last != coverage) {
                coalesced.push((start, coverage));
            }
        });
        let (starts, coverages): (Vec<_>, Vec<_>) = coalesced.into_iter().unzip();
        let size = starts.len();
        Self {
            links: (0..size)
                .map(|index| Links {
                    before: index.wrapping_sub(1),
                    after: index + 1,
                })
                .collect(),
            counts: (1..=size).map(|node| node & node.wrapping_neg()).collect(),
            starts,
            coverages,
            size,
        }
    }
}

impl Board {
    pub fn size(&self) -> usize {
        self.size
    }

    pub fn is_coalesced(&self) -> bool {
        self.coverages.windows(2).all(|pair| pair[0] != pair[1])
    }

    pub fn take_from(&mut self, place: usize) -> Result<Option<KeyRange>, Fault> {
        let mut index = self.find(place);
        while self
            .coverages
            .get(index)
            .is_some_and(|coverage| !matches!(coverage, Coverage::Pending(_)))
        {
            index = self.links[index].after;
        }
        match self.coverages.get(index) {
            None => Ok(None),
            Some(_) => {
                let end = self
                    .starts
                    .get(self.links[index].after)
                    .cloned()
                    .unwrap_or(Bytes::from_static(LAST));
                let range =
                    KeyRange::new(self.starts[index].clone(), end).map_err(Fault::genuine)?;
                self.coverages[index] = Coverage::Done;
                let Links { before, after } = self.links[index];
                self.merge(after);
                if self.coverages.get(before) == Some(&Coverage::Done) {
                    self.remove(index);
                }
                Ok(Some(range))
            }
        }
    }

    fn merge(&mut self, index: usize) {
        if self.coverages.get(index) == Some(&Coverage::Done) {
            self.remove(index);
        }
    }

    fn find(&self, place: usize) -> usize {
        let widest = self.counts.len().next_power_of_two();
        let steps =
            std::iter::successors(Some(widest), |step| Some(step / 2).filter(|half| *half > 0));
        steps
            .fold((0, place), |(node, left), step| {
                match self.counts.get(node + step - 1) {
                    Some(count) if *count <= left => (node + step, left - count),
                    _ => (node, left),
                }
            })
            .0
    }

    fn remove(&mut self, index: usize) {
        let Links { before, after } = self.links[index];
        if let Some(links) = self.links.get_mut(before) {
            links.after = after;
        }
        if let Some(links) = self.links.get_mut(after) {
            links.before = before;
        }
        self.size -= 1;
        let length = self.counts.len();
        std::iter::successors(Some(index + 1), |node| {
            Some(node + (node & node.wrapping_neg()))
        })
        .take_while(|node| *node <= length)
        .for_each(|node| self.counts[node - 1] -= 1);
    }
}
