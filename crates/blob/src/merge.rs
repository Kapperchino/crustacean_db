use std::{
    cmp::Reverse,
    collections::{BTreeSet, BinaryHeap, binary_heap::PeekMut},
};

use crate::{
    boundary::{Action, Gap, Step},
    snapshot::Row,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stream<'a> {
    pub opening: Gap,
    pub steps: Vec<Step<'a>>,
}

impl<'a> Stream<'a> {
    pub fn condensed(opening: Gap, steps: impl Iterator<Item = Step<'a>>) -> Self {
        let steps = steps
            .scan(opening, |previous, step| {
                let repeats = step.action.is_none() && step.gap == *previous;
                *previous = step.gap;
                Some((!repeats).then_some(step))
            })
            .flatten()
            .collect();
        Self { opening, steps }
    }

    pub fn is_blank(&self) -> bool {
        self.steps.is_empty() && self.opening == Gap::Kept
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Bottom {
    Snapshot,
    Deltas,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tally {
    pub cleared: usize,
    pub inserted: usize,
    pub updated: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Merged<'a> {
    pub rows: Vec<Row<'a>>,
    pub tally: Tally,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Head<'a> {
    key: Reverse<&'a [u8]>,
    stream: usize,
    index: usize,
}

struct Arrival<'a> {
    stream: usize,
    step: Step<'a>,
}

struct Merger<'s, 'a> {
    streams: &'s [Stream<'a>],
    bottom: Bottom,
    heads: BinaryHeap<Head<'a>>,
    clearing: BTreeSet<usize>,
    arrivals: Vec<Arrival<'a>>,
    merged: Merged<'a>,
}

pub fn merge<'a>(streams: &[Stream<'a>], bottom: Bottom) -> Merged<'a> {
    let heads = streams
        .iter()
        .enumerate()
        .filter_map(|(stream, contents)| {
            contents.steps.first().map(|step| Head {
                key: Reverse(step.key),
                stream,
                index: 0,
            })
        })
        .collect();
    let clearing = streams
        .iter()
        .enumerate()
        .filter(|(_, contents)| contents.opening == Gap::Cleared)
        .map(|(stream, _)| stream)
        .collect();
    let mut merger = Merger {
        streams,
        bottom,
        heads,
        clearing,
        arrivals: Vec::with_capacity(streams.len()),
        merged: Merged::default(),
    };
    while let Some(Reverse(key)) = merger.heads.peek().map(|head| head.key) {
        merger.arrive(key);
        merger.settle(key);
    }
    merger.merged
}

impl<'a> Merger<'_, 'a> {
    fn arrive(&mut self, key: &'a [u8]) {
        self.arrivals.clear();
        while let Some(mut head) = self.heads.peek_mut().filter(|head| head.key.0 == key) {
            let steps = &self.streams[head.stream].steps;
            self.arrivals.push(Arrival {
                stream: head.stream,
                step: steps[head.index],
            });
            match steps.get(head.index + 1) {
                Some(next) => {
                    head.key = Reverse(next.key);
                    head.index += 1;
                }
                None => {
                    PeekMut::pop(head);
                }
            }
        }
    }

    fn settle(&mut self, key: &'a [u8]) {
        self.arrivals.iter().for_each(|arrival| {
            self.clearing.remove(&arrival.stream);
        });
        let over_snapshot = self.bottom == Bottom::Snapshot
            && self.arrivals.last().is_some_and(|it| it.stream == 0);
        let latest = self
            .arrivals
            .iter()
            .find_map(|arrival| arrival.step.action.map(|action| (arrival.stream, action)));
        let clearing = self.clearing.last().copied();
        match latest {
            Some((stream, Action::Set(value))) if clearing < Some(stream) => {
                self.merged.rows.push(Row { key, value });
                let tally = &mut self.merged.tally;
                tally.inserted += usize::from(!over_snapshot);
                tally.updated += usize::from(over_snapshot && stream > 0);
            }
            Some(_) => self.merged.tally.cleared += usize::from(over_snapshot),
            None => {}
        }
        let cleared = self
            .arrivals
            .iter()
            .filter(|arrival| arrival.step.gap == Gap::Cleared)
            .map(|arrival| arrival.stream);
        self.clearing.extend(cleared);
    }
}
