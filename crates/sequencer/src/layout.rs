use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    range_map::{RangeMap, Segment},
};
use crustacean_resolver::split::Edge;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ResolverId(pub usize);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Move {
    pub range: KeyRange,
    pub to: ResolverId,
}

#[derive(Clone, Copy, Debug)]
pub struct Route {
    pub from: ResolverId,
    pub to: ResolverId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    pub range: KeyRange,
    pub edge: Edge,
}

impl Candidate {
    pub fn cut_at(&self, key: Bytes) -> Result<KeyRange, ErrorCode> {
        match self.edge {
            Edge::Front => KeyRange::new(self.range.begin().clone(), key),
            Edge::Back => KeyRange::new(key, self.range.end().clone()),
        }
    }
}

type Shard = Segment<ResolverId>;

struct Search<'a> {
    route: Route,
    moved: &'a [Move],
}

impl Search<'_> {
    fn offers(&self, shard: &Shard) -> bool {
        shard.value == self.route.from
            && !self
                .moved
                .iter()
                .any(|earlier| earlier.to == self.route.to && earlier.range == shard.range)
    }

    fn at_border(
        &self,
        before: &Shard,
        after: &Shard,
        welcome: impl Fn(ResolverId) -> bool,
    ) -> Option<Candidate> {
        let front = || {
            (welcome(before.value) && self.offers(after)).then(|| Candidate {
                range: after.range.clone(),
                edge: Edge::Front,
            })
        };
        let back = || {
            (welcome(after.value) && self.offers(before)).then(|| Candidate {
                range: before.range.clone(),
                edge: Edge::Back,
            })
        };
        front().or_else(back)
    }
}

pub struct Layout {
    keys: KeyRange,
    owners: RangeMap<ResolverId, ()>,
}

impl Layout {
    pub fn new(keys: KeyRange) -> Self {
        Self {
            keys,
            owners: RangeMap::default(),
        }
    }

    pub fn shards(&self) -> impl Iterator<Item = Shard> + '_ {
        self.owners.segments(&self.keys)
    }

    pub fn apply(&mut self, change: &Move) {
        self.owners = self.owners.assign(&change.range, change.to);
    }

    pub fn candidate(&self, route: Route, moved: &[Move]) -> Option<Candidate> {
        let search = Search { route, moved };
        let shards: Vec<Shard> = self.shards().collect();
        let at_borders = |welcome: &dyn Fn(ResolverId) -> bool| {
            shards
                .windows(2)
                .find_map(|pair| search.at_border(&pair[0], &pair[1], welcome))
        };
        at_borders(&|neighbour| neighbour == route.to)
            .or_else(|| {
                let bordering = neighbours(&shards, route.to);
                at_borders(&|neighbour| !bordering.contains(&neighbour))
            })
            .or_else(|| {
                shards
                    .iter()
                    .find(|shard| search.offers(shard))
                    .map(|shard| Candidate {
                        range: shard.range.clone(),
                        edge: Edge::Front,
                    })
            })
    }
}

fn neighbours(shards: &[Shard], of: ResolverId) -> BTreeSet<ResolverId> {
    shards
        .windows(2)
        .flat_map(|pair| {
            [
                (pair[0].value, pair[1].value),
                (pair[1].value, pair[0].value),
            ]
        })
        .filter(|(shard, _)| *shard == of)
        .map(|(_, neighbour)| neighbour)
        .collect()
}
