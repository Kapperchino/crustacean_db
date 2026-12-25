use std::{
    collections::BTreeMap,
    ops::Bound::{Excluded, Included, Unbounded},
};

use bytes::Bytes;
use crustacean_core::key::KeyRange;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tile<'a, V> {
    pub range: KeyRange,
    pub value: &'a V,
}

#[derive(Clone, Debug)]
pub struct Tiling<V> {
    tiles: BTreeMap<Bytes, V>,
    end: Bytes,
}

impl<V: Clone> Tiling<V> {
    pub fn new(value: V, end: Bytes) -> Self {
        Self {
            tiles: BTreeMap::from([(Bytes::new(), value)]),
            end,
        }
    }

    pub fn count(&self) -> usize {
        self.tiles.len()
    }

    pub fn nth(&self, index: usize) -> Option<Tile<'_, V>> {
        self.tiles
            .iter()
            .nth(index)
            .map(|(begin, value)| self.tile(begin, value))
    }

    pub fn at(&self, key: &Bytes) -> Tile<'_, V> {
        let (begin, value) = self
            .tiles
            .range::<Bytes, _>((Unbounded, Included(key)))
            .next_back()
            .expect("tiles cover every key");
        self.tile(begin, value)
    }

    pub fn exactly(&self, range: &KeyRange) -> Option<&V> {
        let tile = self.at(range.begin());
        (tile.range == *range).then_some(tile.value)
    }

    pub fn all(&self) -> impl Iterator<Item = Tile<'_, V>> {
        self.tiles
            .iter()
            .map(|(begin, value)| self.tile(begin, value))
    }

    pub fn touching(&self, range: &KeyRange) -> impl Iterator<Item = Tile<'_, V>> {
        let begin = self.at(range.begin()).range.begin().clone();
        let end = range.end().clone().max(begin.clone());
        self.tiles
            .range((Included(begin), Excluded(end)))
            .map(|(begin, value)| self.tile(begin, value))
    }

    pub fn lay(&mut self, range: &KeyRange, value: V) {
        if !range.is_empty() {
            if *range.end() < self.end {
                let following = self.at(range.end()).value.clone();
                self.tiles.entry(range.end().clone()).or_insert(following);
            }
            let covered: Vec<Bytes> = self
                .tiles
                .range::<Bytes, _>(range.begin()..range.end())
                .map(|(begin, _)| begin.clone())
                .collect();
            covered.iter().for_each(|begin| {
                self.tiles.remove(begin);
            });
            self.tiles.insert(range.begin().clone(), value);
        }
    }

    fn tile<'a>(&'a self, begin: &Bytes, value: &'a V) -> Tile<'a, V> {
        let end = self
            .tiles
            .range::<Bytes, _>((Excluded(begin), Unbounded))
            .next()
            .map_or(&self.end, |(next, _)| next);
        Tile {
            range: KeyRange::new(begin.clone(), end.clone()).expect("tiles are ordered"),
            value,
        }
    }
}

impl<V: Clone + PartialEq> Tiling<V> {
    pub fn unify(&mut self) {
        let doubled: Vec<Bytes> = self
            .tiles
            .iter()
            .zip(self.tiles.iter().skip(1))
            .filter(|((_, value), (_, next))| value == next)
            .map(|(_, (begin, _))| begin.clone())
            .collect();
        doubled.iter().for_each(|begin| {
            self.tiles.remove(begin);
        });
    }
}
