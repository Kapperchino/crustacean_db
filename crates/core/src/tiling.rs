use crate::{
    balanced::{Balanced, Position},
    key::KeyRange,
};
use bytes::Bytes;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tile<'a, V> {
    pub range: KeyRange,
    pub value: &'a V,
}

#[derive(Clone, Debug)]
pub struct Tiling<V> {
    tiles: Balanced<V>,
    end: Bytes,
}

impl<V: Clone> Tiling<V> {
    pub fn new(value: V, end: Bytes) -> Self {
        let mut tiles = Balanced::default();
        tiles.insert(Bytes::new(), value.clone());
        tiles.insert(end.clone(), value);
        Self { tiles, end }
    }

    pub fn count(&self) -> usize {
        self.all().count()
    }

    pub fn nth(&self, index: usize) -> Option<Tile<'_, V>> {
        self.all().nth(index)
    }

    pub fn at(&self, key: &Bytes) -> Tile<'_, V> {
        let begin = self.tiles.last_until(key).map(|entry| entry.key);
        begin
            .and_then(|begin| self.since(begin).next())
            .or_else(|| self.all().last())
            .expect("tiles cover every key")
    }

    pub fn before(&self, key: &Bytes) -> Tile<'_, V> {
        let begin = self.tiles.last_before(key).map(|entry| entry.key);
        begin
            .and_then(|begin| self.since(begin).next())
            .or_else(|| self.all().next())
            .expect("tiles cover every key")
    }

    pub fn exactly(&self, range: &KeyRange) -> Option<&V> {
        let tile = self.at(range.begin());
        (tile.range == *range).then_some(tile.value)
    }

    pub fn all(&self) -> impl Iterator<Item = Tile<'_, V>> {
        self.since(&Bytes::new())
    }

    pub fn touching(&self, range: &KeyRange) -> impl Iterator<Item = Tile<'_, V>> {
        let end = range.end().clone();
        self.since(self.at(range.begin()).range.begin())
            .take_while(move |tile| *tile.range.begin() < end)
    }

    pub fn lay(&mut self, range: &KeyRange, value: V) {
        drop(self.replace(range, value));
    }

    pub fn replace(&mut self, range: &KeyRange, value: V) -> Vec<V> {
        let range = range.until(&self.end);
        match range.is_empty() {
            true => Vec::new(),
            false => {
                let following = self.at(range.end());
                if *range.end() < self.end && following.range.begin() != range.end() {
                    let following = following.value.clone();
                    self.tiles.insert(range.end().clone(), following);
                }
                let replaced =
                    self.tiles
                        .carve(|key| match (key < range.begin(), key < range.end()) {
                            (true, _) => Position::Before,
                            (false, true) => Position::Within,
                            (false, false) => Position::After,
                        });
                self.tiles.insert(range.begin().clone(), value);
                replaced
            }
        }
    }

    pub fn amend(&mut self, begin: &Bytes, value: V) -> Option<V> {
        let tile = self.tiles.at_mut(begin);
        tile.map(|tile| std::mem::replace(tile, value))
    }

    pub fn vacate(mut self) -> Vec<V> {
        self.tiles.fell()
    }

    fn since<'a>(&'a self, key: &Bytes) -> impl Iterator<Item = Tile<'a, V>> + use<'a, V> {
        let tiles = self.tiles.since(key);
        let following = tiles.clone().skip(1);
        tiles.zip(following).map(|(tile, following)| Tile {
            range: KeyRange::new(tile.key.clone(), following.key.clone())
                .expect("tiles are ordered"),
            value: tile.value,
        })
    }
}

impl<V: Clone + PartialEq> Tiling<V> {
    pub fn unify(&mut self) {
        let doubled: Vec<Bytes> = self
            .all()
            .zip(self.all().skip(1))
            .filter(|(tile, next)| tile.value == next.value)
            .map(|(_, next)| next.range.begin().clone())
            .collect();
        doubled.iter().for_each(|begin| {
            self.tiles.remove(begin);
        });
    }
}
