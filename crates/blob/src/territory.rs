use bytes::Bytes;
use crustacean_core::key::KeyRange;

use crate::tiling::Tiling;

pub const USER_KEYS_END: Bytes = Bytes::from_static(b"\xff");

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Outside,
    Blobbed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listing {
    pub begin: Bytes,
    pub standing: Standing,
}

impl Listing {
    fn outside(begin: Bytes) -> Self {
        Self {
            begin,
            standing: Standing::Outside,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Change {
    pub added: Vec<KeyRange>,
    pub removed: Vec<KeyRange>,
}

impl Change {
    fn then(mut self, later: Self) -> Self {
        self.added.extend(later.added);
        self.removed.extend(later.removed);
        self
    }
}

#[derive(Clone, Debug)]
pub struct Territory(Tiling<Standing>);

impl Default for Territory {
    fn default() -> Self {
        Self(Tiling::new(Standing::Outside, USER_KEYS_END))
    }
}

impl Territory {
    pub fn settle(&mut self, range: &KeyRange, standing: Standing) -> Change {
        let differing = self
            .0
            .touching(range)
            .filter(|tile| *tile.value != standing)
            .map(|tile| tile.range.since(range.begin()).until(range.end()))
            .collect();
        self.0.lay(range, standing);
        match standing {
            Standing::Blobbed => Change {
                added: differing,
                removed: Vec::new(),
            },
            Standing::Outside => Change {
                added: Vec::new(),
                removed: differing,
            },
        }
    }

    pub fn replace(&mut self, listings: &[Listing]) -> Change {
        let everywhere = KeyRange::until_key(USER_KEYS_END);
        let listed = listings.split_last().map_or(listings, |(_, listed)| listed);
        let closing = listings
            .last()
            .map(|last| Listing::outside(last.begin.clone()));
        let openings: Vec<Listing> = std::iter::once(Listing::outside(Bytes::new()))
            .chain(listed.iter().cloned())
            .chain(closing)
            .chain([Listing::outside(USER_KEYS_END)])
            .collect();
        let change = openings
            .windows(2)
            .map(|ends| {
                let range = everywhere.since(&ends[0].begin).until(&ends[1].begin);
                (range, ends[0].standing)
            })
            .filter(|(range, _)| !range.is_empty())
            .map(|(range, standing)| self.settle(&range, standing))
            .fold(Change::default(), Change::then);
        self.0.unify();
        change
    }

    pub fn note(&mut self, range: &KeyRange, standing: Standing) {
        self.0.lay(range, standing);
    }

    pub fn within(&self, range: &KeyRange) -> Vec<KeyRange> {
        self.0
            .touching(range)
            .filter(|tile| *tile.value == Standing::Blobbed)
            .map(|tile| tile.range.since(range.begin()).until(range.end()))
            .collect()
    }

    pub fn segments(&self) -> Vec<Listing> {
        self.0
            .all()
            .map(|tile| Listing {
                begin: tile.range.begin().clone(),
                standing: *tile.value,
            })
            .collect()
    }
}
