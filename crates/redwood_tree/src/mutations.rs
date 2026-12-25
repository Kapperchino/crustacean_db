use std::{
    collections::BTreeMap,
    ops::{Bound, Range},
};

use crate::{DB_BEGIN, DB_END};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Edit {
    Keep,
    Clear,
    Set(Box<[u8]>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Following {
    Keep,
    Clear,
}

#[derive(Debug)]
struct Change {
    edit: Edit,
    following: Following,
}

impl Change {
    const CLEARED: Self = Self {
        edit: Edit::Clear,
        following: Following::Clear,
    };

    const NONE: Self = Self {
        edit: Edit::Keep,
        following: Following::Keep,
    };

    fn within(surroundings: Following) -> Self {
        match surroundings {
            Following::Keep => Self::NONE,
            Following::Clear => Self::CLEARED,
        }
    }
}

#[derive(Debug)]
pub struct MutationBuffer {
    changes: BTreeMap<Box<[u8]>, Change>,
    count: usize,
}

impl Default for MutationBuffer {
    fn default() -> Self {
        let end = Change {
            edit: Edit::Clear,
            following: Following::Keep,
        };
        Self {
            changes: BTreeMap::from([(DB_BEGIN.into(), Change::NONE), (DB_END.into(), end)]),
            count: 0,
        }
    }
}

impl MutationBuffer {
    pub fn count(&self) -> usize {
        self.count
    }

    pub fn set(&mut self, key: &[u8], value: &[u8]) {
        self.count += 1;
        self.boundary(key).edit = Edit::Set(value.into());
    }

    pub fn clear_key(&mut self, key: &[u8]) {
        self.count += 1;
        self.boundary(key).edit = Edit::Clear;
    }

    pub fn clear(&mut self, range: Range<&[u8]>) {
        self.count += 1;
        self.boundary(range.start);
        self.boundary(range.end);
        *self.boundary(range.start) = Change::CLEARED;
        let limit = |key: &[u8]| Bound::Excluded(Box::from(key));
        let covered = (limit(range.start), limit(range.end));
        self.changes.extract_if(covered, |_, _| true).for_each(drop);
    }

    fn boundary(&mut self, key: &[u8]) -> &mut Change {
        let surroundings = self
            .changes
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(key)))
            .next_back()
            .map_or(Following::Keep, |(_, change)| change.following);
        self.changes
            .entry(key.into())
            .or_insert_with(|| Change::within(surroundings))
    }

    pub fn into_sorted(self) -> Mutations {
        Mutations(
            self.changes
                .into_iter()
                .map(|(key, change)| Mutation {
                    key,
                    edit: change.edit,
                    following: change.following,
                })
                .collect(),
        )
    }
}

#[derive(Debug)]
pub struct Mutation {
    pub key: Box<[u8]>,
    pub edit: Edit,
    pub following: Following,
}

impl Mutation {
    fn coverage_from(&self, lower: &[u8]) -> Coverage {
        match (self.following, &self.edit, *self.key == *lower) {
            (Following::Clear, Edit::Clear, _) | (Following::Clear, _, false) => Coverage::Cleared,
            (Following::Keep, Edit::Keep, _) | (Following::Keep, _, false) => Coverage::Unchanged,
            _ => Coverage::Mixed,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Coverage {
    Unchanged,
    Cleared,
    Mixed,
}

#[derive(Debug)]
pub struct Mutations(Vec<Mutation>);

impl Mutations {
    pub fn at(&self, index: usize) -> &Mutation {
        &self.0[index]
    }

    pub fn first_at_least(&self, key: &[u8]) -> usize {
        self.0.partition_point(|mutation| *mutation.key < *key)
    }

    pub fn last_at_most(&self, key: &[u8]) -> usize {
        self.0.partition_point(|mutation| *mutation.key <= *key) - 1
    }

    pub fn affecting(&self, lower: &[u8], upper: &[u8]) -> Range<usize> {
        self.last_at_most(lower)..self.first_at_least(upper)
    }

    pub fn coverage(&self, affecting: &Range<usize>, lower: &[u8]) -> Coverage {
        match &self.0[affecting.clone()] {
            [only] => only.coverage_from(lower),
            _ => Coverage::Mixed,
        }
    }
}
