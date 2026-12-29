use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::{
    key::{KeyRange, successor},
    protocol::Direction,
    store::Snapshot,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Anchor {
    BeforeKey,
    AfterKey,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeySelector {
    pub key: Bytes,
    pub anchor: Anchor,
    pub offset: i32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Position {
    BeforeFirst,
    At(Bytes),
    AfterLast,
}

impl KeySelector {
    pub fn first_at_or_after(key: Bytes) -> Self {
        Self {
            key,
            anchor: Anchor::BeforeKey,
            offset: 1,
        }
    }

    pub fn first_after(key: Bytes) -> Self {
        Self {
            key,
            anchor: Anchor::AfterKey,
            offset: 1,
        }
    }

    pub fn is_exact(&self) -> bool {
        self.anchor == Anchor::BeforeKey && self.offset == 1
    }

    pub fn goes_backward(&self) -> bool {
        self.anchor == Anchor::BeforeKey && self.offset <= 0
    }

    pub fn starts_within(&self, range: &KeyRange) -> bool {
        self.key >= *range.begin()
            && match self.goes_backward() {
                true => self.key <= *range.end(),
                false => self.key < *range.end(),
            }
    }

    pub fn last_before(key: Bytes) -> Self {
        Self {
            key,
            anchor: Anchor::BeforeKey,
            offset: 0,
        }
    }

    pub fn last_at_or_before(key: Bytes) -> Self {
        Self {
            key,
            anchor: Anchor::AfterKey,
            offset: 0,
        }
    }

    pub fn reaches(&self, other: &Self) -> bool {
        self.offset >= other.offset && self.key >= other.key
    }

    pub fn rows_past_key(&self, direction: Direction) -> Option<usize> {
        let rows = match direction {
            Direction::Forward => i64::from(self.offset) - 1,
            Direction::Reverse => 1 - i64::from(self.offset),
        };
        usize::try_from(rows).ok()
    }

    pub fn normalized(self) -> Self {
        match self.anchor {
            Anchor::BeforeKey => self,
            Anchor::AfterKey => Self {
                key: successor(&self.key),
                anchor: Anchor::BeforeKey,
                offset: self.offset,
            },
        }
    }

    pub fn resolve(&self, snapshot: &Snapshot) -> Position {
        let preceding = match self.anchor {
            Anchor::BeforeKey => snapshot.rank(&self.key),
            Anchor::AfterKey => snapshot.rank(&successor(&self.key)),
        };
        preceding
            .checked_add_signed(self.offset as isize)
            .and_then(|position| position.checked_sub(1))
            .map_or(Position::BeforeFirst, |index| {
                snapshot
                    .nth(index)
                    .map_or(Position::AfterLast, |entry| Position::At(entry.key.clone()))
            })
    }
}
