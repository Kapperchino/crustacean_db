use bytes::Bytes;
use crustacean_core::{
    key::{KeyRange, successor},
    selector::{Anchor, KeySelector},
};
use crustacean_storage::table::{Extent, Order};

use crate::scan::Stored;

const LAST_KEY: &[u8] = b"\xff\xff";
const MOST_ROWS: usize = i32::MAX as usize;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Attempt {
    First,
    Pair,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EqualKey {
    Counts,
    IsSkipped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Room {
    Unlimited,
    Limited,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Landing {
    At(usize),
    Beyond { offset: i32, from: Bytes },
    ReadAgain,
}

#[derive(Clone, Debug)]
pub struct Seek {
    sought: Bytes,
    order: Order,
    equal_key: EqualKey,
    distance: usize,
    room: Room,
    attempt: Attempt,
    within: KeyRange,
    range: KeyRange,
}

fn just_after(key: &Bytes) -> Bytes {
    match key.as_ref() {
        LAST_KEY => key.clone(),
        key => successor(key),
    }
}

impl Seek {
    pub fn new(selector: KeySelector, within: KeyRange) -> Self {
        let KeySelector {
            key: sought,
            anchor,
            offset,
        } = selector;
        let order = match offset > 0 {
            true => Order::Ascending,
            false => Order::Descending,
        };
        let range = match order {
            Order::Ascending => KeyRange::new(sought.clone(), within.end().clone()),
            Order::Descending => KeyRange::new(within.begin().clone(), just_after(&sought)),
        };
        Self {
            equal_key: match (order, anchor) {
                (Order::Ascending, Anchor::AfterKey) | (Order::Descending, Anchor::BeforeKey) => {
                    EqualKey::IsSkipped
                }
                (Order::Ascending, Anchor::BeforeKey) | (Order::Descending, Anchor::AfterKey) => {
                    EqualKey::Counts
                }
            },
            distance: match order {
                Order::Ascending => offset.unsigned_abs() as usize,
                Order::Descending => offset.unsigned_abs() as usize + 1,
            },
            room: match offset {
                0 | 1 => Room::Unlimited,
                _ => Room::Limited,
            },
            attempt: Attempt::First,
            range: range.expect("the selector starts inside the range"),
            sought,
            order,
            within,
        }
    }

    pub fn range(&self) -> &KeyRange {
        &self.range
    }

    pub fn order(&self) -> Order {
        self.order
    }

    pub fn room(&self) -> Room {
        self.room
    }

    pub fn rows(&self) -> usize {
        match self.attempt {
            Attempt::First => self.whole().min(MOST_ROWS),
            Attempt::Pair => 2,
        }
    }

    fn whole(&self) -> usize {
        match self.equal_key {
            EqualKey::IsSkipped => self.distance + 1,
            EqualKey::Counts => self.distance,
        }
    }

    pub fn settle(&mut self, rows: &[impl Stored], extent: Extent) -> Landing {
        let cut_short = extent == Extent::Limited && rows.len() != self.whole();
        match (cut_short, self.order, self.attempt, rows.len()) {
            (true, Order::Descending, Attempt::First, 1) => {
                self.attempt = Attempt::Pair;
                self.room = Room::Unlimited;
                Landing::ReadAgain
            }
            _ => self.land(rows, rows.last().filter(|_| cut_short)),
        }
    }

    fn land<R: Stored>(&self, rows: &[R], resume: Option<&R>) -> Landing {
        let starts_at_sought = rows.first().is_some_and(|row| row.key() == self.sought);
        let index = match (self.equal_key, starts_at_sought) {
            (EqualKey::IsSkipped, true) => self.distance,
            _ => self.distance - 1,
        };
        match index.checked_sub(rows.len()) {
            None => Landing::At(index),
            Some(missing) => self.beyond((missing + 1).min(MOST_ROWS) as i32, resume),
        }
    }

    fn beyond(&self, missing: i32, resume: Option<&impl Stored>) -> Landing {
        let resume = resume.map(|row| Bytes::copy_from_slice(row.key()));
        assert!(
            resume.as_ref() != Some(&self.sought) || self.order == Order::Ascending,
            "every read makes progress"
        );
        match self.order {
            Order::Ascending => Landing::Beyond {
                offset: missing,
                from: resume.map_or(self.within.end().clone(), |key| just_after(&key)),
            },
            Order::Descending => Landing::Beyond {
                offset: -missing,
                from: resume.unwrap_or(self.within.begin().clone()),
            },
        }
    }
}
