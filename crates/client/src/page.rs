use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    protocol::{Continuation, Direction, Row},
    selector::{KeySelector, Position},
    store::Snapshot,
};

use crate::{
    attempt::Isolation,
    scan::{Limits, Page},
};

#[derive(Clone, Debug)]
pub struct PageRequest {
    pub begin: KeySelector,
    pub end: KeySelector,
    pub direction: Direction,
    pub limits: Limits,
    pub isolation: Isolation,
}

impl PageRequest {
    pub fn normalized(self) -> Option<Self> {
        let request = Self {
            begin: self.begin.normalized(),
            end: self.end.normalized(),
            ..self
        };
        (!request.begin.reaches(&request.end)).then_some(request)
    }

    pub fn highest(&self) -> &Bytes {
        (&self.begin.key).max(&self.end.key)
    }

    pub fn near(&self) -> &KeySelector {
        match self.direction {
            Direction::Forward => &self.begin,
            Direction::Reverse => &self.end,
        }
    }

    pub fn far(&self) -> &KeySelector {
        match self.direction {
            Direction::Forward => &self.end,
            Direction::Reverse => &self.begin,
        }
    }

    pub fn dependency(&self, page: &Page, extremes: Vec<Bytes>) -> KeyRange {
        let far = match (
            page.continuation,
            self.far().rows_past_key(self.direction),
            self.begin.key < self.end.key,
        ) {
            (Continuation::More, Some(_), true) => None,
            _ => Some(self.far().key.clone()),
        };
        let rows = [page.rows.first(), page.rows.last()]
            .into_iter()
            .flatten()
            .flat_map(|row| [row.key.clone(), successor(&row.key)]);
        KeyRange::covering(
            self.near().key.clone(),
            far.into_iter().chain(rows).chain(extremes),
        )
    }

    pub fn window(&self) -> Result<Option<KeyRange>, ErrorCode> {
        match (self.begin.offset, self.end.offset) {
            (1, 1) => KeyRange::new(self.begin.key.clone(), self.end.key.clone()).map(Some),
            _ => Ok(None),
        }
    }

    pub fn select(&self, rows: &Snapshot) -> Page {
        let locate = |selector: &KeySelector| match selector.resolve(rows) {
            Position::BeforeFirst => 0,
            Position::At(key) => rows.rank(&key),
            Position::AfterLast => rows.len(),
        };
        let (first, last) = (locate(&self.begin), locate(&self.end));
        let ordered: Vec<usize> = match self.direction {
            Direction::Forward => (first..last).collect(),
            Direction::Reverse => (first..last).rev().collect(),
        };
        Page {
            continuation: match ordered.len() > self.limits.rows {
                true => Continuation::More,
                false => Continuation::Exhausted,
            },
            rows: ordered
                .into_iter()
                .take(self.limits.rows)
                .filter_map(|index| rows.nth(index))
                .map(Row::from)
                .collect(),
        }
    }
}
