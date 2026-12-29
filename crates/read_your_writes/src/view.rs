use std::cmp::Ordering;

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    protocol::{Direction, Row},
};
use crustacean_runtime::fault::Fault;

use crate::{
    edge::Edge,
    known::{self, Fact, Known, Rows},
    written::{self, Access, Segment, Written},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sight {
    Guarded,
    Unguarded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Unknown,
    Empty,
    Value,
}

pub struct Foresight {
    written: written::Cursor,
    sight: Sight,
}

impl Foresight {
    pub fn at(self, known: &Known, key: &Bytes) -> Result<View, Fault> {
        View::over(known, self.written, self.sight, key)
    }
}

#[derive(Clone)]
pub struct View {
    known: known::Cursor,
    written: written::Cursor,
    begin: Ordering,
    end: Ordering,
    sight: Sight,
}

impl View {
    pub fn new(known: &Known, written: &Written, sight: Sight, key: &Bytes) -> Result<Self, Fault> {
        Self::over(known, written.cursor(key)?, sight, key)
    }

    fn over(
        known: &Known,
        written: written::Cursor,
        sight: Sight,
        key: &Bytes,
    ) -> Result<Self, Fault> {
        let view = Self {
            known: known.cursor(key)?,
            written,
            begin: Ordering::Equal,
            end: Ordering::Equal,
            sight,
        };
        view.compared()
    }

    fn compared(self) -> Result<Self, Fault> {
        Ok(Self {
            begin: self.known.begin()?.cmp(&self.written.begin()),
            end: self.known.end().cmp(&self.written.end()),
            ..self
        })
    }

    pub fn seek(&mut self, known: &Known, key: &Bytes) -> Result<(), Fault> {
        self.known = known.cursor(key)?;
        self.written.seek(key)?;
        *self = self.clone().compared()?;
        Ok(())
    }

    pub fn is_unreadable(&self) -> bool {
        self.written.access() == Access::Unreadable
    }

    pub fn depends(&self) -> bool {
        self.written.segment() == Segment::Dependent
    }

    pub fn kind(&self) -> Result<Kind, Fault> {
        match (self.written.access(), self.sight) {
            (Access::Unreadable, Sight::Guarded) => {
                Err(Fault::genuine(ErrorCode::ACCESSED_UNREADABLE))
            }
            _ => Ok(match (self.written.segment(), self.known.fact()) {
                (Segment::Untouched | Segment::Dependent, Fact::Unknown) => Kind::Unknown,
                (Segment::Untouched, Fact::Empty) | (Segment::Cleared, _) => Kind::Empty,
                (Segment::Untouched, Fact::Row)
                | (Segment::Independent, _)
                | (Segment::Dependent, Fact::Empty | Fact::Row) => Kind::Value,
            }),
        }
    }

    pub fn readable(&self) -> Result<Option<Kind>, Fault> {
        match self.is_unreadable() {
            true => Ok(None),
            false => self.kind().map(Some),
        }
    }

    pub fn is_settled(&self) -> Result<bool, Fault> {
        let kind = self.readable()?;
        Ok(matches!(kind, Some(Kind::Empty | Kind::Value)))
    }

    pub fn begin(&self) -> Result<Edge, Fault> {
        match self.begin {
            Ordering::Less | Ordering::Equal => Ok(self.written.begin()),
            Ordering::Greater => self.known.begin(),
        }
    }

    pub fn end(&self) -> Edge {
        match self.end {
            Ordering::Less | Ordering::Equal => self.known.end(),
            Ordering::Greater => self.written.end(),
        }
    }

    pub fn advance(&mut self) -> Result<(), Fault> {
        if self.end.is_le() {
            self.known.advance()?;
        }
        if self.end.is_ge() {
            self.written.advance()?;
        }
        self.begin = self.end.reverse();
        self.end = self.known.end().cmp(&self.written.end());
        Ok(())
    }

    pub fn retreat(&mut self) -> Result<(), Fault> {
        if self.begin.is_ge() {
            self.known.retreat()?;
        }
        if self.begin.is_le() {
            self.written.retreat()?;
        }
        self.end = self.begin.reverse();
        self.begin = self.known.begin()?.cmp(&self.written.begin());
        Ok(())
    }

    pub fn is_at(&self, other: &Self) -> bool {
        self.known.is_at(&other.known) && self.written.is_at(&other.written)
    }

    pub fn written(&self) -> &written::Cursor {
        &self.written
    }

    pub fn written_mut(&mut self) -> &mut written::Cursor {
        &mut self.written
    }

    pub fn without_snapshot(self) -> Foresight {
        Foresight {
            written: self.written,
            sight: self.sight,
        }
    }

    pub fn value(&self) -> Result<Option<Bytes>, Fault> {
        match self.kind()? {
            Kind::Unknown | Kind::Empty => Ok(None),
            Kind::Value => {
                let row = self.known.row().map(|row| &self.known.rows()[row].value);
                self.written.changes().map_or_else(
                    || Ok(row.cloned()),
                    |changes| {
                        let base = row.filter(|_| !self.written.is_settled());
                        changes.resolve(base)
                    },
                )
            }
        }
    }

    pub fn take_run(&mut self, direction: Direction, limit: &Bytes) -> Result<Rows, Fault> {
        let first = self.known.row();
        match (self.written.segment(), first) {
            (Segment::Untouched, Some(first)) => {
                match direction {
                    Direction::Forward => {
                        let limit = self.written.end().min(limit.into());
                        self.known.pass_rows(&limit);
                    }
                    Direction::Reverse => {
                        let limit = self.written.begin().next().max(limit.into());
                        self.known.pass_rows_back(&limit);
                    }
                }
                *self = self.clone().compared()?;
                let last = self.known.row().unwrap_or(first);
                let rows = self.known.rows().clone();
                Ok(rows.until(first.max(last) + 1).since(first.min(last)))
            }
            _ => {
                let row = self.value()?.map(|value| Row {
                    key: self.written.key().clone(),
                    value,
                });
                Ok(row.into_iter().collect::<Vec<_>>().into())
            }
        }
    }
}
