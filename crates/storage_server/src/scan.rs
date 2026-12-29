use std::{
    cmp::Ordering,
    collections::VecDeque,
    ops::{ControlFlow, Range},
};

use bytes::Bytes;
use crustacean_core::key::{KeyRange, successor};
use crustacean_storage::table::{Extent, Order};

use crate::{
    history::Snapshot,
    window::{Change, Recent},
};

pub trait Stored {
    fn key(&self) -> &[u8];
    fn value(&self) -> &[u8];
}

impl Stored for crustacean_core::protocol::Row {
    fn key(&self) -> &[u8] {
        &self.key
    }

    fn value(&self) -> &[u8] {
        &self.value
    }
}

impl Stored for crustacean_storage::table::Row {
    fn key(&self) -> &[u8] {
        &self.key
    }

    fn value(&self) -> &[u8] {
        &self.value
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Allowance {
    pub rows: usize,
    pub bytes: i64,
}

impl Allowance {
    const ROW_BYTES: i64 = 24;

    pub fn is_spent(&self) -> bool {
        self.rows == 0 || self.bytes <= 0
    }

    pub fn extent(&self) -> Extent {
        match self.is_spent() {
            true => Extent::Limited,
            false => Extent::Exhausted,
        }
    }

    fn admit(&mut self, payload: usize) -> bool {
        let admitted = !self.is_spent();
        if admitted {
            self.rows -= 1;
            self.bytes -= Self::ROW_BYTES + payload as i64;
        }
        admitted
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Gap {
    pub begin: Bytes,
    pub end: Bytes,
}

impl Gap {
    fn is_open(&self) -> bool {
        self.begin < self.end
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub key: Bytes,
    pub value: Bytes,
}

enum Obstacle {
    Nothing,
    Row(Bytes),
    Clear { begin: Bytes, end: Bytes },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Run {
    Stored(Range<usize>),
    Recent(Row),
}

enum Source {
    Nowhere,
    Stored,
    Recent,
}

enum Phase {
    Reading(Gap),
    Finished,
}

pub struct Query {
    pub range: KeyRange,
    pub order: Order,
    pub allowance: Allowance,
    pub hidden_prefix: usize,
}

pub struct Scan {
    snapshot: Snapshot<Recent>,
    order: Order,
    hidden_prefix: usize,
    allowance: Allowance,
    unread: Gap,
    pending: VecDeque<Row>,
    obstacle: Obstacle,
    phase: Phase,
}

impl Scan {
    pub fn new(snapshot: Snapshot<Recent>, query: Query) -> Self {
        let mut scan = Self {
            unread: Self::beyond_opening_clear(&snapshot, &query),
            snapshot,
            order: query.order,
            hidden_prefix: query.hidden_prefix,
            allowance: query.allowance,
            pending: VecDeque::new(),
            obstacle: Obstacle::Nothing,
            phase: Phase::Finished,
        };
        scan.proceed();
        scan
    }

    fn beyond_opening_clear(snapshot: &Snapshot<Recent>, query: &Query) -> Gap {
        let (begin, end) = (query.range.begin(), query.range.end());
        match query.order {
            Order::Ascending => Gap {
                begin: snapshot
                    .floor(begin)
                    .and_then(|entry| entry.value().cleared_to().cloned())
                    .filter(|cleared| cleared > begin)
                    .unwrap_or_else(|| begin.clone()),
                end: end.clone(),
            },
            Order::Descending => Gap {
                begin: begin.clone(),
                end: snapshot
                    .before(end)
                    .filter(|entry| entry.value().cleared_to().is_some_and(|to| to >= end))
                    .map_or_else(|| end.clone(), |entry| entry.key().clone()),
            },
        }
    }

    pub fn allowance(&self) -> Allowance {
        self.allowance
    }

    pub fn wanted(&self) -> Option<&Gap> {
        match &self.phase {
            Phase::Reading(gap) => Some(gap),
            Phase::Finished => None,
        }
    }

    pub fn absorb(&mut self, stored: &[impl Stored], extent: Extent, mut emit: impl FnMut(Run)) {
        let mut merged = 0;
        while let Some(run) = self.next_run(stored, &mut merged, extent) {
            emit(run);
        }
        self.phase = Phase::Finished;
        match (self.allowance.is_spent(), stored.last(), extent) {
            (true, _, _) => {}
            (false, Some(last), Extent::Limited) => {
                self.resume_past(last.key());
                self.proceed();
            }
            (false, _, _) => {
                if let Obstacle::Clear { begin, end } =
                    std::mem::replace(&mut self.obstacle, Obstacle::Nothing)
                {
                    match self.order {
                        Order::Ascending => self.unread.begin = end,
                        Order::Descending => self.unread.end = begin,
                    }
                    self.proceed();
                }
            }
        }
    }

    fn resume_past(&mut self, key: &[u8]) {
        match self.order {
            Order::Ascending => self.unread.begin = successor(key),
            Order::Descending => self.unread.end = Bytes::copy_from_slice(key),
        }
    }

    fn next_run(
        &mut self,
        stored: &[impl Stored],
        merged: &mut usize,
        extent: Extent,
    ) -> Option<Run> {
        match self.next_source(stored.get(*merged), extent) {
            Source::Nowhere => None,
            Source::Recent => self.next_recent(stored, merged),
            Source::Stored => self.next_stored(stored, merged),
        }
    }

    fn next_source(&self, stored: Option<&impl Stored>, extent: Extent) -> Source {
        match (self.pending.front(), stored, extent) {
            (Some(recent), Some(stored), _) => match self.precedes(stored.key(), &recent.key) {
                true => Source::Stored,
                false => Source::Recent,
            },
            (None, Some(_), _) => Source::Stored,
            (Some(_), None, Extent::Exhausted) => Source::Recent,
            (_, None, _) => Source::Nowhere,
        }
    }

    fn precedes(&self, key: &[u8], other: &[u8]) -> bool {
        let earlier = match self.order {
            Order::Ascending => Ordering::Less,
            Order::Descending => Ordering::Greater,
        };
        key.cmp(other) == earlier
    }

    fn next_stored(&mut self, stored: &[impl Stored], merged: &mut usize) -> Option<Run> {
        let mut allowance = self.allowance;
        let recent = self.pending.front().map(|row| &row.key);
        let count = stored[*merged..]
            .iter()
            .take_while(|row| recent.is_none_or(|key| self.precedes(row.key(), key)))
            .take_while(|row| {
                allowance.admit(row.key().len() - self.hidden_prefix + row.value().len())
            })
            .count();
        let run = *merged..*merged + count;
        self.allowance = allowance;
        *merged = run.end;
        (count > 0).then_some(Run::Stored(run))
    }

    fn next_recent(&mut self, stored: &[impl Stored], merged: &mut usize) -> Option<Run> {
        let row = self
            .pending
            .pop_front_if(|row| self.allowance.admit(row.payload(self.hidden_prefix)))?;
        if stored
            .get(*merged)
            .is_some_and(|stored| stored.key() == row.key)
        {
            *merged += 1;
        }
        Some(Run::Recent(row))
    }

    fn proceed(&mut self) {
        self.phase = match !self.allowance.is_spent() && self.unread.is_open() {
            true => {
                if self.pending.is_empty() {
                    self.collect();
                }
                Phase::Reading(self.gap())
            }
            false => Phase::Finished,
        };
    }

    fn collect(&mut self) {
        let mut affordable = self.allowance;
        let Gap { begin, end } = &self.unread;
        let (pending, hidden) = (&mut self.pending, self.hidden_prefix);
        let order = self.order;
        let includes = |key: &[u8]| match order {
            Order::Ascending => key >= begin.as_ref(),
            Order::Descending => key < end.as_ref(),
        };
        let stopped = self.snapshot.walk(order, includes, |key, recent| {
            let inside = begin <= key && key < end;
            match (&recent.change, inside) {
                (Change::ClearTo(cleared), true) => ControlFlow::Break(Obstacle::Clear {
                    begin: key.clone(),
                    end: cleared.clone(),
                }),
                (Change::ClearTo(cleared), false) if key < begin && cleared > begin => {
                    ControlFlow::Break(Obstacle::Clear {
                        begin: key.clone(),
                        end: cleared.clone(),
                    })
                }
                (_, false) => ControlFlow::Break(Obstacle::Nothing),
                (Change::Set(value), true) => {
                    let row = Row {
                        key: key.clone(),
                        value: value.clone(),
                    };
                    match affordable.admit(row.payload(hidden)) {
                        true => {
                            pending.push_back(row);
                            ControlFlow::Continue(())
                        }
                        false => ControlFlow::Break(Obstacle::Row(row.key)),
                    }
                }
            }
        });
        self.obstacle = match stopped {
            ControlFlow::Break(obstacle) => obstacle,
            ControlFlow::Continue(()) => Obstacle::Nothing,
        };
    }

    fn gap(&self) -> Gap {
        let Gap { begin, end } = self.unread.clone();
        match (&self.obstacle, self.order) {
            (Obstacle::Nothing, _) => Gap { begin, end },
            (Obstacle::Row(key), Order::Ascending) => Gap {
                begin,
                end: key.clone(),
            },
            (Obstacle::Clear { begin: key, .. }, Order::Ascending) => Gap {
                begin,
                end: key.clone(),
            },
            (Obstacle::Row(key), Order::Descending) => Gap {
                begin: key.clone(),
                end,
            },
            (Obstacle::Clear { end: key, .. }, Order::Descending) => Gap {
                begin: begin.max(key.clone()),
                end,
            },
        }
    }
}

impl Row {
    fn payload(&self, hidden_prefix: usize) -> usize {
        self.key.len() - hidden_prefix + self.value.len()
    }
}
