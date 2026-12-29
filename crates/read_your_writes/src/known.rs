use std::{mem::take, ops::Deref, sync::Arc};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, protocol::Row, treap::Treap};
use crustacean_runtime::fault::Fault;

use crate::{
    edge::Edge,
    written::{BEYOND_KEYS, END_OF_KEYS},
};

#[derive(Clone, Debug, Default)]
pub struct Rows {
    rows: Arc<Vec<Row>>,
    begin: usize,
    end: usize,
}

impl From<Vec<Row>> for Rows {
    fn from(rows: Vec<Row>) -> Self {
        Self {
            begin: 0,
            end: rows.len(),
            rows: Arc::new(rows),
        }
    }
}

impl Deref for Rows {
    type Target = [Row];

    fn deref(&self) -> &[Row] {
        &self.rows[self.begin..self.end]
    }
}

impl Rows {
    pub fn since(self, first: usize) -> Self {
        Self {
            begin: (self.begin + first).min(self.end),
            ..self
        }
    }

    pub fn until(self, end: usize) -> Self {
        Self {
            end: (self.begin + end).min(self.end),
            ..self
        }
    }

    pub fn before(&self, edge: &Edge) -> usize {
        self.partition_point(|row| *edge > row.key)
    }
}

#[derive(Clone, Debug)]
struct Span {
    end: Edge,
    rows: Rows,
}

impl Span {
    fn segments(&self) -> usize {
        2 * (self.rows.len() + 1)
    }
}

type Spans = Treap<Span, ()>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fact {
    Unknown,
    Empty,
    Row,
}

#[derive(Clone)]
struct Node {
    begin: Bytes,
    span: Span,
}

impl Node {
    fn at(spans: &Spans, index: usize) -> Result<Self, Fault> {
        spans
            .nth(index)
            .map(|found| Self {
                begin: found.key.clone(),
                span: found.value.clone(),
            })
            .ok_or_else(|| Fault::violated("a cursor stays inside the snapshot cache"))
    }
}

#[derive(Clone)]
pub struct Cursor {
    spans: Spans,
    index: usize,
    offset: usize,
    node: Node,
}

impl Cursor {
    fn new(spans: Spans, index: usize, offset: impl FnOnce(&Node) -> usize) -> Result<Self, Fault> {
        let node = Node::at(&spans, index)?;
        Ok(Self {
            offset: offset(&node),
            spans,
            index,
            node,
        })
    }

    fn seeking(spans: Spans, key: &Bytes) -> Result<Self, Fault> {
        let vicinity = spans
            .around(key)
            .ok_or_else(|| Fault::violated("a cursor stays inside the snapshot cache"))?;
        let index = vicinity.index;
        let node = Node {
            begin: vicinity.entry.key.clone(),
            span: vicinity.entry.value.clone(),
        };
        let row = node.span.rows.before(&key.into());
        let present = node.span.rows.get(row);
        let is_present = present.is_some_and(|found| found.key == *key);
        let found = Self {
            offset: 2 * row + 1 + usize::from(is_present),
            spans,
            index,
            node,
        };
        match *key != END_OF_KEYS && found.node.span.end <= *key {
            true => Self::new(found.spans, index + 1, |_| 0),
            false => Ok(found),
        }
    }

    pub fn fact(&self) -> Fact {
        match (self.offset, self.offset % 2) {
            (0, _) => Fact::Unknown,
            (_, 1) => Fact::Empty,
            _ => Fact::Row,
        }
    }

    pub fn begin(&self) -> Result<Edge, Fault> {
        match self.offset {
            0 => self.index.checked_sub(1).map_or_else(
                || Ok(Edge::default()),
                |before| Node::at(&self.spans, before).map(|node| node.span.end),
            ),
            1 => Ok((&self.node.begin).into()),
            offset => Ok(self.row_edge((offset - 2) / 2, offset % 2)),
        }
    }

    pub fn end(&self) -> Edge {
        match self.offset {
            0 => (&self.node.begin).into(),
            offset if offset + 1 == self.node.span.segments() => self.node.span.end.clone(),
            offset => self.row_edge((offset - 1) / 2, 1 - offset % 2),
        }
    }

    fn row_edge(&self, row: usize, zeros: usize) -> Edge {
        let key = self.node.span.rows[row].key.clone();
        match zeros {
            0 => key.into(),
            _ => Edge::after(key),
        }
    }

    pub fn row(&self) -> Option<usize> {
        (self.fact() == Fact::Row).then(|| self.offset / 2 - 1)
    }

    pub fn rows(&self) -> &Rows {
        &self.node.span.rows
    }

    fn step(&mut self) -> Result<(), Fault> {
        match self.offset + 1 == self.node.span.segments() {
            true => *self = Self::new(take(&mut self.spans), self.index + 1, |_| 0)?,
            false => self.offset += 1,
        }
        Ok(())
    }

    fn step_back(&mut self) -> Result<(), Fault> {
        match self.offset.checked_sub(1) {
            Some(offset) => self.offset = offset,
            None => {
                let before = self
                    .index
                    .checked_sub(1)
                    .ok_or_else(|| Fault::violated("a cursor stays after the first span"))?;
                *self = Self::new(take(&mut self.spans), before, |node| {
                    node.span.segments() - 1
                })?;
            }
        }
        Ok(())
    }

    pub fn advance(&mut self) -> Result<(), Fault> {
        let end = self.end();
        self.step()?;
        while self.end() == end {
            self.step()?;
        }
        Ok(())
    }

    pub fn retreat(&mut self) -> Result<(), Fault> {
        let begin = self.begin()?;
        self.step_back()?;
        while self.begin()? == begin {
            self.step_back()?;
        }
        Ok(())
    }

    pub fn pass_rows(&mut self, limit: &Edge) {
        let rows = &self.node.span.rows;
        self.offset = 2 * rows.before(limit).max(self.offset / 2);
    }

    pub fn pass_rows_back(&mut self, limit: &Edge) {
        let rows = &self.node.span.rows;
        self.offset = 2 * rows.before(limit).min(self.offset / 2 - 1) + 2;
    }

    pub fn is_at(&self, other: &Self) -> bool {
        self.node.begin == other.node.begin && self.offset == other.offset
    }
}

#[derive(Clone)]
pub struct Known(Spans);

impl Default for Known {
    fn default() -> Self {
        let first = Span {
            end: Edge::default(),
            rows: Rows::default(),
        };
        let last = Span {
            end: Bytes::from_static(BEYOND_KEYS).into(),
            rows: Rows::default(),
        };
        Self(
            Spans::default()
                .insert(Bytes::new(), first)
                .insert(Bytes::from_static(END_OF_KEYS), last),
        )
    }
}

impl Known {
    pub fn cursor(&self, key: &Bytes) -> Result<Cursor, Fault> {
        Cursor::seeking(self.0.clone(), key)
    }

    pub fn is_empty(&self) -> bool {
        self.0
            .iter()
            .all(|span| span.value.end == *span.key || span.key.as_ref() >= END_OF_KEYS)
    }

    fn put(&mut self, begin: Bytes, span: Span) {
        self.0 = take(&mut self.0).insert(begin, span);
    }

    pub fn learn_value(&mut self, key: &Bytes, value: Option<Bytes>) -> Result<(), Fault> {
        if self.cursor(key)?.fact() == Fact::Unknown {
            let row = value.map(|value| Row {
                key: key.clone(),
                value,
            });
            self.put(
                key.clone(),
                Span {
                    end: Edge::after(key.clone()),
                    rows: row.into_iter().collect::<Vec<_>>().into(),
                },
            );
        }
        Ok(())
    }

    pub fn learn(&mut self, range: &KeyRange, rows: Rows) -> Result<(), Fault> {
        match range.is_empty() {
            true => Ok(()),
            false => self.extend(range, rows),
        }
    }

    fn extend(&mut self, range: &KeyRange, rows: Rows) -> Result<(), Fault> {
        let first = self.cursor(range.begin())?;
        let last = self.cursor(range.end())?;
        let continues = first.fact() != Fact::Unknown && first.node.begin != *range.begin();
        let begin = match continues {
            true => first.node.span.end.key(),
            false => range.begin().clone(),
        };
        let skipped = match continues {
            true => rows.before(&(&begin).into()),
            false => 0,
        };
        let rows = rows.since(skipped);
        let end: Edge = match last.fact() {
            Fact::Unknown => range.end().into(),
            Fact::Empty | Fact::Row => (&last.node.begin).into(),
        };
        let kept = rows.before(&end);
        if end > begin {
            let replaced = Node::at(&self.0, first.index + usize::from(continues))?.begin;
            let restores_start = !begin.is_empty() && replaced.is_empty();
            let replaced = KeyRange::new(replaced, last.node.begin).map_err(Fault::genuine)?;
            self.0 = take(&mut self.0).without(&replaced);
            self.put(
                begin,
                Span {
                    end,
                    rows: rows.until(kept),
                },
            );
            if restores_start {
                let start = Span {
                    end: Edge::default(),
                    rows: Rows::default(),
                };
                self.put(Bytes::new(), start);
            }
        }
        Ok(())
    }
}
