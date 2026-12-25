use std::sync::Arc;

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    protocol::{Continuation, Direction, Query, RangeQuery, Response, Row},
    selector::{Anchor, KeySelector, Position},
};

use crate::{
    attempt::Attempt,
    database::failure,
    overlay::{Boundary, Lookup, Overlay, Reach},
    tenant::{Prefix, Space},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub rows: usize,
    pub bytes: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Allowance {
    Available,
    Spent,
}

impl Limits {
    pub fn allowance(&self) -> Allowance {
        match (self.rows, self.bytes) {
            (0, _) | (_, 0) => Allowance::Spent,
            _ => Allowance::Available,
        }
    }

    pub fn after(self, row: &Row) -> Self {
        Self {
            rows: self.rows - 1,
            bytes: self.bytes.saturating_sub(row.weight()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    pub rows: Vec<Row>,
    pub continuation: Continuation,
}

impl Default for Page {
    fn default() -> Self {
        Self {
            rows: Vec::new(),
            continuation: Continuation::Exhausted,
        }
    }
}

pub struct Resolved {
    pub key: Bytes,
    pub examined: Vec<KeyRange>,
}

struct Chunk {
    covered: KeyRange,
    remaining: KeyRange,
    base: Vec<Row>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scope {
    Raw,
    Prefixed,
}

pub struct View {
    attempt: Arc<Attempt>,
    scope: Scope,
    ceiling: Bytes,
    pub overlay: Overlay,
}

impl View {
    pub fn system(attempt: Arc<Attempt>) -> Self {
        Self {
            attempt,
            scope: Scope::Raw,
            ceiling: Bytes::from_static(b"\xff\xff"),
            overlay: Overlay::default(),
        }
    }

    pub fn within_space(attempt: Arc<Attempt>, overlay: Overlay, ceiling: Bytes) -> Self {
        let scope = match attempt.space() {
            Space::Database => Scope::Raw,
            Space::Tenant(_) => Scope::Prefixed,
        };
        Self {
            attempt,
            scope,
            ceiling,
            overlay,
        }
    }

    async fn prefix(&self) -> Result<Prefix, ErrorCode> {
        match self.scope {
            Scope::Raw => Ok(Prefix::default()),
            Scope::Prefixed => self.attempt.obtain_prefix().await,
        }
    }

    async fn ask(&self, query: Query) -> Result<Response, ErrorCode> {
        let version = self.attempt.obtain_read_version().await?;
        self.attempt.database().read(version, query).await
    }

    pub fn everything(&self) -> KeyRange {
        KeyRange::until_key(self.ceiling.clone())
    }

    pub fn is_known_empty(&self, begin: &KeySelector, end: &KeySelector) -> bool {
        begin.reaches(end)
            || begin.reaches(&KeySelector::first_at_or_after(self.ceiling.clone()))
            || KeySelector::first_at_or_after(Bytes::new()).reaches(end)
    }

    pub fn approach(&self, selector: &KeySelector) -> KeySelector {
        let (direction, steps) = match selector.offset {
            1.. => (Direction::Forward, selector.offset.unsigned_abs() as usize),
            _ => (
                Direction::Reverse,
                selector.offset.unsigned_abs() as usize + 1,
            ),
        };
        let window = direction.ahead(&self.everything(), &selector.key);
        let readable = self.overlay.reach(&window, direction).range;
        let known = self.overlay.known(&readable, direction);
        let passed: Vec<Bytes> = self
            .overlay
            .merge(&known, [], direction)
            .take(steps)
            .map(|row| row.key)
            .collect();
        match (passed.last(), passed.len() == steps) {
            (Some(found), true) => KeySelector::first_at_or_after(found.clone()),
            _ => KeySelector {
                key: direction.exit(&known).clone(),
                anchor: Anchor::BeforeKey,
                offset: match direction {
                    Direction::Forward => selector.offset - passed.len() as i32,
                    Direction::Reverse => selector.offset + passed.len() as i32,
                },
            },
        }
    }

    pub async fn locate(&self, selector: &KeySelector) -> Result<Bytes, ErrorCode> {
        match (selector.anchor, selector.offset) {
            (Anchor::BeforeKey, 1) => Ok(selector.key.clone()),
            _ => self.resolve(selector).await.map(|resolved| resolved.key),
        }
    }

    pub async fn resolve(&self, selector: &KeySelector) -> Result<Resolved, ErrorCode> {
        let anchor = match selector.anchor {
            Anchor::BeforeKey => selector.key.clone(),
            Anchor::AfterKey => successor(&selector.key),
        }
        .min(self.ceiling.clone());
        let direction = match selector.offset {
            1.. => Direction::Forward,
            _ => Direction::Reverse,
        };
        let key = match (self.scope, self.overlay.is_empty()) {
            (Scope::Raw, true) => self.resolve_remotely(selector).await?,
            _ => self.resolve_by_scan(selector, &anchor, direction).await?,
        };
        let examined = match direction {
            Direction::Forward => KeyRange::new(anchor, successor(&key).min(self.ceiling.clone())),
            Direction::Reverse => KeyRange::new(key.clone(), anchor),
        };
        Ok(Resolved {
            key,
            examined: examined.into_iter().collect(),
        })
    }

    pub async fn get(&self, key: &Bytes) -> Result<Option<Bytes>, ErrorCode> {
        match self.overlay.lookup(key) {
            Lookup::Unreadable => Err(ErrorCode::ACCESSED_UNREADABLE),
            Lookup::Known(value) => Ok(value),
            Lookup::NeedsDatabase => {
                let query = Query::Get(self.prefix().await?.key(key));
                match self.ask(query).await? {
                    Response::Value(base) => {
                        self.attempt
                            .meter()
                            .read(key.len() + base.as_ref().map_or(0, Bytes::len));
                        Ok(self.overlay.resolve(key, base.as_ref()))
                    }
                    other => Err(failure(other)),
                }
            }
        }
    }

    async fn resolve_remotely(&self, selector: &KeySelector) -> Result<Bytes, ErrorCode> {
        match self.ask(Query::Resolve(selector.clone())).await? {
            Response::Position(Position::BeforeFirst) => Ok(Bytes::new()),
            Response::Position(Position::At(key)) => Ok(key.min(self.ceiling.clone())),
            Response::Position(Position::AfterLast) => Ok(self.ceiling.clone()),
            other => Err(failure(other)),
        }
    }

    async fn resolve_by_scan(
        &self,
        selector: &KeySelector,
        anchor: &Bytes,
        direction: Direction,
    ) -> Result<Bytes, ErrorCode> {
        let (window, steps, fallback) = match direction {
            Direction::Forward => (
                KeyRange::new(anchor.clone(), self.ceiling.clone())?,
                selector.offset.unsigned_abs() as usize,
                self.ceiling.clone(),
            ),
            Direction::Reverse => (
                KeyRange::new(Bytes::new(), anchor.clone())?,
                selector.offset.unsigned_abs() as usize + 1,
                Bytes::new(),
            ),
        };
        let limits = Limits {
            rows: steps,
            bytes: usize::MAX,
        };
        let page = self.scan(window, direction, limits).await?;
        Ok(page
            .rows
            .get(steps - 1)
            .map_or(fallback, |row| row.key.clone()))
    }

    pub async fn scan_all(&self, window: KeyRange) -> Result<Vec<Row>, ErrorCode> {
        let limits = Limits {
            rows: usize::MAX,
            bytes: usize::MAX,
        };
        self.scan(window, Direction::Forward, limits)
            .await
            .map(|page| page.rows)
    }

    pub async fn scan(
        &self,
        window: KeyRange,
        direction: Direction,
        limits: Limits,
    ) -> Result<Page, ErrorCode> {
        let Reach { range, boundary } = self.overlay.reach(&window, direction);
        let mut remaining = range;
        let mut rows: Vec<Row> = Vec::new();
        let mut budget = limits;
        while !remaining.is_empty() && budget.allowance() == Allowance::Available {
            let chunk = self.fetch(&remaining, direction, budget).await?;
            let mut merged = self.overlay.merge(&chunk.covered, chunk.base, direction);
            rows.extend(std::iter::from_fn(|| match budget.allowance() {
                Allowance::Spent => None,
                Allowance::Available => merged.next().inspect(|row| budget = budget.after(row)),
            }));
            remaining = match (merged.next(), rows.last()) {
                (Some(_), Some(row)) => beyond(&remaining, &row.key, direction),
                _ => chunk.remaining,
            };
        }
        self.attempt
            .meter()
            .read(rows.iter().map(|row| row.key.len() + row.value.len()).sum());
        let continuation = match (remaining.is_empty(), boundary, budget.allowance()) {
            (true, Boundary::Open, _) => Ok(Continuation::Exhausted),
            (true, Boundary::Unreadable, Allowance::Available) => {
                Err(ErrorCode::ACCESSED_UNREADABLE)
            }
            _ => Ok(Continuation::More),
        }?;
        Ok(Page { rows, continuation })
    }

    async fn fetch(
        &self,
        range: &KeyRange,
        direction: Direction,
        budget: Limits,
    ) -> Result<Chunk, ErrorCode> {
        let known = self.overlay.known(range, direction);
        match known.is_empty() {
            false => Ok(Chunk {
                remaining: direction.ahead(range, direction.exit(&known)),
                covered: known,
                base: Vec::new(),
            }),
            true => {
                let prefix = self.prefix().await?;
                let query = Query::Range(RangeQuery {
                    range: prefix.range(range),
                    direction,
                    row_limit: budget.rows,
                    byte_limit: budget.bytes,
                });
                match self.ask(query).await? {
                    Response::Rows { rows, continuation } => {
                        let rows: Vec<Row> = rows
                            .into_iter()
                            .map(|row| Row {
                                key: prefix.strip(&row.key),
                                value: row.value,
                            })
                            .collect();
                        let remaining = match (continuation, rows.last()) {
                            (Continuation::More, Some(row)) => beyond(range, &row.key, direction),
                            _ => direction.ahead(range, direction.exit(range)),
                        };
                        Ok(Chunk {
                            covered: direction.passed(range, direction.entrance(&remaining)),
                            remaining,
                            base: rows,
                        })
                    }
                    other => Err(failure(other)),
                }
            }
        }
    }
}

fn beyond(range: &KeyRange, key: &Bytes, direction: Direction) -> KeyRange {
    direction.ahead(range, direction.exit(&KeyRange::single(key.clone())))
}
