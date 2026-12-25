use std::{cmp::Ordering, sync::Arc};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    mapper::{Mapper, Target},
    protocol::{Continuation, Row},
    selector::KeySelector,
};
use futures::future::try_join_all;
use tokio::sync::OwnedRwLockReadGuard;

use crate::{
    attempt::{Attempt, Isolation},
    database::lock,
    mapped::{MappedPage, MappedRow},
    options::UnreadableKeys,
    overlay::{Lookup, Overlay},
    page::PageRequest,
    scan::{Allowance, Limits, Page, Resolved, View},
};

struct Fetched {
    page: Page,
    dependency: KeyRange,
}

#[derive(Default)]
struct Travelled {
    page: Page,
    extremes: Vec<Bytes>,
}

pub struct WatchedValue {
    pub location: Bytes,
    pub value: Option<Bytes>,
}

pub struct Reading {
    attempt: Arc<Attempt>,
    overlay: Overlay,
    ceiling: Bytes,
    isolation: Isolation,
    _guard: OwnedRwLockReadGuard<()>,
}

impl Reading {
    pub fn new(
        attempt: Arc<Attempt>,
        overlay: Overlay,
        ceiling: Bytes,
        isolation: Isolation,
        guard: OwnedRwLockReadGuard<()>,
    ) -> Self {
        Self {
            attempt,
            overlay,
            ceiling,
            isolation,
            _guard: guard,
        }
    }

    fn view(&self, overlay: Overlay) -> View {
        View::within_space(self.attempt.clone(), overlay, self.ceiling.clone())
    }

    pub async fn get(&self, key: &Bytes) -> Result<Option<Bytes>, ErrorCode> {
        let overlay = match self.attempt.options().unreadable {
            UnreadableKeys::Rejected => self.overlay.clone(),
            UnreadableKeys::Bypassed => self.overlay.unobscured(),
        };
        match overlay.lookup(key) {
            Lookup::Known(value) => Ok(value),
            Lookup::Unreadable => Err(ErrorCode::ACCESSED_UNREADABLE),
            Lookup::NeedsDatabase => {
                let value = self.view(overlay).get(key).await?;
                self.depend(&KeyRange::single(key.clone()));
                Ok(value)
            }
        }
    }

    pub async fn finish_watch_read(self, key: &Bytes) -> Result<WatchedValue, ErrorCode> {
        self.attempt
            .fate()
            .guard(async {
                Ok(WatchedValue {
                    value: self.get(key).await?,
                    location: self.attempt.obtain_prefix().await?.key(key),
                })
            })
            .await
    }

    pub async fn get_key(&self, selector: &KeySelector) -> Result<Bytes, ErrorCode> {
        let view = self.view(self.overlay.clone());
        let Resolved { key, examined } = view.resolve(selector).await?;
        examined.iter().for_each(|range| self.depend(range));
        Ok(key)
    }

    pub async fn get_range(&self, request: &PageRequest) -> Result<Page, ErrorCode> {
        let view = self.view(self.overlay.clone());
        let Fetched { page, dependency } = self.fetch(&view, request).await?;
        self.depend(&dependency);
        Ok(page)
    }

    async fn fetch(&self, view: &View, request: &PageRequest) -> Result<Fetched, ErrorCode> {
        let approached = PageRequest {
            begin: view.approach(&request.begin),
            end: view.approach(&request.end),
            ..request.clone()
        };
        let Travelled { page, extremes } =
            match view.is_known_empty(&approached.begin, &approached.end) {
                true => Ok(Travelled::default()),
                false => travel(view, &approached).await,
            }?;
        let relevant = extremes
            .into_iter()
            .filter(|key| match key.is_empty() {
                true => request.begin.offset <= 0,
                false => request.end.offset > 0,
            })
            .collect();
        Ok(Fetched {
            dependency: request.dependency(&page, relevant),
            page,
        })
    }

    pub async fn get_mapped_range(
        &self,
        request: &PageRequest,
        mapper: &Mapper,
    ) -> Result<MappedPage, ErrorCode> {
        let view = self.view(self.overlay.clone());
        let Fetched { page, dependency } = self.fetch(&view, request).await?;
        self.depend_unmodified(&dependency)?;
        let rows = page
            .rows
            .into_iter()
            .map(|row| self.follow(&view, mapper, row));
        Ok(MappedPage {
            rows: try_join_all(rows).await?,
            continuation: page.continuation,
        })
    }

    async fn follow(&self, view: &View, mapper: &Mapper, row: Row) -> Result<MappedRow, ErrorCode> {
        match mapper.target(&row)? {
            Target::Point(key) => {
                let value = view.get(&key).await?;
                self.depend_unmodified(&KeyRange::single(key.clone()))?;
                Ok(MappedRow {
                    row,
                    begin: key.clone(),
                    end: key.clone(),
                    found: value.map(|value| Row { key, value }).into_iter().collect(),
                })
            }
            Target::Range(range) => {
                let found = view.scan_all(range.clone()).await?;
                self.depend_unmodified(&range)?;
                Ok(MappedRow {
                    row,
                    begin: range.begin().clone(),
                    end: range.end().clone(),
                    found,
                })
            }
        }
    }

    fn depend_unmodified(&self, range: &KeyRange) -> Result<(), ErrorCode> {
        (range.is_empty() || !self.overlay.modifies(range))
            .then(|| self.depend(range))
            .ok_or(ErrorCode::MAPPED_RANGE_READS_OWN_WRITES)
    }

    fn depend(&self, range: &KeyRange) {
        match self.isolation {
            Isolation::Snapshot => (),
            Isolation::Serializable => {
                lock(self.attempt.work()).depend(range, &self.overlay);
            }
        }
    }
}

async fn travel(view: &View, request: &PageRequest) -> Result<Travelled, ErrorCode> {
    let (direction, far) = (request.direction, request.far());
    let everything = view.everything();
    let entrance = view.locate(request.near()).await?;
    let (boundary, extra) = match (
        far.rows_past_key(direction),
        direction.compare(&entrance, &far.key),
    ) {
        (Some(extra), Ordering::Less | Ordering::Equal) => (far.key.clone(), extra),
        _ => (view.locate(far).await?, 0),
    };
    let body = direction.passed(&direction.ahead(&everything, &entrance), &boundary);
    let body = view.scan(body, direction, request.limits).await?;
    let budget = body.rows.iter().fold(request.limits, Limits::after);
    let (page, exit) = match (body.continuation, extra) {
        (Continuation::More, _) => (body, None),
        (Continuation::Exhausted, 0) => (body, Some(boundary)),
        (Continuation::Exhausted, _) => {
            let limits = Limits {
                rows: budget.rows.min(extra),
                ..budget
            };
            let past = direction.ahead(&everything, &boundary);
            let tail = view.scan(past, direction, limits).await?;
            let allowance = tail.rows.iter().fold(budget, Limits::after).allowance();
            let (continuation, exit) =
                match (tail.rows.len() == extra, tail.continuation, allowance) {
                    (true, _, _) | (_, Continuation::Exhausted, Allowance::Spent) => {
                        (Continuation::Exhausted, None)
                    }
                    (false, Continuation::Exhausted, Allowance::Available) => (
                        Continuation::Exhausted,
                        Some(direction.exit(&everything).clone()),
                    ),
                    (false, Continuation::More, _) => (Continuation::More, None),
                };
            let page = Page {
                rows: body.rows.into_iter().chain(tail.rows).collect(),
                continuation,
            };
            (page, exit)
        }
    };
    let extremes = [Some(entrance), exit]
        .into_iter()
        .flatten()
        .filter(|key| key == everything.begin() || key == everything.end())
        .collect();
    Ok(Travelled { page, extremes })
}
