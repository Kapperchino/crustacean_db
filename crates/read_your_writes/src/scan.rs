use std::cell::RefCell;

use bytes::Bytes;
use crustacean_core::{protocol::Row, selector::KeySelector};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Operation, Site},
};
use futures::FutureExt;

use crate::{
    known::{Known, Rows},
    page::{Limits, Page, Query, Rest},
    selector::{Bound, Extremes, KeyLimits},
    view::{Kind, View},
};

const SPARE_STEPS: i32 = 100;
const MOST_DOUBLINGS: u32 = 20;

pub trait Source {
    fn value(&self, key: &Bytes) -> Operation<Option<Bytes>>;
    fn forward(&self, query: &Query) -> Operation<Page>;
    fn backward(&self, query: &Query) -> Operation<Page>;
}

pub struct Reader<'a, S, H> {
    pub source: &'a S,
    pub host: &'a H,
    pub known: &'a RefCell<Known>,
    pub limits: &'a KeyLimits,
    pub most_bytes: i32,
}

pub enum Verdict {
    Answer(Extremes),
    Close(Rest),
    Settle,
    Fetch,
    Take,
}

pub struct Scan {
    pub begin: Bound,
    pub end: Bound,
    pub limits: Limits,
    pub rows: Vec<Row>,
    pub extremes: Extremes,
    pub extra_rows: i64,
    pub beyond: i32,
    pub requests: u32,
}

impl Scan {
    pub fn new(query: Query, view: &View) -> Self {
        Self {
            begin: Bound::new(query.begin, view.clone()),
            end: Bound::new(query.end, view.clone()),
            limits: query.limits,
            rows: Vec::new(),
            extremes: Extremes::default(),
            extra_rows: 0,
            beyond: 0,
            requests: 0,
        }
    }

    pub fn has_crossed(&self) -> bool {
        self.begin.nominal >= self.end.nominal && self.selectors_meet()
    }

    pub fn selectors_meet(&self) -> bool {
        self.begin.selector.key >= self.end.selector.key
    }

    pub fn is_outside(&self, last: &Bytes) -> bool {
        let begin = &self.begin.selector;
        let end = &self.end.selector;
        (begin.is_exact() && begin.key == *last) || (end.is_exact() && end.key.is_empty())
    }

    pub fn notice(&mut self, resolved: &Bytes, last: &Bytes) {
        self.extremes = self.extremes.or(Extremes {
            begin: resolved.is_empty(),
            end: resolved == last,
        });
    }

    pub fn most_singles(&self) -> i32 {
        match self.requests {
            0 => 0,
            requests => 1 << requests.min(MOST_DOUBLINGS),
        }
    }

    pub fn request(
        &mut self,
        begin: KeySelector,
        end: KeySelector,
        offset: i32,
        most: i32,
    ) -> Result<Query, Fault> {
        let limits = self
            .limits
            .for_request(self.extra_rows, offset, self.requests, most);
        self.requests += 1;
        self.extra_rows = 0;
        let is_bounded = match (limits.rows, limits.bytes) {
            (Some(rows), _) => rows > 0,
            (None, bytes) => bytes.is_some(),
        };
        is_bounded
            .then_some(Query { begin, end, limits })
            .ok_or_else(|| Fault::violated("a range request has a limit"))
    }

    pub fn take(&mut self, rows: impl ExactSizeIterator<Item = Row>) {
        let found = rows.len();
        let earlier = self.rows.len();
        rows.for_each(|row| {
            if !self.limits.is_reached() {
                self.limits = self.limits.after(&row);
                self.rows.push(row);
            }
        });
        self.beyond += (found - (self.rows.len() - earlier)) as i32;
    }

    pub fn page(self, kept: usize, rest: Rest) -> Page {
        let is_cut = kept < self.rows.len();
        let mut rows = self.rows;
        rows.truncate(kept);
        let rest = match (is_cut, rest, self.limits.is_reached()) {
            (true, ..) | (false, Rest::Nothing, false) => Rest::Nothing,
            (false, ..) => Rest::More,
        };
        Page {
            rows: rows.into(),
            rest,
            extremes: self.extremes,
            through: None,
        }
    }
}

impl<S: Source, H: Host> Reader<'_, S, H> {
    pub fn view_at(&self, view: &mut View, key: &Bytes) -> Result<(), Fault> {
        view.seek(&self.known.borrow(), key)
    }

    pub fn resolve(&self, bound: &mut Bound) -> Result<Extremes, Fault> {
        bound.resolve(&self.known.borrow(), self.limits)
    }

    pub fn steps(&self, site: Site, most_singles: i32) -> i32 {
        match self.host.misbehaves(site, Odds::Usual) {
            true => 0,
            false => most_singles + SPARE_STEPS,
        }
    }

    pub fn learn(
        &self,
        range: Option<crustacean_core::key::KeyRange>,
        rows: Rows,
    ) -> Result<(), Fault> {
        range.map_or(Ok(()), |range| self.known.borrow_mut().learn(&range, rows))
    }

    pub async fn value(&self, key: &Bytes, view: &View) -> Result<Option<Bytes>, Fault> {
        match view.kind()? {
            Kind::Empty | Kind::Value => view.value(),
            Kind::Unknown => {
                let depends = view.depends();
                let found = self.source.value(key).await?;
                self.known.borrow_mut().learn_value(key, found.clone())?;
                match depends {
                    false => Ok(found),
                    true => {
                        let mut view = view.clone();
                        self.view_at(&mut view, key)?;
                        view.value()
                    }
                }
            }
        }
    }

    pub fn key<'a>(
        &'a self,
        selector: KeySelector,
        view: &'a View,
    ) -> futures::future::LocalBoxFuture<'a, Result<Bytes, Fault>> {
        async move {
            let last = &self.limits.last;
            let first_row = |page: &Page| page.rows.first().map(|row| row.key.clone());
            match selector.offset {
                1.. => {
                    let query = Query {
                        begin: selector,
                        end: self.limits.exactly(last.clone()),
                        limits: Limits::ONE_ROW,
                    };
                    let page = self.forward(query, view).await?;
                    Ok(match page.extremes {
                        Extremes { begin: true, .. } => Bytes::new(),
                        Extremes { end: true, .. } => last.clone(),
                        _ => first_row(&page).unwrap_or_else(|| last.clone()),
                    })
                }
                _ => {
                    let query = Query {
                        begin: KeySelector::first_at_or_after(Bytes::new()),
                        end: KeySelector {
                            offset: selector.offset + 1,
                            ..selector
                        },
                        limits: Limits::ONE_ROW,
                    };
                    let page = self.backward(query, view).await?;
                    Ok(match page.extremes {
                        Extremes { end: true, .. } => last.clone(),
                        Extremes { begin: true, .. } => Bytes::new(),
                        _ => first_row(&page).unwrap_or_default(),
                    })
                }
            }
        }
        .boxed_local()
    }
}
