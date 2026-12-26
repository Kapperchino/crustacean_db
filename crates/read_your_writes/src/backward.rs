use bytes::Bytes;
use crustacean_core::{
    protocol::{Direction, Row},
    selector::KeySelector,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Site},
};

use crate::{
    gaps,
    page::{Page, Query, Rest},
    scan::{Reader, Scan, Source, Verdict},
    selector::{Extremes, KeyLimits},
    view::{Kind, View},
};

pub const SHORT_PASS: Site = Site {
    component: crate::COMPONENT,
    number: 2,
};

impl Scan {
    fn verdict_back(&mut self, limits: &KeyLimits) -> Result<Verdict, Fault> {
        let begin = &self.begin.selector;
        let end = &self.end.selector;
        let last_view = &self.begin.view;
        let view = &mut self.end.view;
        let has_enough = self.beyond >= begin.offset - 1;
        let is_past_begin = (begin.offset >= end.offset && begin.key >= end.key)
            || (end.offset <= 1 && end.key.is_empty());
        let has_crossed = self.begin.nominal >= self.end.nominal && begin.key >= end.key;
        let is_before = has_enough && view.is_settled()? && view.begin()? < last_view.begin()?;
        let starts_at_end = end.is_exact() && view.begin()? == end.key;
        Ok(match (begin.is_exact(), self.rows.is_empty()) {
            (_, true) if has_crossed => Verdict::Answer(Extremes::default()),
            _ if begin.offset > 0 && begin.key >= limits.last => Verdict::Answer(self.extremes),
            (true, _) | (_, true) if is_past_begin => Verdict::Close(Rest::Nothing),
            (false, false) if is_past_begin => Verdict::Settle,
            (true, _) if is_before => Verdict::Close(Rest::Nothing),
            (false, _) if is_before => Verdict::Answer(self.extremes),
            _ if self.limits.is_reached() && has_enough => Verdict::Close(Rest::Nothing),
            _ if starts_at_end && has_enough && view.is_at(last_view) => {
                Verdict::Close(Rest::Nothing)
            }
            (_, is_first) => {
                if starts_at_end {
                    view.retreat()?;
                }
                match view.kind()? {
                    Kind::Unknown if self.limits.bytes.is_some() && !is_first && has_enough => {
                        Verdict::Close(Rest::More)
                    }
                    Kind::Unknown => Verdict::Fetch,
                    Kind::Empty | Kind::Value => Verdict::Take,
                }
            }
        })
    }
}

impl<S: Source, H: Host> Reader<'_, S, H> {
    fn resolve_backward(&self, scan: &mut Scan) -> Result<(), Fault> {
        let end = self.resolve(&mut scan.end)?;
        let begin = self.resolve(&mut scan.begin)?;
        scan.extremes = scan.extremes.or(begin).or(end);
        Ok(())
    }

    fn plan_backward(&self, scan: &mut Scan) -> Result<Query, Fault> {
        let most = scan.most_singles();
        let begin = scan.begin.selector.clone();
        let end = scan.end.selector.clone();
        let mut ahead = scan.end.view.clone();
        let mut singles = match ahead.begin()? > scan.begin.view.begin()? {
            true => {
                let steps = self.steps(SHORT_PASS, most);
                gaps::pass_back(&mut ahead, &scan.begin.view, steps)?.min(most)
            }
            false => 0,
        };
        let rows_past_begin = i64::from((begin.offset - 1).max(0));
        let mut read_begin = match (ahead.is_at(&scan.begin.view), begin.offset) {
            (false, _) => {
                scan.extra_rows += rows_past_begin;
                self.limits.exactly(ahead.begin()?.key())
            }
            (true, 2..) => {
                scan.extra_rows += rows_past_begin;
                self.limits.exactly(begin.key)
            }
            (true, 1) => begin,
            (true, offset) => {
                singles += gaps::count_back(ahead, most - singles)?;
                KeySelector {
                    offset: offset - singles,
                    ..begin
                }
            }
        };
        scan.extra_rows += i64::from(singles);
        let read_end = match (end.is_exact(), end.offset) {
            (true, _) => {
                let reached = scan.end.view.end();
                let key = match reached < end.key {
                    true => reached.key(),
                    false => end.key,
                };
                scan.end.selector = self.limits.exactly(key);
                scan.end.selector.clone()
            }
            (false, ..=0) => {
                scan.extra_rows += i64::from(1 - end.offset);
                self.limits.exactly(end.key)
            }
            (false, offset) => {
                let singles = gaps::count(scan.end.view.clone(), &self.limits.last, most)?;
                scan.extra_rows += i64::from(singles);
                KeySelector {
                    offset: offset + singles,
                    ..end
                }
            }
        };
        read_begin.key = read_begin.key.min(read_end.key.clone());
        let offset = read_end.offset;
        scan.request(read_begin, read_end, offset, self.most_bytes)
    }

    async fn fetch_backward(&self, scan: &mut Scan) -> Result<(), Fault> {
        let query = self.plan_backward(scan)?;
        let page = self.source.backward(&query).await?;
        let ascending: Vec<Row> = page.rows.iter().rev().cloned().collect();
        self.learn(page.known_in_reverse(&query)?, ascending.into())?;
        self.resolve_backward(scan)
    }

    fn take_backward(&self, scan: &mut Scan) -> Result<Option<Rest>, Fault> {
        let limit = match scan.begin.selector.is_exact() {
            true => scan.begin.selector.key.clone(),
            false => Bytes::new(),
        };
        if scan.end.view.kind()? == Kind::Value {
            let rows = scan.end.view.take_run(Direction::Reverse, &limit)?;
            scan.take(rows.iter().rev().cloned());
        }
        match scan.end.view.is_at(&scan.begin.view) {
            true => Ok(Some(Rest::Nothing)),
            false => scan.end.view.retreat().map(|()| None),
        }
    }

    fn finish_backward(&self, scan: Scan, rest: Rest) -> Page {
        let begin = &scan.begin.selector;
        let kept = match begin.is_exact() {
            true => scan.rows.partition_point(|row| row.key >= begin.key),
            false => scan.rows.len(),
        };
        let page = scan.page(kept, rest);
        Page {
            extremes: Extremes {
                begin: page.rest == Rest::Nothing && page.extremes.begin,
                ..page.extremes
            },
            ..page
        }
    }

    async fn settle_begin(&self, scan: &mut Scan, view: &View) -> Result<(), Fault> {
        let resolved = self.key(scan.begin.selector.clone(), view).await?;
        scan.notice(&resolved, &self.limits.last);
        scan.begin.selector = self.limits.exactly(resolved);
        Ok(())
    }

    async fn open_backward(&self, scan: &mut Scan, view: &View) -> Result<Option<Extremes>, Fault> {
        self.resolve_backward(scan)?;
        let last = &self.limits.last;
        let begin = &scan.begin.selector;
        let has_crossed = scan.has_crossed();
        if has_crossed {
            Ok(Some(Extremes::default()))
        } else if scan.is_outside(last) {
            Ok(Some(scan.extremes))
        } else if !begin.is_exact() && begin.key > scan.end.selector.key {
            let resolved = self.key(begin.clone(), view).await?;
            scan.notice(&resolved, last);
            let end = &scan.end.selector;
            match (resolved >= end.key && end.offset <= 1, resolved == *last) {
                (true, _) => Ok(Some(Extremes::default())),
                (false, true) => Ok(Some(scan.extremes)),
                (false, false) => self.resolve_backward(scan).map(|()| None),
            }
        } else {
            Ok(None)
        }
    }

    pub async fn backward(&self, query: Query, view: &View) -> Result<Page, Fault> {
        let mut scan = Scan::new(query, view);
        let mut verdict = match self.open_backward(&mut scan, view).await? {
            Some(extremes) => Verdict::Answer(extremes),
            None => scan.verdict_back(self.limits)?,
        };
        while let Verdict::Fetch | Verdict::Take = verdict {
            let closing = match verdict {
                Verdict::Fetch => self.fetch_backward(&mut scan).await.map(|()| None)?,
                _ => self.take_backward(&mut scan)?,
            };
            verdict = match closing {
                Some(rest) => Verdict::Close(rest),
                None => scan.verdict_back(self.limits)?,
            };
        }
        match verdict {
            Verdict::Answer(extremes) => Ok(Page::bare(extremes)),
            Verdict::Close(rest) => Ok(self.finish_backward(scan, rest)),
            _ => {
                self.settle_begin(&mut scan, view).await?;
                Ok(self.finish_backward(scan, Rest::Nothing))
            }
        }
    }
}
