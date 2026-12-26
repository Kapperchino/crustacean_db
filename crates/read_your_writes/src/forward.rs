use crustacean_core::{protocol::Direction, selector::KeySelector};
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
    number: 1,
};

impl Scan {
    fn verdict(&self, limits: &KeyLimits) -> Result<Verdict, Fault> {
        let last = &limits.last;
        let begin = &self.begin.selector;
        let end = &self.end.selector;
        let view = &self.begin.view;
        let is_settled = view.is_settled()?;
        let has_enough = self.beyond >= 1 - end.offset;
        let is_past_end = begin.offset >= end.offset && self.selectors_meet();
        let is_past_all = begin.offset >= 1 && begin.key >= *last;
        let waits_at_end = begin.offset > 0 && end.is_exact() && view.begin()? == end.key;
        Ok(match (end.is_exact(), self.rows.is_empty()) {
            (_, true) if self.has_crossed() => Verdict::Answer(Extremes::default()),
            _ if end.offset <= 1 && end.key.is_empty() => Verdict::Answer(self.extremes),
            (true, _) | (_, true) if is_past_end || is_past_all => Verdict::Close(Rest::Nothing),
            (false, false) if is_past_end || is_past_all => Verdict::Settle,
            (is_exact, _) if is_settled && view.begin()? > self.end.view.begin()? => match is_exact
            {
                true => Verdict::Close(Rest::Nothing),
                false => Verdict::Answer(self.extremes),
            },
            _ if self.limits.is_reached() && has_enough => Verdict::Close(Rest::Nothing),
            _ if view.is_at(&self.end.view) && (is_settled || waits_at_end) => {
                Verdict::Close(Rest::Nothing)
            }
            (_, is_first) => match view.kind()? {
                Kind::Unknown
                    if self.limits.bytes.is_some()
                        && self.limits.least_rows == 0
                        && !is_first
                        && has_enough =>
                {
                    Verdict::Close(Rest::More)
                }
                Kind::Unknown => Verdict::Fetch,
                Kind::Empty | Kind::Value => Verdict::Take,
            },
        })
    }
}

impl<S: Source, H: Host> Reader<'_, S, H> {
    fn resolve_forward(&self, scan: &mut Scan) -> Result<(), Fault> {
        let begin = self.resolve(&mut scan.begin)?;
        let end = self.resolve(&mut scan.end)?;
        scan.extremes = scan.extremes.or(begin).or(end);
        Ok(())
    }

    fn plan_forward(&self, scan: &mut Scan) -> Result<Query, Fault> {
        let most = scan.most_singles();
        let begin = scan.begin.selector.clone();
        let end = scan.end.selector.clone();
        let mut ahead = scan.begin.view.clone();
        let mut singles = match ahead.begin()? < scan.end.view.begin()? {
            true => {
                let steps = self.steps(SHORT_PASS, most);
                gaps::pass(&mut ahead, &scan.end.view, steps)?.min(most)
            }
            false => 0,
        };
        let rows_past_end = i64::from((1 - end.offset).max(0));
        let mut read_end = match (ahead.is_at(&scan.end.view), end.offset) {
            (false, _) => {
                scan.extra_rows += rows_past_end;
                self.limits.exactly(ahead.end().key())
            }
            (true, ..=0) => {
                scan.extra_rows += rows_past_end;
                self.limits.exactly(end.key)
            }
            (true, 1) => end,
            (true, offset) => {
                singles += gaps::count(ahead, &self.limits.last, most - singles)?;
                KeySelector {
                    offset: offset + singles,
                    ..end
                }
            }
        };
        scan.extra_rows += i64::from(singles);
        let read_begin = match (begin.is_exact(), begin.offset) {
            (true, _) => {
                let reached = scan.begin.view.begin()?;
                let key = match reached > begin.key {
                    true => reached.key(),
                    false => begin.key,
                };
                scan.begin.selector = self.limits.exactly(key);
                scan.begin.selector.clone()
            }
            (false, 2..) => {
                scan.extra_rows += i64::from(begin.offset - 1);
                self.limits.exactly(begin.key)
            }
            (false, offset) => {
                let singles = gaps::count_back(scan.begin.view.clone(), most)?;
                scan.extra_rows += i64::from(singles);
                KeySelector {
                    offset: offset - singles,
                    ..begin
                }
            }
        };
        read_end.key = read_end.key.max(read_begin.key.clone());
        let offset = 2 - read_begin.offset;
        scan.request(read_begin, read_end, offset, self.most_bytes)
    }

    async fn fetch_forward(&self, scan: &mut Scan) -> Result<(), Fault> {
        let query = self.plan_forward(scan)?;
        let page = self.source.forward(&query).await?;
        self.learn(page.known(&query)?, page.rows)?;
        self.resolve_forward(scan)
    }

    fn take_forward(&self, scan: &mut Scan) -> Result<(), Fault> {
        let limit = match scan.end.selector.is_exact() {
            true => scan.end.selector.key.clone(),
            false => self.limits.last.clone(),
        };
        if scan.begin.view.kind()? == Kind::Value {
            let rows = scan.begin.view.take_run(Direction::Forward, &limit)?;
            scan.take(rows.iter().cloned());
        }
        scan.begin.view.advance()
    }

    fn finish_forward(&self, scan: Scan, rest: Rest) -> Page {
        let end = &scan.end.selector;
        let kept = match end.is_exact() {
            true => scan.rows.partition_point(|row| row.key < end.key),
            false => scan.rows.len(),
        };
        let page = scan.page(kept, rest);
        Page {
            extremes: Extremes {
                end: page.rest == Rest::Nothing && page.extremes.end,
                ..page.extremes
            },
            ..page
        }
    }

    async fn settle_end(&self, scan: &mut Scan, view: &View) -> Result<(), Fault> {
        let resolved = self.key(scan.end.selector.clone(), view).await?;
        scan.notice(&resolved, &self.limits.last);
        scan.end.selector = self.limits.exactly(resolved);
        Ok(())
    }

    async fn open_forward(&self, scan: &mut Scan, view: &View) -> Result<Option<Extremes>, Fault> {
        self.resolve_forward(scan)?;
        let end = &scan.end.selector;
        let has_crossed = scan.has_crossed();
        if has_crossed {
            Ok(Some(Extremes::default()))
        } else if scan.is_outside(&self.limits.last) {
            Ok(Some(scan.extremes))
        } else if !end.is_exact() && scan.begin.selector.key > end.key {
            let resolved = self.key(end.clone(), view).await?;
            scan.notice(&resolved, &self.limits.last);
            let begin = &scan.begin.selector;
            match (
                begin.key >= resolved && begin.offset > 0,
                resolved.is_empty(),
            ) {
                (true, _) => Ok(Some(Extremes::default())),
                (false, true) => Ok(Some(scan.extremes)),
                (false, false) => self.resolve_forward(scan).map(|()| None),
            }
        } else {
            Ok(None)
        }
    }

    pub async fn forward(&self, query: Query, view: &View) -> Result<Page, Fault> {
        let mut scan = Scan::new(query, view);
        let mut verdict = match self.open_forward(&mut scan, view).await? {
            Some(extremes) => Verdict::Answer(extremes),
            None => scan.verdict(self.limits)?,
        };
        while let Verdict::Fetch | Verdict::Take = verdict {
            match verdict {
                Verdict::Fetch => self.fetch_forward(&mut scan).await?,
                _ => self.take_forward(&mut scan)?,
            }
            verdict = scan.verdict(self.limits)?;
        }
        match verdict {
            Verdict::Answer(extremes) => Ok(Page::bare(extremes)),
            Verdict::Close(rest) => Ok(self.finish_forward(scan, rest)),
            _ => {
                self.settle_end(&mut scan, view).await?;
                Ok(self.finish_forward(scan, Rest::Nothing))
            }
        }
    }
}
