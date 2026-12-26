use std::fmt::{Display, Formatter};

use bytes::Bytes;
use crustacean_backup::database::Row;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    protocol::Direction,
};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    atlas::{Atlas, Module, Source, Tenancy},
    limits::Limits,
    page::{Edge, Page, Remainder},
};

const UNFIT_FOR_TENANTS: Fault = Fault::genuine(ErrorCode::ILLEGAL_TENANT_ACCESS);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reader {
    Cluster,
    Tenant,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Selector {
    pub key: Bytes,
    pub offset: i32,
}

impl Display for Selector {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        let key = self.key.escape_ascii();
        match self.offset {
            1.. => write!(formatter, "{}+firstGreaterOrEqual({key})", self.offset - 1),
            ..1 => write!(formatter, "{}+lastLessThan({key})", self.offset),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    OneSection,
    WholeSpace,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Usage {
    Assigned,
    Unassigned,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Section {
    pub range: KeyRange,
    pub usage: Usage,
}

pub struct Plan {
    pub whole: KeyRange,
    pub sections: Vec<Section>,
}

impl Plan {
    fn section(&self, key: &Bytes) -> Result<&Section, Fault> {
        self.sections
            .iter()
            .rfind(|section| section.range.begin() <= key)
            .ok_or_else(|| Fault::violated("every key lies in a section"))
    }

    pub fn boundary(
        &self,
        host: &impl Host,
        reach: Reach,
        begin: &Selector,
        end: &Selector,
    ) -> Result<KeyRange, Fault> {
        let section = self.section(&begin.key)?;
        let (first, last) = (section.range.begin(), section.range.end());
        let is_inside = *first <= end.key && end.key <= *last;
        match (reach, is_inside, section.usage) {
            (Reach::WholeSpace, _, _) => Ok(self.whole.clone()),
            (Reach::OneSection, true, Usage::Assigned) => Ok(section.range.clone()),
            (Reach::OneSection, true, Usage::Unassigned) => {
                Err(Fault::genuine(ErrorCode::SPECIAL_KEYS_NO_MODULE_FOUND))
            }
            (Reach::OneSection, false, _) => {
                host.report(
                    Event::info(c"SpecialKeyCrossModuleRead")
                        .by(Reporter::Nobody)
                        .detail(c"Begin", begin.to_string())
                        .detail(c"End", end.to_string())
                        .detail(c"BoundaryBegin", first)
                        .detail(c"BoundaryEnd", last),
                );
                Err(Fault::genuine(ErrorCode::SPECIAL_KEYS_CROSS_MODULE_READ))
            }
        }
    }
}

struct Shelf(KeyRange, Vec<Row>);

pub struct Reading<H, M> {
    host: H,
    atlas: Atlas<M>,
    reader: Reader,
    shelves: Vec<Shelf>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Way {
    Left,
    Right,
    Arrived,
}

impl From<i32> for Way {
    fn from(offset: i32) -> Self {
        match offset {
            ..=0 => Self::Left,
            1 => Self::Arrived,
            2.. => Self::Right,
        }
    }
}

impl Selector {
    fn way(&self) -> Way {
        self.offset.into()
    }

    fn within(&self, range: &KeyRange) -> Result<KeyRange, Fault> {
        let inside = range.contains(&self.key);
        let range = match (inside, self.way()) {
            (true, Way::Left) => range.until(&self.key),
            (true, Way::Right | Way::Arrived) => range.since(&self.key),
            (false, _) => range.clone(),
        };
        match range.is_empty() {
            true => Err(Fault::violated("a selector moves over some keys")),
            false => Ok(range),
        }
    }

    fn over(self, rows: &[Row]) -> Self {
        let count = rows.len() as i32;
        let (index, offset) = match self.way() {
            Way::Left => (count - 1 + self.offset, self.offset + count),
            Way::Right | Way::Arrived => (self.offset - 1, self.offset - count),
        };
        let reached = usize::try_from(index)
            .ok()
            .and_then(|index| rows.get(index));
        match (reached, self.way(), rows) {
            (_, _, []) => self,
            (Some(row), _, _) => Self {
                key: row.key.clone(),
                offset: 1,
            },
            (None, Way::Left, [first, ..]) => Self {
                key: first.key.clone(),
                offset,
            },
            (None, Way::Right | Way::Arrived, [.., last]) => Self {
                key: successor(&last.key),
                offset,
            },
        }
    }
}

fn part(rows: &[Row], range: &KeyRange) -> Vec<Row> {
    rows.iter()
        .filter(|row| range.contains(&row.key))
        .cloned()
        .collect()
}

#[derive(Debug, PartialEq, Eq)]
struct Bound {
    key: Bytes,
    offset: i32,
}

impl<H: Host, M: Module> Reading<H, M> {
    pub fn new(host: H, atlas: Atlas<M>, reader: Reader) -> Self {
        Self {
            host,
            atlas,
            reader,
            shelves: Vec::new(),
        }
    }

    fn demand_access(&self, module: &M) -> Result<(), Fault> {
        match (self.reader, module.tenancy()) {
            (Reader::Tenant, Tenancy::Refused) => Err(UNFIT_FOR_TENANTS),
            (Reader::Cluster, _) | (_, Tenancy::Supported) => Ok(()),
        }
    }

    fn shelf(&self, key: &Bytes) -> Option<&Shelf> {
        self.shelves.iter().find(|shelf| shelf.0.contains(key))
    }

    async fn shelved(
        &mut self,
        module: &M,
        range: &KeyRange,
        limits: Limits,
    ) -> Result<Vec<Row>, Fault> {
        if self.shelf(range.begin()).is_none() {
            let whole = module.range();
            let rows = module.read(&whole, limits).await?;
            self.shelves.push(Shelf(whole, rows));
        }
        Ok(self
            .shelf(range.begin())
            .map(|shelf| part(&shelf.1, range))
            .unwrap_or_default())
    }

    async fn moved(&mut self, selector: Selector, module: &M) -> Result<Selector, Fault> {
        self.demand_access(module)?;
        let range = selector.within(&module.range())?;
        let limits = Limits::rows(match selector.way() {
            Way::Left => 1 - selector.offset,
            Way::Right | Way::Arrived => selector.offset,
        });
        let rows = match module.source() {
            Source::Remote => self.shelved(module, &range, limits).await?,
            Source::Local => module.read(&range, limits).await?,
        };
        if rows.is_empty() {
            self.host.report(
                Event::new(Severity::Debug, c"ZeroElementsIntheRange")
                    .by(Reporter::Nobody)
                    .detail(c"Start", range.begin())
                    .detail(c"End", range.end()),
            );
        }
        Ok(selector.over(&rows))
    }

    async fn bound(
        &mut self,
        selector: Selector,
        boundary: &KeyRange,
        page: &mut Page,
    ) -> Result<Bound, Fault> {
        let mut selector = selector;
        let mut index = Some(match selector.way() {
            Way::Left => self.atlas.containing_before(&selector.key),
            Way::Right | Way::Arrived => self.atlas.containing(&selector.key),
        });
        while let Some(region) = index.and_then(|index| self.atlas.at(index)) {
            let begin = region.range.begin();
            let module = region.module.clone();
            let inside = match selector.way() {
                Way::Left => begin >= boundary.begin(),
                Way::Right => begin < boundary.end(),
                Way::Arrived => false,
            };
            index = index.filter(|_| inside);
            if let (true, Some(module)) = (inside, module) {
                selector = self.moved(selector, &module).await?;
            }
            index = match selector.way() {
                Way::Left => index.and_then(|index| index.checked_sub(1)),
                Way::Right => index.map(|index| index + 1),
                Way::Arrived => index,
            };
        }
        let offset = selector.offset;
        if selector.way() != Way::Arrived {
            self.host.report(
                Event::new(Severity::Debug, c"ReadToBoundary")
                    .by(Reporter::Nobody)
                    .detail(c"TerminateKey", &selector.key)
                    .detail(c"TerminateOffset", i64::from(offset)),
            );
        }
        let key = match selector.way() {
            Way::Left => {
                page.begin = Edge::Reached;
                boundary.begin().clone()
            }
            Way::Right => {
                page.end = Edge::Reached;
                boundary.end().clone()
            }
            Way::Arrived => selector.key,
        };
        Ok(Bound { key, offset })
    }

    pub async fn read(
        mut self,
        begin: Selector,
        end: Selector,
        boundary: KeyRange,
        limits: Limits,
        direction: Direction,
    ) -> Result<Page, Fault> {
        let mut page = Page::default();
        let begin = self.bound(begin, &boundary, &mut page).await?;
        let end = self.bound(end, &boundary, &mut page).await?;
        let inverted = begin.offset >= end.offset && begin.key >= end.key;
        let outside = begin.key == *boundary.end() || end.key == *boundary.begin();
        match (inverted, outside) {
            (true, _) => Ok(Page::default()),
            (false, true) => Ok(page),
            (false, false) => {
                let range = KeyRange::new(begin.key, end.key).map_err(Fault::genuine)?;
                self.gather(range, limits, direction, page).await
            }
        }
    }

    async fn gather(
        mut self,
        range: KeyRange,
        limits: Limits,
        direction: Direction,
        page: Page,
    ) -> Result<Page, Fault> {
        let mut found = self
            .atlas
            .modules_within(&range)
            .map(|(region, module)| (region.clone(), module.clone()))
            .collect::<Vec<_>>();
        found
            .iter()
            .try_for_each(|(_, module)| self.demand_access(module))?;
        if direction == Direction::Reverse {
            found.reverse();
        }
        let mut page = page;
        let mut limits = limits;
        let mut modules = found.into_iter();
        while page.remainder == Remainder::Nothing
            && let Some((region, module)) = modules.next()
        {
            let wanted = wanted(&region, &range)?;
            let is_shelved = self.shelf(wanted.begin()).is_some();
            let mut rows = match (module.source(), is_shelved) {
                (Source::Remote, true) => self.shelved(&module, &wanted, limits).await?,
                (Source::Local, _) | (_, false) => module.read(&wanted, limits).await?,
            };
            if direction == Direction::Reverse {
                rows.reverse();
            }
            let mut rows = rows.into_iter();
            while page.remainder == Remainder::Nothing
                && let Some(row) = rows.next()
            {
                match region.contains(&row.key) {
                    true => Ok(()),
                    false => Err(Fault::violated("a module keeps to its range")),
                }?;
                limits = limits.after(&row);
                page.rows.push(row);
                page.remainder = match limits.are_reached() {
                    true => Remainder::More,
                    false => Remainder::Nothing,
                };
            }
        }
        match (page.remainder, direction) {
            (Remainder::More, Direction::Forward) => page.end = Edge::Within,
            (Remainder::More, Direction::Reverse) => page.begin = Edge::Within,
            (Remainder::Nothing, _) => {}
        }
        Ok(page)
    }
}

fn wanted(region: &KeyRange, range: &KeyRange) -> Result<KeyRange, Fault> {
    let begin = match region.contains(range.begin()) {
        true => range.begin(),
        false => region.begin(),
    };
    let end = match region.contains(range.end()) {
        true => range.end(),
        false => region.end(),
    };
    KeyRange::new(begin.clone(), end.clone()).map_err(Fault::genuine)
}
