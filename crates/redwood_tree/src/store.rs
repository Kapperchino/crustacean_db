use crustacean_runtime::{fault::Fault, host::Host};

use crate::{
    cursor::{Cursor, Direction},
    node::Node,
    pager::{Observation, Page, Pager},
    record::Record,
    search::{Appetite, Search},
    shelf::Entry,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Prefetching {
    Siblings,
    Nothing,
}

#[derive(Clone, Copy, Debug)]
pub struct Range<'a> {
    pub begin: &'a [u8],
    pub end: &'a [u8],
    pub direction: Direction,
    pub appetite: Appetite,
    pub prefetching: Prefetching,
}

impl Range<'_> {
    fn covers(&self, leaf: &Cursor) -> bool {
        match self.direction {
            Direction::Forward => leaf.cache().upper().record() <= Record::boundary(self.end),
            Direction::Backward => leaf.cache().lower().record() >= Record::boundary(self.begin),
        }
    }

    fn excludes(&self, key: &[u8]) -> bool {
        match self.direction {
            Direction::Forward => key >= self.end,
            Direction::Backward => key < self.begin,
        }
    }

    fn far_limit(&self) -> &[u8] {
        match self.direction {
            Direction::Forward => self.end,
            Direction::Backward => self.begin,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ending {
    Satisfied,
    Exhausted,
}

pub trait Sink<P: Pager> {
    fn take(&mut self, record: Record<'_>);
    fn hold(&mut self, page: &P::Page);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Progress {
    Reading,
    Finished,
}

struct Scan<'a, S> {
    range: Range<'a>,
    taken: Appetite,
    sink: &'a mut S,
}

impl<S> Scan<'_, S> {
    fn ending(&self) -> Ending {
        let appetite = self.range.appetite;
        match self.taken.records == appetite.records || self.taken.bytes >= appetite.bytes {
            true => Ending::Satisfied,
            false => Ending::Exhausted,
        }
    }

    fn take<P: Pager>(&mut self, record: Record<'_>) -> Progress
    where
        S: Sink<P>,
    {
        self.sink.take(record);
        self.taken.records += 1;
        self.taken.bytes += record.bytes() as i64;
        match self.ending() {
            Ending::Satisfied => Progress::Finished,
            Ending::Exhausted => Progress::Reading,
        }
    }

    fn read_leaf<P: Pager>(&mut self, leaf: &mut Entry<P>) -> Progress
    where
        S: Sink<P>,
    {
        let Entry { page, cursor } = leaf;
        let tree = Node::new(page.bytes()).tree();
        let is_covered = self.range.covers(cursor);
        let taken_before = self.taken.records;
        let mut progress = Progress::Reading;
        while progress == Progress::Reading && cursor.is_valid() {
            progress = cursor
                .item(tree)
                .filter(|item| is_covered || !self.range.excludes(item.record().key))
                .map_or(Progress::Finished, |item| self.take(item.record()));
            if progress == Progress::Reading {
                cursor.advance(tree, self.range.direction);
            }
        }
        if self.taken.records > taken_before {
            self.sink.hold(page);
        }
        progress
    }
}

pub async fn read_range<H: Host, P: Pager>(
    mut search: Search<H, P>,
    range: Range<'_>,
    sink: &mut impl Sink<P>,
) -> Result<Ending, Fault> {
    search.open().await?;
    search.observe(Observation::ScanStarted);
    match range.appetite {
        Appetite { bytes: ..=0, .. } => Err(Fault::violated("a range read may take some bytes")),
        Appetite { records: 0, .. } => Ok(Ending::Exhausted),
        Appetite { .. } => scan(search, range, sink).await,
    }
}

async fn scan<H: Host, P: Pager>(
    mut search: Search<H, P>,
    range: Range<'_>,
    sink: &mut impl Sink<P>,
) -> Result<Ending, Fault> {
    let direction = range.direction;
    match direction {
        Direction::Forward => search.seek_at_least(range.begin).await?,
        Direction::Backward => search.seek_less_than(range.end).await?,
    }
    if range.prefetching == Prefetching::Siblings {
        search.prefetch(direction, range.far_limit(), range.appetite)?;
    }
    let mut scan = Scan {
        range,
        taken: Appetite {
            records: 0,
            bytes: 0,
        },
        sink,
    };
    let mut progress = Progress::Reading;
    while progress == Progress::Reading && search.is_placed() {
        progress = search
            .lowest_mut()
            .map_or(Progress::Finished, |leaf| scan.read_leaf(leaf));
        match (progress, search.is_in_root()) {
            (Progress::Reading, false) => {
                search.leave_leaf();
                search.step(direction).await?;
            }
            _ => progress = Progress::Finished,
        }
    }
    search.observe(Observation::Scanned {
        bytes: scan.taken.bytes as usize,
    });
    Ok(scan.ending())
}

pub async fn read_value<H: Host, P: Pager>(
    mut search: Search<H, P>,
    key: &[u8],
    sink: &mut impl Sink<P>,
) -> Result<(), Fault> {
    search.open().await?;
    search.observe(Observation::LookupStarted);
    search.seek_at_least(key).await?;
    let is_placed = search.is_placed();
    if let Some(leaf) = search.lowest().filter(|_| is_placed) {
        let item = leaf.cursor.item(leaf.tree());
        if let Some(item) = item.filter(|item| item.record().key == key) {
            sink.take(item.record());
            sink.hold(&leaf.page);
            search.observe(Observation::LookedUp {
                bytes: item.record().bytes(),
            });
        }
    }
    Ok(())
}
