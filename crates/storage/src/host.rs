use std::{ops::Range, rc::Rc};

use crustacean_runtime::host::{Host, Odds, Operation, Site};

use crate::page::Page;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Opening {
    Existing,
    Creating,
    Replacing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Removal {
    Eventual,
    Durable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mischief {
    SmallExtension,
    SmallShrink,
    ShortReads,
    FrivolousTruncate,
}

const COMPONENT: &str = "queue";

impl Mischief {
    pub fn strikes(self, host: &impl Host) -> bool {
        let (number, odds) = match self {
            Self::SmallExtension => (0, Odds::Usual),
            Self::SmallShrink => (1, Odds::Usual),
            Self::ShortReads => (2, Odds::Chance(1.0)),
            Self::FrivolousTruncate => (3, Odds::Chance(0.1)),
        };
        let site = Site {
            component: COMPONENT,
            number,
        };
        host.misbehaves(site, odds)
    }
}

#[derive(Clone)]
pub struct PageRun {
    pages: Rc<Vec<Page>>,
    range: Range<usize>,
}

impl PageRun {
    pub fn split_at(&self, count: usize) -> (Self, Self) {
        let middle = self.range.start + count;
        let part = |range| Self {
            pages: self.pages.clone(),
            range,
        };
        (part(self.range.start..middle), part(middle..self.range.end))
    }

    pub fn as_slice(&self) -> &[Page] {
        &self.pages[self.range.clone()]
    }

    pub fn bytes(&self) -> i64 {
        size_of_val(self.as_slice()) as i64
    }
}

impl From<Vec<Page>> for PageRun {
    fn from(pages: Vec<Page>) -> Self {
        Self {
            range: 0..pages.len(),
            pages: Rc::new(pages),
        }
    }
}

pub trait File: Clone + 'static {
    fn size(&self) -> Operation<i64>;
    fn read(&self, offset: i64, pages: usize) -> Operation<Vec<Page>>;
    fn write(&self, offset: i64, pages: PageRun) -> Operation<()>;
    fn zero(&self, offset: i64, length: i64) -> Operation<()>;
    fn truncate(&self, size: i64) -> Operation<()>;
    fn sync(&self) -> Operation<()>;
}

pub trait Volume: Host {
    type File: File;

    fn open(&self, path: &str, opening: Opening) -> Operation<Self::File>;
    fn remove(&self, path: &str, removal: Removal) -> Operation<()>;
}
