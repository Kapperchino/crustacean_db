use std::ops::Range;

use bytes::Bytes;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};

use crate::{
    ids::Version,
    meter::Meter,
    page::{Dimensions, Page},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Presence {
    Absent,
    Existing,
}

pub trait PageFile<P>: 'static {
    fn size(&self) -> Operation<i64>;
    fn read(&self, landing: &P, range: Range<usize>, offset: i64) -> Operation<()>;
    fn write(&self, page: &P, range: Range<usize>, offset: i64) -> Operation<()>;
    fn truncate(&self, size: i64) -> Operation<()>;
    fn sync(&self) -> Operation<()>;
}

pub trait Platform: Meter + Clone + 'static {
    type Host: Host;
    type Page: Page;
    type File: PageFile<Self::Page>;
    type Snapshot: Clone + 'static;

    fn host(&self) -> &Self::Host;
    fn blank(&self, dimensions: Dimensions) -> Self::Page;
    fn presence(&self, path: &str) -> Presence;
    fn open(&self, path: &str, presence: Presence) -> Operation<Self::File>;
    fn delete(&self, path: &str) -> Operation<()>;
    fn snapshot(&self, version: Version, record: &Bytes) -> Self::Snapshot;
    fn is_idle(&self, snapshot: &Self::Snapshot) -> bool;
    fn unlock(&self, page: &Self::Page) -> Operation<()>;
    fn excuse_page(&self, fault: Fault) -> Fault;
    fn excuse_blocks(&self, path: &str, blocks: Range<i64>, fault: Fault) -> Fault;
    fn excuse_restart(&self, fault: Fault) -> Fault;
    fn resized(&self, page_size: usize);
    fn recovered(&self, presence: Presence) -> Result<(), Fault>;
    fn drained(&self) -> Result<(), Fault>;
    fn closed(&self);
}
