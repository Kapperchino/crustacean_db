use std::rc::Rc;

use crustacean_core::version::Version;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    decoded::DecodeCache,
    link::{Link, PageId},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Purpose {
    PointRead,
    FetchRange,
    RangeRead,
    Prefetch,
    Commit,
    LazyClear,
    Metadata,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Caching {
    Keep,
    Bypass,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Urgency(pub u8);

impl Urgency {
    pub const LEAF: Self = Self(1);
    pub const HIGHEST: Self = Self(3);
}

#[derive(Clone, Copy, Debug)]
pub struct Reading {
    pub purpose: Purpose,
    pub height: u8,
    pub urgency: Urgency,
    pub caching: Caching,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Domain(pub i64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Territory {
    pub domain: Domain,
    pub prefix: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Domains {
    Shared,
    Separate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyRole {
    Record,
    Boundary,
}

pub trait Keyring {
    fn domains(&self) -> Domains;
    fn default_domain(&self) -> Domain;
    fn territory(&self, key: &[u8]) -> Territory;

    fn admits(&self, domain: Domain, key: &[u8], role: KeyRole) -> bool {
        let territory = self.territory(key);
        let is_prefix = role == KeyRole::Boundary
            && domain == self.default_domain()
            && key.len() == territory.prefix;
        territory.domain == domain || is_prefix
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Retired {
    pub height: u8,
    pub version: Version,
    pub link: Link,
}

pub trait Backlog {
    fn pop(&self) -> Operation<Option<Retired>>;
    fn push_back(&self, retired: &Retired) -> Result<(), Fault>;
    fn push_front(&self, retired: &Retired) -> Result<(), Fault>;
    fn flush(&self) -> Operation<()>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Root {
    pub height: u8,
    pub link: Link,
}

impl Root {
    pub fn stored(height: u8, ids: Vec<PageId>) -> Result<Self, Fault> {
        Link::new(ids)
            .map(|link| Self { height, link })
            .ok_or_else(|| Fault::violated("a stored root has pages"))
    }
}

pub enum Decoding {
    Unchecked,
    Checked,
    Kept(Rc<DecodeCache>),
}

#[derive(Clone, Copy, Debug)]
pub struct Fill {
    pub height: u8,
    pub blocks: usize,
    pub used: f64,
    pub stored: f64,
    pub records: usize,
    pub record_bytes: usize,
}

#[derive(Clone, Copy, Debug)]
pub enum Observation {
    Committed,
    Started { height: u8 },
    Built(Fill),
    Modified(Fill),
    Forced { height: u8 },
    Detached { height: u8 },
    Freed { height: u8, pages: usize },
    Requeued { height: u8, pages: usize },
    ScanStarted,
    Scanned { bytes: usize },
    LookupStarted,
    LookedUp { bytes: usize },
}

pub trait Page: Clone + 'static {
    fn bytes(&self) -> &[u8];
    fn domain(&self) -> Option<Domain>;
    fn decoding(&self) -> Decoding;
    fn keep_checked(&self);
    fn keep_decoding(&self, cache: &Rc<DecodeCache>);
}

pub trait Draft: 'static {
    fn bytes(&self) -> &[u8];
    fn bytes_mut(&mut self) -> &mut [u8];
}

pub trait Snapshot: 'static {
    type Page: Page;

    fn version(&self) -> Version;
    fn root(&self) -> Result<Option<Link>, Fault>;
    fn read(&self, link: &Link, reading: Reading) -> Operation<Self::Page>;
    fn preload(&self, link: &Link) -> Result<(), Fault>;
}

pub trait Pager: Keyring + Backlog + 'static {
    type Page: Page;
    type Draft: Draft;
    type Snapshot: Snapshot<Page = Self::Page>;

    fn recover(&self) -> Operation<()>;
    fn restore(&self) -> Result<Option<Root>, Fault>;
    fn start_backlog(&self, page: PageId) -> Result<(), Fault>;
    fn opened(&self);
    fn fail(&self, fault: Fault);
    fn observe(&self, observation: Observation);
    fn audit(&self) -> Operation<()>;

    fn block_size(&self) -> usize;
    fn usable_size(&self) -> usize;
    fn committed(&self) -> Version;
    fn oldest(&self) -> Version;
    fn retain_from(&self, version: Version) -> Result<(), Fault>;
    fn snapshot(&self, version: Version) -> Result<Self::Snapshot, Fault>;
    fn commit(&self, version: Version, root: &Root) -> Operation<()>;

    fn draft(&self, blocks: usize, height: u8) -> Self::Draft;
    fn copy(&self, page: &Self::Page) -> Self::Draft;
    fn seal(&self, draft: &mut Self::Draft, domain: Option<Domain>) -> Operation<()>;

    fn allocate(&self) -> Operation<PageId>;
    fn write(
        &self,
        purpose: Purpose,
        height: u8,
        link: &Link,
        parent: PageId,
        draft: Self::Draft,
    ) -> Result<(), Fault>;
    fn replace(
        &self,
        height: u8,
        id: PageId,
        parent: PageId,
        draft: Self::Draft,
        version: Version,
    ) -> Operation<PageId>;
    fn free(&self, id: PageId, version: Version) -> Result<(), Fault>;
    fn detach(&self, id: PageId, version: Version) -> Result<Option<PageId>, Fault>;
}
