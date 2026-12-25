use std::{
    cell::{Cell, OnceCell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::{Eventual, Settler},
    fault::Fault,
    host::Host,
    permits::{Permit, Permits},
    priority::Priority,
};

use crate::{
    binding::Shape,
    cleanup::Cleanup,
    commit::{Commit, Drain},
    disk::{BlockRead, BlockWrite, Disk, Storage},
    envelope::{self, Encoding, Envelope},
    faults::report_failure,
    geometry::Geometry,
    header::{CommitHeader, HEADER_BLOCK, QueueStates, RESERVED_PAGES},
    history::History,
    ids::{PageId, QueueId, Version},
    meter::{Access, Count, Origin},
    page::{Dimensions, Page},
    platform::Platform,
    queue::{Counts, End, Queue, Work},
    record::{ExtentUse, ExtentUses, Fate, PageIds, Remap, Remaps, Retired, Retirements},
    recovery::Recovery,
    remap::Remapped,
    settings::{Eviction, Settings},
    shelf::{Cache, Item, Shelf, Touch},
    space::Space,
    turns::{Rank, Turns},
    watch::sound,
};

const QUIET_FLUSHES: u32 = 2;

pub type PageQueue<F, C> = Rc<Queue<Pager<F>, C>>;

pub struct Queues<F: Platform> {
    pub free: PageQueue<F, PageIds>,
    pub free_extents: PageQueue<F, PageIds>,
    pub delayed: PageQueue<F, Retirements>,
    pub used_extents: PageQueue<F, ExtentUses>,
    pub remaps: PageQueue<F, Remaps>,
}

impl<F: Platform> Queues<F> {
    pub fn recover(pager: &Rc<Pager<F>>, states: &QueueStates) -> Self {
        Self {
            free: Queue::recover(pager, PageIds, &states.free),
            free_extents: Queue::recover(pager, PageIds, &states.free_extents),
            delayed: Queue::recover(pager, Retirements, &states.delayed),
            used_extents: Queue::recover(pager, ExtentUses, &states.used_extents),
            remaps: Queue::recover(pager, Remaps, &states.remaps),
        }
    }

    pub fn create(pager: &Rc<Pager<F>>) -> Self {
        let first = || pager.grow(1);
        let free = Queue::create(pager, PageIds, pager.new_queue(), Shape::Scattered, first());
        let delayed = Queue::create(
            pager,
            Retirements,
            pager.new_queue(),
            Shape::Scattered,
            first(),
        );
        let free_extents =
            Queue::create(pager, PageIds, pager.new_queue(), Shape::Scattered, first());
        let used_extents = Queue::create(
            pager,
            ExtentUses,
            pager.new_queue(),
            Shape::Scattered,
            first(),
        );
        let extent = pager.grow_extent();
        let remaps = Queue::create(pager, Remaps, pager.new_queue(), Shape::Extents, extent);
        used_extents.push(
            End::Back,
            ExtentUse {
                queue: remaps.id(),
                extent,
            },
        );
        Self {
            free,
            free_extents,
            delayed,
            used_extents,
            remaps,
        }
    }

    pub fn states(&self) -> QueueStates {
        QueueStates {
            free: self.free.state(),
            free_extents: self.free_extents.state(),
            used_extents: self.used_extents.state(),
            delayed: self.delayed.state(),
            remaps: self.remaps.state(),
        }
    }

    fn cancel(&self) {
        self.free.cancel();
        self.delayed.cancel();
        self.remaps.cancel();
        self.free_extents.cancel();
        self.used_extents.cancel();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Caching {
    Cached,
    Uncached,
}

#[derive(Clone, Copy, Debug)]
pub struct Request {
    pub origin: Origin,
    pub rank: Rank,
    pub caching: Caching,
    pub touch: Touch,
}

#[derive(Clone, Debug)]
pub enum Address {
    Single(PageId),
    Scattered(Vec<PageId>),
}

impl Address {
    fn first(&self) -> PageId {
        match self {
            Self::Single(page) => *page,
            Self::Scattered(pages) => pages[0],
        }
    }

    fn pages(&self) -> &[PageId] {
        match self {
            Self::Single(page) => std::slice::from_ref(page),
            Self::Scattered(pages) => pages,
        }
    }
}

struct Destination {
    ids: Vec<PageId>,
    block: usize,
    origin: Origin,
    rank: Rank,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pace {
    Thorough,
    Hurried,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disposal {
    Keep,
    Delete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Durability {
    Unborn,
    Established,
}

#[derive(Clone, Copy, Debug)]
pub struct Statistics {
    pub geometry: Geometry,
    pub page_count: i64,
    pub planned_pages: i64,
    pub committed: Version,
    pub free: Counts,
    pub free_extents: Counts,
    pub delayed: Counts,
    pub used_extents: Counts,
    pub remaps: Counts,
}

pub struct Header<P> {
    pub contents: CommitHeader,
    pub page: P,
}

impl<P: Page> Header<P> {
    fn copy(&self) -> Self {
        Self {
            contents: self.contents.clone(),
            page: self.page.duplicate(),
        }
    }
}

#[derive(Default)]
struct Background {
    recovery: Option<Eventual<()>>,
    commit: Option<Eventual<()>>,
    cleanup: Option<Eventual<()>>,
}

pub struct Pager<F: Platform> {
    pub(crate) platform: F,
    pub(crate) settings: Settings,
    pub(crate) disk: Rc<Disk<F>>,
    pub(crate) pages: Cache<F::Page>,
    pub(crate) extents: Cache<F::Page>,
    pub(crate) failure: Settler<()>,
    pub(crate) pace: Cell<Pace>,
    pub(crate) window: Cell<u64>,
    pub(crate) durability: Cell<Durability>,
    geometry: Cell<Geometry>,
    pending: RefCell<Option<Header<F::Page>>>,
    committed: RefCell<Option<Header<F::Page>>>,
    queues: OnceCell<Queues<F>>,
    remapped: RefCell<Remapped>,
    history: RefCell<History<F::Snapshot>>,
    operations: RefCell<Vec<Eventual<()>>>,
    background: RefCell<Background>,
    extent_reads: Rc<Permits<F::Host>>,
    extents_read: RefCell<Vec<Permit<F::Host>>>,
}

impl<F: Platform> Pager<F> {
    pub fn new(platform: F, settings: Settings, shelf: Rc<Shelf<F::Page>>) -> Rc<Self> {
        let turns = Turns::new(settings.io_slots, &settings.io_weights);
        Rc::new(Self {
            disk: Disk::new(
                platform.clone(),
                settings.storage,
                settings.growth_pages,
                turns,
            ),
            pages: Cache::new(shelf, settings.eviction_attempts),
            extents: Cache::new(Shelf::new(i64::MAX), settings.eviction_attempts),
            failure: Settler::default(),
            pace: Cell::new(Pace::Thorough),
            window: Cell::new(settings.cleanup_window),
            durability: Cell::new(Durability::Unborn),
            geometry: Cell::new(Geometry::new(HEADER_BLOCK, HEADER_BLOCK)),
            pending: RefCell::default(),
            committed: RefCell::default(),
            queues: OnceCell::new(),
            remapped: RefCell::default(),
            history: RefCell::default(),
            operations: RefCell::default(),
            background: RefCell::default(),
            extent_reads: Permits::new(platform.host().clone(), settings.concurrent_extent_reads),
            extents_read: RefCell::default(),
            platform,
            settings,
        })
    }

    pub fn start(self: &Rc<Self>) {
        let recovery = sound(Recovery(self.clone()).run(), &self.failure);
        self.background.borrow_mut().recovery = Some(recovery);
    }

    pub fn recovered(&self) -> Eventual<()> {
        let recovery = self.background.borrow().recovery.clone();
        recovery.unwrap_or_else(|| Eventual::settled(Err(Fault::CANCELLED)))
    }

    pub fn failure(&self) -> Eventual<()> {
        self.failure.eventual()
    }

    pub fn turns(&self) -> &Rc<Turns> {
        self.disk.turns()
    }

    pub fn geometry(&self) -> Geometry {
        self.geometry.get()
    }

    pub fn queues(&self) -> &Queues<F> {
        self.queues.get().expect("the pager has recovered")
    }

    pub fn page_count(&self) -> i64 {
        self.pending(|header| header.contents.page_count)
    }

    pub fn cached_pages(&self) -> usize {
        self.pages.count()
    }

    pub fn cached_extents(&self) -> usize {
        self.extents.count()
    }

    pub fn clear_extents(&self) {
        self.extents.clear();
    }

    pub fn statistics(&self) -> Option<Statistics> {
        let queues = self.queues.get()?;
        Some(self.pending(|header| Statistics {
            geometry: self.geometry(),
            page_count: header.contents.page_count,
            planned_pages: self.disk.planned_pages(),
            committed: header.contents.committed,
            free: queues.free.counts(),
            free_extents: queues.free_extents.counts(),
            delayed: queues.delayed.counts(),
            used_extents: queues.used_extents.counts(),
            remaps: queues.remaps.counts(),
        }))
    }

    pub fn new_queue(&self) -> QueueId {
        self.change(|header| {
            let id = QueueId(header.queue_count);
            header.queue_count += 1;
            id
        })
    }

    pub fn grow(&self, pages: u32) -> PageId {
        self.change(|header| {
            let id = PageId(header.page_count as u32);
            header.page_count += i64::from(pages);
            id
        })
    }

    pub fn grow_extent(&self) -> PageId {
        self.grow(self.geometry().extent_pages)
    }

    pub fn note_extent(&self, queue: QueueId, extent: PageId) {
        self.queues()
            .used_extents
            .push(End::Back, ExtentUse { queue, extent });
    }

    pub async fn extents_of(self: Rc<Self>, queue: QueueId) -> Result<Vec<PageId>, Fault> {
        let uses = self.queues().used_extents.clone().peek_all().await?;
        let complete = uses.len().saturating_sub(1);
        Ok(uses
            .into_iter()
            .take(complete)
            .skip(1)
            .filter(|used| used.queue == queue)
            .map(|used| used.extent)
            .collect())
    }

    pub fn oldest(&self) -> Version {
        self.pending
            .borrow()
            .as_ref()
            .map_or(Version::INVALID, |header| header.contents.oldest)
    }

    pub fn last_committed(&self) -> Version {
        self.committed
            .borrow()
            .as_ref()
            .map_or(Version::INVALID, |header| header.contents.committed)
    }

    pub fn commit_record(&self) -> Bytes {
        self.committed
            .borrow()
            .as_ref()
            .map_or_else(Bytes::new, |header| header.contents.record.clone())
    }

    pub fn effective_oldest(&self) -> Version {
        let committed = self.committed(|header| header.contents.oldest);
        committed.min(self.history.borrow().oldest())
    }

    pub fn set_oldest(&self, version: Version) -> Result<(), Fault> {
        let readable = self.pending(|header| header.contents.oldest..=header.contents.committed);
        match readable.contains(&version) {
            true => {
                self.change(|header| header.oldest = version);
                self.expire(version);
                Ok(())
            }
            false => Err(Fault::violated(
                "the oldest version advances to a committed version",
            )),
        }
    }

    pub fn snapshot_at(&self, version: Version) -> Option<F::Snapshot> {
        self.history.borrow().at(version)
    }

    pub fn commit(self: &Rc<Self>, version: Version, record: Bytes) -> Eventual<()> {
        match (
            self.committing().is_settled(),
            version > self.last_committed(),
        ) {
            (true, true) => self.start_commit(version, record),
            (false, _) => Eventual::settled(Err(Fault::violated("one commit runs at a time"))),
            (true, false) => Eventual::settled(Err(Fault::violated("versions only advance"))),
        }
    }

    fn start_commit(self: &Rc<Self>, version: Version, record: Bytes) -> Eventual<()> {
        let commit = Commit {
            pager: self.clone(),
            version,
            record,
        };
        let commit = sound(commit.run(), &self.failure);
        let earlier = self.background.borrow_mut().commit.replace(commit.clone());
        drop(earlier);
        commit
    }

    pub fn committing(&self) -> Eventual<()> {
        let commit = self.background.borrow().commit.clone();
        commit.unwrap_or_else(|| Eventual::ready(()))
    }

    pub fn cleaning(&self) -> Eventual<()> {
        let cleanup = self.background.borrow().cleanup.clone();
        cleanup.unwrap_or_else(|| Eventual::ready(()))
    }

    pub fn start_cleanup(self: &Rc<Self>) {
        let cleanup = sound(Cleanup::new(self.clone()).run(), &self.failure);
        let earlier = self.background.borrow_mut().cleanup.replace(cleanup);
        drop(earlier);
    }

    pub fn drain(self: Rc<Self>) -> Eventual<()> {
        Eventual::launch(Drain(self).run())
    }

    pub async fn flush_queues(self: Rc<Self>) -> Result<(), Fault> {
        let queues = self.queues();
        queues.remaps.clone().flush().await?;
        queues.free_extents.clone().flush().await?;
        queues.used_extents.clone().flush().await?;
        let mut quiet = 0;
        while quiet < QUIET_FLUSHES {
            let free = queues.free.clone().pre_flush().await?;
            let delayed = queues.delayed.clone().pre_flush().await?;
            quiet = match (free, delayed) {
                (Work::Finished, Work::Finished) => quiet + 1,
                (Work::Pending, _) | (_, Work::Pending) => 0,
            };
        }
        queues.free.finish_flush()?;
        queues.delayed.finish_flush()
    }

    pub async fn user_pages(self: Rc<Self>) -> Result<i64, Fault> {
        self.cleaning().await?;
        self.clone().flush_queues().await?;
        let statistics = self
            .statistics()
            .ok_or_else(|| Fault::violated("the pager has recovered"))?;
        let extent_pages = i64::from(statistics.geometry.extent_pages);
        let remap_pages = ((statistics.remaps.pages - 1) / extent_pages + 1) * extent_pages;
        Ok(statistics.page_count
            - RESERVED_PAGES
            - statistics.free.pages
            - statistics.free.records
            - statistics.delayed.pages
            - statistics.delayed.records
            - remap_pages
            - statistics.free_extents.pages
            - extent_pages * statistics.free_extents.records
            - statistics.used_extents.pages)
    }

    pub fn close(self: Rc<Self>, disposal: Disposal) {
        drop(Eventual::launch_regardless(self.shut_down(disposal)));
    }

    async fn shut_down(self: Rc<Self>, disposal: Disposal) -> Result<(), Fault> {
        self.failure.settle(Err(Fault::CANCELLED));
        self.platform
            .host()
            .pause(0.0, Priority::DEFAULT_DELAY)
            .await?;
        self.turns().halt();
        let background = self.background.take();
        [background.recovery, background.commit, background.cleanup]
            .into_iter()
            .flatten()
            .for_each(|work| work.cancel());
        self.disk.cancel_extension();
        self.operations
            .take()
            .into_iter()
            .for_each(|operation| operation.cancel());
        self.queues.get().into_iter().for_each(Queues::cancel);
        self.extents.clear();
        self.pages.clear();
        self.disk.close();
        if let (Disposal::Delete, Storage::File) = (disposal, self.disk.storage()) {
            let deleted = self.platform.delete(&self.settings.path).await;
            deleted.ok();
        }
        self.turns().dismiss();
        let extents_read = self.extents_read.take();
        drop(extents_read);
        let platform = self.platform.clone();
        drop(self);
        platform.closed();
        Ok(())
    }

    pub fn read(self: &Rc<Self>, address: Address, request: Request) -> Eventual<F::Page> {
        self.platform.observe(Access::Lookup, request.origin);
        match request.caching {
            Caching::Uncached => match self.pages.probe(address.first()) {
                Some(item) => {
                    self.platform.count(Count::ProbeHit);
                    item.content
                }
                None => {
                    self.platform.count(Count::ProbeMiss);
                    self.fetch(address, request.rank)
                }
            },
            Caching::Cached => self.read_cached(address, request),
        }
    }

    pub fn read_at(
        self: &Rc<Self>,
        page: PageId,
        version: Version,
        request: Request,
    ) -> Eventual<F::Page> {
        let physical = self.remapped.borrow().physical(page, version);
        match physical {
            Some(physical) => self.read(Address::Single(physical), request),
            None => Eventual::settled(Err(Fault::violated("a freed page is not read"))),
        }
    }

    fn read_cached(self: &Rc<Self>, address: Address, request: Request) -> Eventual<F::Page> {
        let first = address.first();
        let size = self.cached_size(address.pages());
        match self.pages.find(first, size, request.touch, &self.platform) {
            Some(item) => {
                self.platform.count(Count::CacheHit);
                self.platform.observe(Access::Hit, request.origin);
                item.content
            }
            None => {
                let content = self.fetch(address, request.rank);
                self.pages.fill(
                    first,
                    Item {
                        content: content.clone(),
                        writing: Eventual::ready(()),
                    },
                );
                self.platform.count(Count::CacheMiss);
                self.platform.observe(Access::Miss, request.origin);
                content
            }
        }
    }

    fn cached_size(&self, pages: &[PageId]) -> i64 {
        (pages.len() * self.geometry().page.physical) as i64
    }

    fn fetch(self: &Rc<Self>, address: Address, rank: Rank) -> Eventual<F::Page> {
        match address {
            Address::Single(page) => sound(
                self.clone().read_page(page, self.geometry().page, rank),
                &self.failure,
            ),
            Address::Scattered(pages) => {
                sound(self.clone().read_scattered(pages, rank), &self.failure)
            }
        }
    }

    pub async fn read_header(self: Rc<Self>, page: PageId) -> Result<F::Page, Fault> {
        self.read_page(page, Geometry::HEADER, Rank::HIGHEST).await
    }

    async fn read_page(
        self: Rc<Self>,
        id: PageId,
        dimensions: Dimensions,
        rank: Rank,
    ) -> Result<F::Page, Fault> {
        self.require_file()?;
        let page = self.platform.blank(dimensions);
        let reading = self.disk.read(BlockRead {
            landing: page.clone(),
            range: 0..dimensions.physical,
            offset: i64::from(id.0) * dimensions.physical as i64,
            rank,
        });
        reading.await?;
        match self.decipher(&page, id).await {
            Ok(()) => Ok(page),
            Err(fault) => {
                let fault = self.platform.excuse_page(fault);
                let severity = match id {
                    PageId::PRIMARY_HEADER | PageId::BACKUP_HEADER => Severity::Alarm,
                    _ => Severity::Error,
                };
                let physical = self.geometry().page.physical as i64;
                report_failure(
                    self.platform.host(),
                    fault,
                    Event::new(severity, c"RedwoodPageError")
                        .detail(c"Filename", self.settings.path.clone())
                        .detail(c"PageID", i64::from(id.0))
                        .detail(c"PageSize", physical)
                        .detail(c"Offset", i64::from(id.0) * physical),
                );
                Err(fault)
            }
        }
    }

    async fn read_scattered(
        self: Rc<Self>,
        pages: Vec<PageId>,
        rank: Rank,
    ) -> Result<F::Page, Fault> {
        self.require_file()?;
        let geometry = self.geometry();
        let block = geometry.page.physical;
        let page = self.platform.blank(geometry.block(pages.len()));
        let reads = pages
            .iter()
            .enumerate()
            .map(|(place, id)| {
                self.disk.read(BlockRead {
                    landing: page.clone(),
                    range: place * block..(place + 1) * block,
                    offset: i64::from(id.0) * block as i64,
                    rank,
                })
            })
            .collect();
        Eventual::all(reads).await?;
        match self.decipher(&page, pages[0]).await {
            Ok(()) => Ok(page),
            Err(fault) => {
                report_failure(
                    self.platform.host(),
                    fault,
                    Event::error(c"RedwoodPageError")
                        .detail(c"Filename", self.settings.path.clone())
                        .detail(c"PageIDs", listed(&pages))
                        .detail(c"PageSize", block),
                );
                Err(fault)
            }
        }
    }

    fn require_file(&self) -> Result<(), Fault> {
        match self.disk.storage() {
            Storage::File => Ok(()),
            Storage::Memory => Err(Fault::violated("a pager in memory reads no file")),
        }
    }

    async fn decipher(&self, page: &F::Page, id: PageId) -> Result<(), Fault> {
        page.reveal();
        let encoding = page.read(|bytes| -> Result<Encoding, Fault> {
            let envelope = Envelope::of(bytes)?;
            envelope.verify_header(id)?;
            Ok(envelope.encoding())
        })?;
        if encoding.hides_payload() {
            self.platform.unlock(page).await?;
        }
        envelope::open_payload(page, id)
    }

    pub fn update(self: &Rc<Self>, origin: Origin, ids: Vec<PageId>, page: F::Page) {
        let first = ids[0];
        let size = self.cached_size(&ids);
        let earlier = self
            .pages
            .find(first, size, Touch::Quiet, &self.platform)
            .and_then(|item| busy_with(&item));
        let pager = self.clone();
        let content = Eventual::ready(page.clone());
        let writing = match earlier {
            None => {
                let writing = self.write_pages(origin, ids, page);
                Eventual::launch(async move { writing.await })
            }
            Some(earlier) => Eventual::launch(async move {
                earlier.await?;
                pager.write_pages(origin, ids, page).await
            }),
        };
        self.pages.fill(first, Item { content, writing });
    }

    pub fn update_atomically(
        self: &Rc<Self>,
        origin: Origin,
        original: PageId,
        page: F::Page,
        version: Version,
    ) -> Eventual<PageId> {
        let allocation = self.clone().allocate();
        let pager = self.clone();
        Eventual::launch(async move {
            let id = allocation.await?;
            pager.update(origin, vec![id], page);
            pager.remap(Remap {
                version,
                original,
                fate: Fate::Moved(id),
            });
            Ok(original)
        })
    }

    pub fn detach(&self, page: PageId, version: Version) -> Result<PageId, Fault> {
        let latest = self.remapped.borrow().latest(page);
        match latest.map(|change| (change.fate, change.version == version)) {
            None => Ok(PageId::NONE),
            Some((Fate::Moved(replacement), same_version)) => {
                let fate = match same_version {
                    true => Fate::Freed,
                    false => Fate::Detached,
                };
                let remap = Remap {
                    version,
                    original: page,
                    fate,
                };
                self.remapped.borrow_mut().record(remap);
                self.queues().remaps.push(End::Back, remap);
                Ok(replacement)
            }
            Some((Fate::Freed | Fate::Detached, _)) => {
                Err(Fault::violated("only a moved page is detached"))
            }
        }
    }

    pub fn free(&self, page: PageId, version: Version) {
        let remapped = self.remapped.borrow().latest(page).is_some();
        match remapped {
            false => self.free_unmapped(page, version),
            true => self.remap(Remap {
                version,
                original: page,
                fate: Fate::Freed,
            }),
        }
    }

    pub fn free_unmapped(&self, page: PageId, version: Version) {
        match version < self.effective_oldest() {
            true => self.queues().free.push(End::Back, page),
            false => self
                .queues()
                .delayed
                .push(End::Back, Retired { version, page }),
        }
        self.prioritize(page);
    }

    fn remap(&self, remap: Remap) {
        self.queues().remaps.push(End::Back, remap);
        let previous = self
            .remapped
            .borrow()
            .latest(remap.original)
            .map_or(remap.original, |change| change.fate.page());
        self.prioritize(previous);
        self.remapped.borrow_mut().record(remap);
    }

    fn allocated(&self, page: PageId) -> Result<PageId, Fault> {
        match page.holds_data() {
            true => Ok(page),
            false => Err(Fault::violated("a header page is never allocated")),
        }
    }

    fn prioritize(&self, page: PageId) {
        match self.settings.eviction {
            Eviction::Usual => {}
            Eviction::UpdatedFirst => self.pages.prioritize(page),
        }
    }

    pub fn write_header(&self, id: PageId, page: F::Page) -> Eventual<()> {
        let destination = Destination {
            ids: vec![id],
            block: HEADER_BLOCK,
            origin: Origin::METADATA,
            rank: Rank::HIGHEST,
        };
        self.write(destination, page)
    }

    fn write_pages(&self, origin: Origin, ids: Vec<PageId>, page: F::Page) -> Eventual<()> {
        match ids.iter().all(|id| id.holds_data()) {
            true => {
                let destination = Destination {
                    ids,
                    block: self.geometry().page.physical,
                    origin,
                    rank: Rank::LOWEST,
                };
                self.write(destination, page)
            }
            false => self.expect_write(Eventual::settled(Err(Fault::violated(
                "only a header is written to a header page",
            )))),
        }
    }

    fn expect_write(&self, writing: Eventual<()>) -> Eventual<()> {
        self.operations.borrow_mut().push(writing.clone());
        writing
    }

    fn write(&self, destination: Destination, page: F::Page) -> Eventual<()> {
        let writing = match self.seal(&destination.ids, page) {
            Err(fault) => Eventual::settled(Err(fault)),
            Ok(page) => self.write_sealed(&destination, &page),
        };
        self.expect_write(writing)
    }

    fn write_sealed(&self, destination: &Destination, page: &F::Page) -> Eventual<()> {
        let block = destination.block;
        let mut writes: Vec<Eventual<()>> = destination
            .ids
            .iter()
            .enumerate()
            .map(|(place, id)| {
                self.disk.write(BlockWrite {
                    page: page.clone(),
                    range: place * block..(place + 1) * block,
                    id: *id,
                    origin: destination.origin,
                    rank: destination.rank,
                })
            })
            .collect();
        match writes.len() {
            1 => writes.remove(0),
            _ => Eventual::all(writes),
        }
    }

    fn seal(&self, ids: &[PageId], page: F::Page) -> Result<F::Page, Fault> {
        let version = self.last_committed().next();
        let time = self.platform.host().now();
        let encoding = page.write(|bytes| {
            envelope::stamp(bytes, ids[0], version, time);
            Envelope::of(bytes).map(|envelope| envelope.encoding())
        })?;
        let page = match encoding.hides_payload() {
            true => page.duplicate(),
            false => page,
        };
        envelope::seal(&page, ids[0])?;
        Ok(page)
    }

    pub async fn finish_writes(&self) -> Result<(), Fault> {
        let operations = self.operations.borrow().clone();
        Eventual::all(operations).await?;
        let finished = self.operations.take();
        drop(finished);
        Ok(())
    }

    pub fn recall(&self, remap: Remap) {
        self.remapped.borrow_mut().record(remap);
    }

    pub fn with_remapped<R>(&self, inspect: impl FnOnce(&mut Remapped) -> R) -> R {
        inspect(&mut self.remapped.borrow_mut())
    }

    pub fn expire(&self, before: Version) {
        while let Some(expired) = self.next_expired(before) {
            drop(expired);
        }
    }

    fn next_expired(&self, before: Version) -> Option<F::Snapshot> {
        self.history
            .borrow_mut()
            .expire(before, |snapshot| self.platform.is_idle(snapshot))
    }

    pub fn install_queues(&self, queues: Queues<F>) {
        let installed = self.queues.set(queues);
        assert!(installed.is_ok(), "the pager recovers once");
    }

    pub fn resize(&self, geometry: Geometry) {
        self.platform.resized(geometry.page.logical);
        self.disk.set_page_bytes(geometry.page.physical);
        self.geometry.set(geometry);
    }

    pub fn install_header(&self, header: Header<F::Page>) {
        self.pending.replace(Some(header));
    }

    pub fn pending<R>(&self, inspect: impl FnOnce(&Header<F::Page>) -> R) -> R {
        inspect(
            self.pending
                .borrow()
                .as_ref()
                .expect("the pager has recovered"),
        )
    }

    pub fn committed<R>(&self, inspect: impl FnOnce(&Header<F::Page>) -> R) -> R {
        inspect(
            self.committed
                .borrow()
                .as_ref()
                .expect("the pager has recovered"),
        )
    }

    pub fn change<R>(&self, change: impl FnOnce(&mut CommitHeader) -> R) -> R {
        change(
            &mut self
                .pending
                .borrow_mut()
                .as_mut()
                .expect("the pager has recovered")
                .contents,
        )
    }

    pub fn encode_header(&self) {
        self.pending(|header| {
            header.page.write(|bytes| {
                let payload = envelope::payload_range(bytes);
                header.contents.encode(&mut bytes[payload]);
            });
        });
    }

    pub fn settle_header(&self) {
        let committed = self.pending(Header::copy);
        let version = committed.contents.committed;
        let record = committed.contents.record.clone();
        self.committed.replace(Some(committed));
        let snapshot = self.platform.snapshot(version, &record);
        self.history.borrow_mut().add(version, snapshot);
    }

    async fn read_extent(self: Rc<Self>, id: PageId, size: usize) -> Result<F::Page, Fault> {
        let permit = self
            .extent_reads
            .clone()
            .take(1, Priority::DEFAULT_YIELD)
            .await?;
        self.extents_read.borrow_mut().push(permit);
        self.require_file()?;
        if self.platform.host().priority() > Priority::DISK_READ {
            self.platform.host().pause(0.0, Priority::DISK_READ).await?;
        }
        let extent = self.platform.blank(Dimensions {
            logical: size,
            physical: size,
        });
        let start = i64::from(id.0) * self.geometry().page.physical as i64;
        let step = self.settings.extent_read_size;
        let reads = (0..size)
            .step_by(step)
            .map(|offset| {
                self.platform.count(Count::DiskRead);
                self.disk.read(BlockRead {
                    landing: extent.clone(),
                    range: offset..(offset + step).min(size),
                    offset: start + offset as i64,
                    rank: Rank::HIGHEST,
                })
            })
            .collect();
        Eventual::all(reads).await?;
        Ok(extent)
    }

    fn extent_read_size(&self, extent: PageId) -> usize {
        let geometry = self.geometry();
        let pages = geometry.extent_pages;
        let (head, tail) = self.pending(|header| {
            let remaps = &header.contents.queues.remaps;
            (remaps.head.page, remaps.tail)
        });
        let holds_head = head >= extent && head.distance_from(extent) < pages;
        let holds_tail = tail.distance_from(extent) < pages;
        let wanted = match (holds_head, holds_tail) {
            (true, true) => tail.distance_from(head).saturating_add(1).min(pages),
            (true, false) => pages - head.distance_from(extent),
            (false, true) => tail.distance_from(extent) + 1,
            (false, false) => pages,
        };
        wanted as usize * geometry.page.physical
    }
}

impl<F: Platform> Space for Pager<F> {
    type Host = F::Host;
    type Page = F::Page;

    fn host(&self) -> &F::Host {
        self.platform.host()
    }

    fn pages_per_extent(&self) -> u32 {
        self.geometry().extent_pages
    }

    fn failure(&self) -> Eventual<()> {
        self.failure.eventual()
    }

    fn blank(&self) -> F::Page {
        self.platform.blank(self.geometry().page)
    }

    fn store(self: Rc<Self>, id: PageId, page: &F::Page) {
        self.update(Origin::METADATA, vec![id], page.clone());
    }

    fn load(self: Rc<Self>, id: PageId) -> Eventual<F::Page> {
        self.read(
            Address::Single(id),
            Request {
                origin: Origin::METADATA,
                rank: Rank::HIGHEST,
                caching: Caching::Cached,
                touch: Touch::Hit,
            },
        )
    }

    fn load_extent(self: Rc<Self>, id: PageId) -> Eventual<F::Page> {
        self.platform.observe(Access::Lookup, Origin::METADATA);
        match self.extents.probe(id) {
            Some(item) => item.content,
            None => {
                let size = self.extent_read_size(id);
                self.extents.find(id, 1, Touch::Hit, &self.platform);
                let content = sound(self.clone().read_extent(id, size), &self.failure);
                self.extents.fill(
                    id,
                    Item {
                        content: content.clone(),
                        writing: Eventual::ready(()),
                    },
                );
                self.platform.count(Count::CacheMiss);
                self.platform.observe(Access::Miss, Origin::METADATA);
                self.platform.observe(Access::Lookup, Origin::METADATA);
                content
            }
        }
    }

    fn leave_extent(&self) {
        let permit = self.extents_read.borrow_mut().pop();
        drop(permit);
    }

    fn page_of_extent(&self, extent: &F::Page, place: usize) -> Result<F::Page, Fault> {
        let page = self.geometry().page;
        let start = place * page.physical;
        extent.portion(start..start + page.logical)
    }

    fn condemn(&self, id: PageId, fault: Fault) -> Fault {
        let physical = self.geometry().page.physical as i64;
        let block = HEADER_BLOCK as i64;
        let first = i64::from(id.0) * physical / block;
        let blocks = first..first + (physical / block).max(1);
        let excused = self
            .platform
            .excuse_blocks(&self.settings.path, blocks, fault);
        let severity = match excused == fault {
            true => Severity::Error,
            false => Severity::Alarm,
        };
        self.platform.host().report(
            Event::new(severity, c"RedwoodChecksumFailed")
                .because(fault)
                .detail(c"PageID", i64::from(id.0))
                .detail(c"PageSize", physical)
                .detail(c"Offset", i64::from(id.0) * physical)
                .detail(c"Filename", self.settings.path.clone()),
        );
        excused
    }

    fn allocate(self: Rc<Self>) -> Eventual<PageId> {
        Eventual::launch(async move {
            let queues = self.queues();
            let page = match queues.free.pop(None).await? {
                Some(page) => page,
                None => {
                    let limit = Retired {
                        version: self.effective_oldest(),
                        page: PageId(0),
                    };
                    let retired = queues.delayed.pop(Some(limit)).await?;
                    retired.map_or_else(|| self.grow(1), |retired| retired.page)
                }
            };
            self.allocated(page)
        })
    }

    fn allocate_extent(self: Rc<Self>, queue: QueueId) -> Eventual<PageId> {
        Eventual::launch(async move {
            let free = self.queues().free_extents.pop(None).await?;
            let extent = self.allocated(free.unwrap_or_else(|| self.grow_extent()))?;
            self.note_extent(queue, extent);
            Ok(extent)
        })
    }

    fn recycle(self: Rc<Self>, id: PageId) {
        self.free(id, Version::ZERO);
    }

    fn recycle_extent(self: Rc<Self>, id: PageId) {
        self.queues().free_extents.push(End::Back, id);
        drop(Eventual::launch_regardless(async move {
            self.queues().used_extents.pop(None).await.map(|_| ())
        }));
    }
}

fn busy_with<P: Page>(item: &Item<P>) -> Option<Eventual<()>> {
    match (item.content.is_settled(), item.writing.is_settled()) {
        (false, _) => {
            let content = item.content.clone();
            Some(Eventual::launch(async move { content.await.map(|_| ()) }))
        }
        (true, false) => Some(item.writing.clone()),
        (true, true) => None,
    }
}

fn listed(pages: &[PageId]) -> String {
    pages
        .iter()
        .map(|page| page.0.to_string())
        .collect::<Vec<_>>()
        .join(" ")
}
