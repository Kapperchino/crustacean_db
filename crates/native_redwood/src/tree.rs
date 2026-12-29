use std::{
    cell::{Cell, OnceCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_redwood_pager::{
    binding::Shape,
    envelope::{Kind, PLAIN_OVERHEAD, payload_range, prepare, trace},
    ids,
    journal::{Operations, Pages},
    meter::{Level, Origin, Reason},
    page::{Dimensions, Page as Leaf},
    pager::{self, Address, Request},
    platform::Platform,
    queue::{End, Queue},
    record::{Codec, Decoded, Family},
    shelf::Touch,
    space::Space,
    turns::Rank,
};
use crustacean_redwood_tree::{
    decoded::DecodeCache,
    foundation::{Encoding, Foundation, Header, Mode, Objection, Site as Building, Wishes, lay},
    link::{Link, PageId},
    node::Node,
    pager::{
        Backlog, Caching, Decoding, Domain, Domains, Draft, Fill, Keyring, Observation, Page,
        Pager, Purpose, Reading, Retired, Root, Snapshot, Territory, Urgency,
    },
};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Operation,
    promise::{Promise, Promised},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    ground::{Ground, Moment, Site},
    header::TreeHeader,
    leaf::{Insight, NativePage},
};

const EVERYONE: Domain = Domain(-2);
const INVALID_VERSION: Fault = Fault::genuine(ErrorCode::VERSION_INVALID);
const FIXED_RECORD: usize = 10;
const PAGE_ID: usize = 4;

pub type NativePager<G> = pager::Pager<Site<G>>;

fn physical(id: PageId) -> ids::PageId {
    ids::PageId(id.0)
}

fn logical(id: ids::PageId) -> PageId {
    PageId(id.0)
}

fn paged(version: Version) -> ids::Version {
    ids::Version(version.0)
}

fn origin(purpose: Purpose, height: u8) -> Origin {
    Origin {
        reason: Reason(purpose as u32),
        level: Level(u32::from(height)),
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Retirements;

impl Codec for Retirements {
    type Record = Retired;

    fn family(&self) -> Family {
        Family(4)
    }

    fn size(&self, record: &Retired) -> usize {
        FIXED_RECORD + record.link.ids().len() * PAGE_ID
    }

    fn encode(&self, record: &Retired, room: &mut [u8]) {
        let ids = record.link.ids();
        room[0] = record.height;
        room[1..9].copy_from_slice(&record.version.0.to_le_bytes());
        room[9] = ids.len() as u8;
        let places = room[FIXED_RECORD..].chunks_exact_mut(PAGE_ID);
        std::iter::zip(places, ids).for_each(|(place, id)| {
            place.copy_from_slice(&id.0.to_le_bytes());
        });
    }

    fn decode(&self, bytes: &[u8]) -> Option<Decoded<Retired>> {
        let version = bytes.get(1..)?.first_chunk()?;
        let count = usize::from(*bytes.get(9)?);
        let size = FIXED_RECORD + count * PAGE_ID;
        let (ids, _) = bytes.get(FIXED_RECORD..size)?.as_chunks::<PAGE_ID>();
        let ids = ids.iter().map(|id| PageId(u32::from_le_bytes(*id)));
        Some(Decoded {
            record: Retired {
                height: bytes[0],
                version: Version(i64::from_le_bytes(*version)),
                link: Link::new(ids.collect())?,
            },
            size,
        })
    }

    fn exceeds(&self, record: &Retired, limit: &Retired) -> bool {
        record.version > limit.version
    }
}

impl Page for NativePage {
    fn bytes(&self) -> &[u8] {
        self.payload()
    }

    fn domain(&self) -> Option<Domain> {
        None
    }

    fn decoding(&self) -> Decoding {
        match self.insight() {
            Insight::Unchecked => Decoding::Unchecked,
            Insight::Checked => Decoding::Checked,
            Insight::Kept(cache) => Decoding::Kept(cache),
        }
    }

    fn keep_checked(&self) {
        self.learn(Insight::Checked);
    }

    fn keep_decoding(&self, cache: &Rc<DecodeCache>) {
        self.learn(Insight::Kept(cache.clone()));
    }
}

pub struct NativeDraft {
    dimensions: Dimensions,
    raw: Vec<u8>,
    insight: Insight,
}

impl NativeDraft {
    fn finished(mut self, id: PageId, parent: PageId) -> NativePage {
        let logical = self.dimensions.logical;
        trace(&mut self.raw[..logical], physical(id), physical(parent));
        let page = NativePage::holding(self.dimensions, self.raw);
        page.learn(self.insight);
        page
    }
}

impl Draft for NativeDraft {
    fn bytes(&self) -> &[u8] {
        let page = &self.raw[..self.dimensions.logical];
        &page[payload_range(page)]
    }

    fn bytes_mut(&mut self) -> &mut [u8] {
        let page = &mut self.raw[..self.dimensions.logical];
        let payload = payload_range(page);
        &mut page[payload]
    }
}

pub struct NativeSnapshot<G: Ground> {
    pager: Rc<NativePager<G>>,
    site: Site<G>,
    moment: Rc<Moment>,
}

impl<G: Ground> NativeSnapshot<G> {
    fn request(&self, reading: Reading, touch: Touch) -> Request {
        let Urgency(rank) = reading.urgency;
        Request {
            origin: origin(reading.purpose, reading.height),
            rank: Rank(usize::from(rank)),
            caching: match reading.caching {
                Caching::Keep => pager::Caching::Cached,
                Caching::Bypass => pager::Caching::Uncached,
            },
            touch,
        }
    }

    fn fetch(&self, link: &Link, request: Request) -> Operation<NativePage> {
        let page = match link.only() {
            Some(id) => self
                .pager
                .read_at(physical(id), self.moment.version, request),
            None => {
                let ids = link.ids().iter().copied().map(physical).collect();
                self.pager.read(Address::Scattered(ids), request)
            }
        };
        page.into_future().boxed_local()
    }
}

impl<G: Ground> Snapshot for NativeSnapshot<G> {
    type Page = NativePage;

    fn version(&self) -> Version {
        Version(self.moment.version.0)
    }

    fn root(&self) -> Result<Option<Link>, Fault> {
        let known = self.moment.root.get().cloned();
        match (known, self.moment.record.is_empty()) {
            (Some(root), _) => Ok(root),
            (None, true) => Ok(None),
            (None, false) => {
                let root = TreeHeader::parse(self.moment.record.clone())?.link();
                Ok(self.moment.root.get_or_init(|| root).clone())
            }
        }
    }

    fn read(&self, link: &Link, reading: Reading) -> Operation<NativePage> {
        let site = self.site.clone();
        let extra = link.blocks() as u32 - 1;
        let page = self.fetch(link, self.request(reading, Touch::Hit));
        async move {
            let page = page.await?;
            let height = usize::from(Node::new(page.payload()).height());
            site.change(|tally| {
                let pages = tally.at_height(height);
                pages.reads = pages.reads.wrapping_add(1);
                pages.extent_reads = pages.extent_reads.wrapping_add(extra);
            });
            Ok(page)
        }
        .boxed_local()
    }

    fn preload(&self, link: &Link) -> Result<(), Fault> {
        let extra = link.blocks() as u32 - 1;
        self.site.change(|tally| {
            let known = &mut tally.operations;
            known.preloads = known.preloads.wrapping_add(1);
            known.extent_preloads = known.extent_preloads.wrapping_add(extra);
        });
        let reading = Reading {
            purpose: Purpose::Prefetch,
            height: 0,
            urgency: Urgency::LEAF,
            caching: Caching::Keep,
        };
        drop(self.fetch(link, self.request(reading, Touch::Quiet)));
        Ok(())
    }
}

pub struct NativeTree<G: Ground> {
    pub pager: Rc<NativePager<G>>,
    site: Site<G>,
    wishes: Wishes,
    mode: Cell<Mode>,
    announced: Promise<Mode>,
    failed: Promise<()>,
    backlog: OnceCell<Rc<Queue<NativePager<G>, Retirements>>>,
    stored: OnceCell<TreeHeader>,
}

impl<G: Ground> NativeTree<G> {
    pub fn new(pager: Rc<NativePager<G>>, site: Site<G>, wishes: Wishes) -> Self {
        Self {
            pager,
            site,
            wishes,
            mode: Cell::new(Mode::Disabled),
            announced: Promise::default(),
            failed: Promise::default(),
            backlog: OnceCell::new(),
            stored: OnceCell::new(),
        }
    }

    pub fn mode(&self) -> Promised<Mode> {
        self.announced.promised()
    }

    pub fn failure(&self) -> Promised<()> {
        self.failed.promised()
    }

    fn host(&self) -> &G {
        self.site.host()
    }

    fn backlog(&self) -> &Rc<Queue<NativePager<G>, Retirements>> {
        self.backlog.get().expect("an opened tree has its backlog")
    }

    fn dimensions(&self, blocks: usize) -> Dimensions {
        let Dimensions { logical, physical } = self.pager.geometry().page;
        Dimensions {
            logical: logical * blocks,
            physical: physical * blocks,
        }
    }

    fn described(&self, event: Event) -> Event {
        let counts = self.backlog().counts();
        let per_page = match counts.pages {
            ..=0 => 0.0,
            pages => counts.records as f64 / pages as f64,
        };
        event
            .detail(c"LazyClearQueueRecords", counts.records)
            .detail(c"LazyClearQueuePages", counts.pages)
            .detail(c"LazyClearQueueRecordsPerPage", per_page)
    }

    fn filled(&self, fill: Fill, count: impl FnOnce(&mut Counted<'_>)) {
        self.site.change(|tally| {
            let pages = tally.at_height(usize::from(fill.height));
            count(&mut Counted {
                pages,
                extra: fill.blocks as u32 - 1,
            });
        });
    }
}

struct Counted<'a> {
    pages: &'a mut Pages,
    extra: u32,
}

impl<G: Ground> Keyring for NativeTree<G> {
    fn domains(&self) -> Domains {
        Domains::Shared
    }

    fn default_domain(&self) -> Domain {
        EVERYONE
    }

    fn territory(&self, _key: &[u8]) -> Territory {
        Territory {
            domain: EVERYONE,
            prefix: 0,
        }
    }
}

impl<G: Ground> Backlog for NativeTree<G> {
    fn pop(&self) -> Operation<Option<Retired>> {
        self.backlog().pop(None).into_future().boxed_local()
    }

    fn push_back(&self, retired: &Retired) -> Result<(), Fault> {
        self.backlog().push(End::Back, retired.clone());
        Ok(())
    }

    fn push_front(&self, retired: &Retired) -> Result<(), Fault> {
        self.backlog().push(End::Front, retired.clone());
        Ok(())
    }

    fn flush(&self) -> Operation<()> {
        self.backlog().clone().flush().boxed_local()
    }
}

impl<G: Ground> Building for NativeTree<G> {
    fn header(&self) -> Result<Option<Header>, Fault> {
        let record: Bytes = self.pager.commit_record();
        match record.is_empty() {
            true => Ok(None),
            false => {
                let stored = TreeHeader::parse(record)?;
                let header = Header {
                    format: stored.format,
                    mode: Mode::parse(stored.mode.mode).unwrap_or(Mode::Disabled),
                    encoding: Encoding::parse(u32::from(stored.encoding)),
                };
                self.stored.get_or_init(|| stored);
                Ok(Some(header))
            }
        }
    }

    fn wishes(&self) -> Wishes {
        self.wishes
    }

    fn announce(&self, mode: Mode) {
        self.announced.settle(Ok(mode));
    }

    fn report(&self, objection: Objection) {
        let (severity, kind) = match objection {
            Objection::UnknownFormat => (Severity::Warning, c"RedwoodBTreeVersionUnsupported"),
            Objection::OtherMode => (Severity::Alarm, c"RedwoodBTreeEncryptionModeMismatched"),
            Objection::OtherEncoding => (Severity::Warning, c"RedwoodBTreeUnexpectedEncodingType"),
            Objection::Unfit { .. } => (
                Severity::Alarm,
                c"RedwoodBTreeMismatchEncryptionModeAndEncodingType",
            ),
        };
        let event = Event::new(severity, kind).detail(c"InstanceName", self.site.path().to_owned());
        self.host().report(event);
    }

    fn adopt(&self, mode: Mode, encoding: Encoding) -> Result<(), Fault> {
        self.mode.set(mode);
        match encoding {
            Encoding::Checksum => Ok(()),
            Encoding::Xor | Encoding::Aes | Encoding::AuthenticatedAes => {
                Err(Fault::genuine(ErrorCode::ENCRYPT_MODE_MISMATCH))
            }
        }
    }

    fn begin(&self) {}

    fn resume(&self) -> Result<(), Fault> {
        let stored = self.stored.get().expect("a resumed tree has its header");
        let state = (&stored.backlog).into();
        self.backlog
            .get_or_init(|| Queue::recover(&self.pager, Retirements, &state));
        Ok(())
    }
}

impl<G: Ground> Pager for NativeTree<G> {
    type Page = NativePage;
    type Draft = NativeDraft;
    type Snapshot = NativeSnapshot<G>;

    fn recover(&self) -> Operation<()> {
        self.pager.recovered().into_future().boxed_local()
    }

    fn restore(&self) -> Result<Option<Root>, Fault> {
        match lay(self)? {
            Foundation::New => Ok(None),
            Foundation::Existing => {
                let stored = self.stored.get().expect("a stored tree has its header");
                let ids = stored.root.iter().copied().map(PageId).collect();
                Root::stored(stored.height, ids).map(Some)
            }
        }
    }

    fn start_backlog(&self, page: PageId) -> Result<(), Fault> {
        let id = self.pager.new_queue();
        self.backlog.get_or_init(|| {
            Queue::create(
                &self.pager,
                Retirements,
                id,
                Shape::Scattered,
                physical(page),
            )
        });
        Ok(())
    }

    fn opened(&self) {
        let existing = i64::from(!self.pager.commit_record().is_empty());
        let event = Event::info(c"RedwoodRecoveredBTree")
            .detail(c"FileName", self.site.path().to_owned())
            .detail(c"OpenedExisting", existing)
            .detail(c"LatestVersion", self.pager.last_committed().0);
        self.host().report(self.described(event));
    }

    fn fail(&self, fault: Fault) {
        self.failed.settle(Err(fault));
    }

    fn observe(&self, observation: Observation) {
        let count = |change: fn(&mut Operations)| {
            self.site.change(|tally| change(&mut tally.operations));
        };
        let at = |height: u8, change: &dyn Fn(&mut Pages)| {
            self.site
                .change(|tally| change(tally.at_height(usize::from(height))));
        };
        match observation {
            Observation::Committed => count(|known| known.commits += 1),
            Observation::ScanStarted => count(|known| known.range_gets += 1),
            Observation::LookupStarted => count(|known| known.gets += 1),
            Observation::Started { height } => at(height, &|pages| pages.commit_starts += 1),
            Observation::Forced { height } => at(height, &|pages| pages.forced_updates += 1),
            Observation::Detached { height } => at(height, &|pages| pages.detached_children += 1),
            Observation::Built(fill) => self.filled(fill, |counted| {
                counted.pages.builds += 1;
                counted.pages.extent_builds += counted.extra;
            }),
            Observation::Modified(fill) => self.filled(fill, |counted| {
                counted.pages.modifications += 1;
                counted.pages.extent_modifications += counted.extra;
            }),
            Observation::Freed { height, pages: ids } => at(height, &|pages| {
                pages.lazy_frees += 1;
                pages.extent_lazy_frees += ids as u32 - 1;
            }),
            Observation::Requeued { height, pages: ids } => at(height, &|pages| {
                pages.lazy_requeues += 1;
                pages.extent_lazy_requeues += ids as u32 - 1;
            }),
            Observation::Scanned { .. } | Observation::LookedUp { .. } => {}
        }
    }

    fn audit(&self) -> Operation<()> {
        let counts = self.backlog().counts();
        let is_drained = (counts.records, counts.pages) == (0, 1);
        let (pager, host) = (self.pager.clone(), self.host().clone());
        let event = Event::info(c"RedwoodDestructiveSanityCheck");
        let event = self.described(self.site.described(event));
        async move {
            let expect =
                |holds: bool, what| holds.then_some(()).ok_or_else(|| Fault::violated(what));
            expect(is_drained, "a cleared tree has no backlog")?;
            pager.clone().drain().into_future().await?;
            host.report(event);
            let pages = pager.user_pages().await?;
            expect(pages == 2, "a cleared tree keeps its root and its backlog")
        }
        .boxed_local()
    }

    fn block_size(&self) -> usize {
        self.pager.geometry().page.logical
    }

    fn usable_size(&self) -> usize {
        self.block_size() - PLAIN_OVERHEAD
    }

    fn committed(&self) -> Version {
        Version(self.pager.last_committed().0)
    }

    fn oldest(&self) -> Version {
        Version(self.pager.oldest().0)
    }

    fn retain_from(&self, version: Version) -> Result<(), Fault> {
        self.pager.set_oldest(paged(version))
    }

    fn snapshot(&self, version: Version) -> Result<NativeSnapshot<G>, Fault> {
        let moment = self.pager.snapshot_at(paged(version));
        moment.ok_or(INVALID_VERSION).map(|moment| NativeSnapshot {
            pager: self.pager.clone(),
            site: self.site.clone(),
            moment,
        })
    }

    fn commit(&self, version: Version, root: &Root) -> Operation<()> {
        let state = self.backlog().state();
        let encoding = Encoding::Checksum as u8;
        let header = TreeHeader::describing(root, state, encoding, self.mode.get() as u32);
        let committed = self.pager.commit(paged(version), header.encoded());
        committed.into_future().boxed_local()
    }

    fn draft(&self, blocks: usize, height: u8) -> NativeDraft {
        let dimensions = self.dimensions(blocks);
        let mut raw = vec![0; dimensions.physical];
        let kind = match blocks {
            1 => Kind::Node,
            _ => Kind::WideNode,
        };
        prepare(&mut raw[..dimensions.logical], kind, height);
        NativeDraft {
            dimensions,
            raw,
            insight: Insight::Unchecked,
        }
    }

    fn copy(&self, page: &NativePage) -> NativeDraft {
        let dimensions = page.dimensions();
        NativeDraft {
            dimensions,
            raw: page.copied(0..dimensions.physical),
            insight: page.insight(),
        }
    }

    fn seal(&self, _draft: &mut NativeDraft, _domain: Option<Domain>) -> Operation<()> {
        Promised::settled(Ok(())).boxed_local()
    }

    fn allocate(&self) -> Operation<PageId> {
        let allocated = self.pager.clone().allocate().into_future();
        allocated.map_ok(logical).boxed_local()
    }

    fn write(
        &self,
        purpose: Purpose,
        height: u8,
        link: &Link,
        parent: PageId,
        draft: NativeDraft,
    ) -> Result<(), Fault> {
        let page = draft.finished(link.first(), parent);
        let ids = link.ids().iter().copied().map(physical).collect();
        self.pager.update(origin(purpose, height), ids, page);
        Ok(())
    }

    fn replace(
        &self,
        height: u8,
        id: PageId,
        parent: PageId,
        draft: NativeDraft,
        version: Version,
    ) -> Operation<PageId> {
        let page = draft.finished(id, parent);
        let origin = origin(Purpose::Commit, height);
        let replaced = self
            .pager
            .update_atomically(origin, physical(id), page, paged(version));
        replaced.into_future().map_ok(logical).boxed_local()
    }

    fn free(&self, id: PageId, version: Version) -> Result<(), Fault> {
        self.pager.free(physical(id), paged(version));
        Ok(())
    }

    fn detach(&self, id: PageId, version: Version) -> Result<Option<PageId>, Fault> {
        let detached = self.pager.detach(physical(id), paged(version))?;
        Ok(detached.exists().then(|| logical(detached)))
    }
}
