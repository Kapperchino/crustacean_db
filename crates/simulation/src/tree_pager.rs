use crustacean_exported::exported;
use std::{ffi::c_void, future::ready, mem::ManuallyDrop, ptr::NonNull, rc::Rc};

use crustacean_core::version::Version;
use crustacean_redwood_tree::{
    decoded::DecodeCache,
    foundation::{
        Authentication, Encoding, Foundation, Header, Mode, Objection, Site, Wishes, World, lay,
    },
    link::{Link, PageId},
    pager::{
        Backlog, Caching, Decoding, Domain, Domains, Draft, Fill, Keyring, Observation, Page,
        Pager, Purpose, Reading, Retired, Root, Snapshot, Territory,
    },
};
use crustacean_runtime::{
    fault::{Fault, Origin},
    host::Operation,
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawOperation, finished, started},
    memory::{Items, flagged},
};

#[repr(C)]
pub struct RawHost {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawSnapshot {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct RawPage {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawRoot {
    height: u32,
    ids: Items<PageId>,
}

impl RawRoot {
    fn blank() -> Self {
        Self {
            height: 0,
            ids: Items::from([].as_slice()),
        }
    }
}

#[derive(Clone, Copy, Default)]
#[repr(C)]
struct RawHeader {
    format: u32,
    mode: u32,
    encoding: u32,
}

#[derive(Clone, Copy, Default)]
#[repr(C)]
struct RawWishes {
    mode: u32,
    encoding: u32,
    is_authenticated: i32,
    is_simulated: i32,
    is_restarted: i32,
    seed: u64,
}

impl RawWishes {
    fn world(&self) -> World {
        let origin = flagged(self.is_restarted, Origin::Injected, Origin::Genuine);
        let seed = self.seed;
        flagged(
            self.is_simulated,
            World::Simulated { seed, origin },
            World::Real,
        )
    }
}

#[repr(C)]
struct RawDecoding {
    is_checked: i32,
    cache: *const c_void,
}

#[repr(C)]
struct RawRetired {
    version: i64,
    height: u32,
    ids: Items<PageId>,
}

#[repr(C)]
struct RawTerritory {
    domain: i64,
    prefix: usize,
}

#[repr(C)]
struct RawReading {
    reason: u32,
    height: u32,
    priority: i32,
    is_cacheable: i32,
}

#[derive(Clone, Copy)]
#[repr(C)]
struct Payload {
    first: *mut u8,
    count: usize,
}

#[derive(Clone, Copy, Default)]
#[repr(C)]
struct RawFill {
    blocks: i64,
    used: f64,
    stored: f64,
    records: i64,
    bytes: i64,
}

impl RawFill {
    fn of_pages(pages: usize) -> Self {
        Self {
            blocks: pages as i64,
            ..Self::default()
        }
    }

    fn of_bytes(bytes: usize) -> Self {
        Self {
            bytes: bytes as i64,
            ..Self::default()
        }
    }
}

impl From<Fill> for RawFill {
    fn from(fill: Fill) -> Self {
        Self {
            blocks: fill.blocks as i64,
            used: fill.used,
            stored: fill.stored,
            records: fill.records as i64,
            bytes: fill.record_bytes as i64,
        }
    }
}

#[derive(Clone, Copy)]
#[repr(u32)]
enum Tally {
    Committed,
    Started,
    Built,
    Modified,
    Forced,
    Detached,
    Freed,
    Requeued,
    ScanStarted,
    Scanned,
    LookupStarted,
    LookedUp,
}

type Host = *mut RawHost;

unsafe extern "C-unwind" {
    fn crustacean_tree_pager_recover(host: Host) -> *mut RawOperation;
    fn crustacean_tree_pager_header(host: Host, header: *mut RawHeader) -> Outcome;
    fn crustacean_tree_pager_wishes(host: Host, wishes: *mut RawWishes);
    fn crustacean_tree_pager_announce(host: Host, mode: Mode);
    fn crustacean_tree_pager_report_format(host: Host);
    fn crustacean_tree_pager_report_mode(host: Host);
    fn crustacean_tree_pager_report_encoding(host: Host);
    fn crustacean_tree_pager_report_unfit(host: Host, required: Encoding, actual: Encoding);
    fn crustacean_tree_pager_adopt(host: Host, mode: Mode, encoding: Encoding) -> Outcome;
    fn crustacean_tree_pager_begin(host: Host);
    fn crustacean_tree_pager_resume(host: Host) -> Outcome;
    fn crustacean_tree_pager_root(host: Host, root: *mut RawRoot);
    fn crustacean_tree_pager_start_backlog(host: Host, page: PageId) -> Outcome;
    fn crustacean_tree_pager_opened(host: Host);
    fn crustacean_tree_pager_fail(host: Host, fault: Outcome);
    fn crustacean_tree_pager_audit(host: Host) -> *mut RawOperation;
    fn crustacean_tree_pager_block_size(host: Host) -> usize;
    fn crustacean_tree_pager_usable_size(host: Host) -> usize;
    fn crustacean_tree_pager_committed(host: Host) -> i64;
    fn crustacean_tree_pager_oldest(host: Host) -> i64;
    fn crustacean_tree_pager_retain_from(host: Host, version: i64) -> Outcome;
    fn crustacean_tree_pager_commit(
        host: Host,
        version: i64,
        root: *const RawRoot,
    ) -> *mut RawOperation;
    fn crustacean_tree_snapshot_open(
        host: Host,
        version: i64,
        outcome: *mut Outcome,
    ) -> *mut RawSnapshot;
    fn crustacean_tree_snapshot_release(snapshot: *mut RawSnapshot);
    fn crustacean_tree_snapshot_version(snapshot: *const RawSnapshot) -> i64;
    fn crustacean_tree_snapshot_root(
        snapshot: *mut RawSnapshot,
        ids: *mut Items<PageId>,
    ) -> Outcome;
    fn crustacean_tree_snapshot_read(
        snapshot: *mut RawSnapshot,
        ids: Items<PageId>,
        reading: *const RawReading,
    ) -> *mut RawOperation;
    fn crustacean_tree_snapshot_preload(snapshot: *mut RawSnapshot, ids: Items<PageId>) -> Outcome;
    fn crustacean_tree_page_retain(page: *const RawPage);
    fn crustacean_tree_page_release(page: *const RawPage);
    fn crustacean_tree_page_view(page: *const RawPage) -> Payload;
    fn crustacean_tree_page_domain(host: Host, page: *const RawPage, domain: *mut i64) -> Outcome;
    fn crustacean_tree_page_decoding(page: *const RawPage) -> RawDecoding;
    fn crustacean_tree_page_keep_decoding(page: *const RawPage, cache: *const c_void);
    fn crustacean_tree_draft_open(host: Host, blocks: usize, height: u32) -> *mut RawPage;
    fn crustacean_tree_draft_copy(page: *const RawPage) -> *mut RawPage;
    fn crustacean_tree_draft_seal(
        host: Host,
        draft: *mut RawPage,
        domain: *const i64,
    ) -> *mut RawOperation;
    fn crustacean_tree_pager_allocate(host: Host) -> *mut RawOperation;
    fn crustacean_tree_pager_write(
        host: Host,
        reason: u32,
        height: u32,
        ids: Items<PageId>,
        parent: PageId,
        draft: *mut RawPage,
    ) -> Outcome;
    fn crustacean_tree_pager_replace(
        host: Host,
        height: u32,
        id: PageId,
        parent: PageId,
        draft: *mut RawPage,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_tree_pager_free(host: Host, id: PageId, version: i64) -> Outcome;
    fn crustacean_tree_pager_detach(host: Host, id: PageId, version: i64) -> Outcome;
    fn crustacean_tree_backlog_pop(host: Host) -> *mut RawOperation;
    fn crustacean_tree_backlog_push_back(host: Host, retired: *const RawRetired) -> Outcome;
    fn crustacean_tree_backlog_push_front(host: Host, retired: *const RawRetired) -> Outcome;
    fn crustacean_tree_backlog_flush(host: Host) -> *mut RawOperation;
    fn crustacean_tree_retired_view(entry: *const RawEntry) -> RawRetired;
    fn crustacean_tree_retired_drop(entry: *mut RawEntry);
    fn crustacean_tree_keyring_separates(host: Host) -> i32;
    fn crustacean_tree_keyring_default(host: Host) -> i64;
    fn crustacean_tree_keyring_territory(host: Host, key: Items<u8>) -> RawTerritory;
    fn crustacean_tree_pager_observe(tally: Tally, height: u32, fill: *const RawFill);
}

#[repr(C)]
struct RawEntry {
    opaque: [u8; 0],
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tree_decoding_release(cache: *const DecodeCache) {
    drop(unsafe { Rc::from_raw(cache) });
}

struct PageHandle(NonNull<RawPage>);

impl PageHandle {
    fn received(page: *mut RawPage) -> Self {
        Self(NonNull::new(page).expect("the pager delivers a page"))
    }

    fn as_ptr(&self) -> *mut RawPage {
        self.0.as_ptr()
    }

    fn into_raw(self) -> *mut RawPage {
        ManuallyDrop::new(self).as_ptr()
    }

    fn payload(&self) -> Payload {
        unsafe { crustacean_tree_page_view(self.as_ptr()) }
    }
}

impl Clone for PageHandle {
    fn clone(&self) -> Self {
        unsafe { crustacean_tree_page_retain(self.as_ptr()) };
        Self(self.0)
    }
}

impl Drop for PageHandle {
    fn drop(&mut self) {
        unsafe { crustacean_tree_page_release(self.as_ptr()) };
    }
}

#[derive(Clone)]
pub struct FlowPage {
    handle: PageHandle,
    payload: Payload,
    domain: Option<Domain>,
}

impl FlowPage {
    fn received(host: Host, page: *mut RawPage) -> Result<Self, Fault> {
        let handle = PageHandle::received(page);
        let mut domain = 0;
        let domains = unsafe { crustacean_tree_page_domain(host, page, &mut domain) }.result()?;
        Ok(Self {
            payload: handle.payload(),
            handle,
            domain: (domains != 0).then_some(Domain(domain)),
        })
    }

    pub fn as_ptr(&self) -> *const RawPage {
        self.handle.as_ptr()
    }
}

impl Page for FlowPage {
    fn bytes(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.payload.first, self.payload.count) }
    }

    fn domain(&self) -> Option<Domain> {
        self.domain
    }

    fn decoding(&self) -> Decoding {
        let decoding = unsafe { crustacean_tree_page_decoding(self.as_ptr()) };
        let cache = decoding.cache.cast::<DecodeCache>();
        match (decoding.is_checked, cache.is_null()) {
            (0, _) => Decoding::Unchecked,
            (_, true) => Decoding::Checked,
            (_, false) => Decoding::Kept(unsafe {
                Rc::increment_strong_count(cache);
                Rc::from_raw(cache)
            }),
        }
    }

    fn keep_checked(&self) {
        unsafe { crustacean_tree_page_keep_decoding(self.as_ptr(), std::ptr::null()) };
    }

    fn keep_decoding(&self, cache: &Rc<DecodeCache>) {
        let cache = Rc::into_raw(cache.clone());
        unsafe { crustacean_tree_page_keep_decoding(self.as_ptr(), cache.cast()) };
    }
}

pub struct FlowDraft {
    handle: PageHandle,
    payload: Payload,
}

impl FlowDraft {
    fn received(page: *mut RawPage) -> Self {
        let handle = PageHandle::received(page);
        Self {
            payload: handle.payload(),
            handle,
        }
    }
}

impl Draft for FlowDraft {
    fn bytes(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.payload.first, self.payload.count) }
    }

    fn bytes_mut(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.payload.first, self.payload.count) }
    }
}

pub struct FlowSnapshot {
    host: Host,
    snapshot: NonNull<RawSnapshot>,
}

impl Drop for FlowSnapshot {
    fn drop(&mut self) {
        unsafe { crustacean_tree_snapshot_release(self.snapshot.as_ptr()) };
    }
}

impl Snapshot for FlowSnapshot {
    type Page = FlowPage;

    fn version(&self) -> Version {
        Version(unsafe { crustacean_tree_snapshot_version(self.snapshot.as_ptr()) })
    }

    fn root(&self) -> Result<Option<Link>, Fault> {
        let mut ids = Items::from([].as_slice());
        unsafe { crustacean_tree_snapshot_root(self.snapshot.as_ptr(), &mut ids) }.finished()?;
        Ok(Link::new(unsafe { ids.to_vec() }))
    }

    fn read(&self, link: &Link, reading: Reading) -> Operation<FlowPage> {
        let reading = RawReading {
            reason: reading.purpose as u32,
            height: u32::from(reading.height),
            priority: i32::from(reading.urgency.0),
            is_cacheable: match reading.caching {
                Caching::Keep => 1,
                Caching::Bypass => 0,
            },
        };
        let ids = Items::from(link.ids());
        let host = self.host;
        started(unsafe { crustacean_tree_snapshot_read(self.snapshot.as_ptr(), ids, &reading) })
            .and_then(move |page| ready(FlowPage::received(host, page as *mut RawPage)))
            .boxed_local()
    }

    fn preload(&self, link: &Link) -> Result<(), Fault> {
        let ids = Items::from(link.ids());
        unsafe { crustacean_tree_snapshot_preload(self.snapshot.as_ptr(), ids) }.finished()
    }
}

#[derive(Clone, Copy)]
pub struct FlowPager(pub Host);

impl FlowPager {
    fn ids(link: &Link) -> Items<PageId> {
        Items::from(link.ids())
    }

    fn tally(tally: Tally, height: u8, fill: RawFill) {
        unsafe { crustacean_tree_pager_observe(tally, u32::from(height), &fill) };
    }

    fn allocated(operation: *mut RawOperation) -> Operation<PageId> {
        started(operation)
            .map_ok(|id| PageId(id as u32))
            .boxed_local()
    }
}

impl Keyring for FlowPager {
    fn domains(&self) -> Domains {
        match unsafe { crustacean_tree_keyring_separates(self.0) } {
            0 => Domains::Shared,
            _ => Domains::Separate,
        }
    }

    fn default_domain(&self) -> Domain {
        Domain(unsafe { crustacean_tree_keyring_default(self.0) })
    }

    fn territory(&self, key: &[u8]) -> Territory {
        let territory = unsafe { crustacean_tree_keyring_territory(self.0, Items::from(key)) };
        Territory {
            domain: Domain(territory.domain),
            prefix: territory.prefix,
        }
    }
}

impl From<&Retired> for RawRetired {
    fn from(retired: &Retired) -> Self {
        Self {
            version: retired.version.0,
            height: u32::from(retired.height),
            ids: FlowPager::ids(&retired.link),
        }
    }
}

fn received_retired(entry: *mut RawEntry) -> Option<Retired> {
    (!entry.is_null()).then(|| {
        let raw = unsafe { crustacean_tree_retired_view(entry) };
        let link = Link::new(unsafe { raw.ids.to_vec() });
        unsafe { crustacean_tree_retired_drop(entry) };
        Retired {
            height: raw.height as u8,
            version: Version(raw.version),
            link: link.expect("a retired subtree has a root"),
        }
    })
}

impl Backlog for FlowPager {
    fn pop(&self) -> Operation<Option<Retired>> {
        started(unsafe { crustacean_tree_backlog_pop(self.0) })
            .map_ok(|entry| received_retired(entry as *mut RawEntry))
            .boxed_local()
    }

    fn push_back(&self, retired: &Retired) -> Result<(), Fault> {
        unsafe { crustacean_tree_backlog_push_back(self.0, &RawRetired::from(retired)) }.finished()
    }

    fn push_front(&self, retired: &Retired) -> Result<(), Fault> {
        unsafe { crustacean_tree_backlog_push_front(self.0, &RawRetired::from(retired)) }.finished()
    }

    fn flush(&self) -> Operation<()> {
        finished(unsafe { crustacean_tree_backlog_flush(self.0) })
    }
}

impl Site for FlowPager {
    fn header(&self) -> Result<Option<Header>, Fault> {
        let mut raw = RawHeader::default();
        let headers = unsafe { crustacean_tree_pager_header(self.0, &mut raw) }.result()?;
        Ok((headers != 0).then(|| Header {
            format: raw.format,
            mode: Mode::parse(raw.mode).unwrap_or(Mode::Disabled),
            encoding: Encoding::parse(raw.encoding),
        }))
    }

    fn wishes(&self) -> Wishes {
        let mut raw = RawWishes::default();
        unsafe { crustacean_tree_pager_wishes(self.0, &mut raw) };
        Wishes {
            mode: Mode::parse(raw.mode),
            encoding: Encoding::parse(raw.encoding),
            authentication: flagged(
                raw.is_authenticated,
                Authentication::Present,
                Authentication::Absent,
            ),
            world: raw.world(),
        }
    }

    fn announce(&self, mode: Mode) {
        unsafe { crustacean_tree_pager_announce(self.0, mode) };
    }

    fn report(&self, objection: Objection) {
        match objection {
            Objection::UnknownFormat => unsafe { crustacean_tree_pager_report_format(self.0) },
            Objection::OtherMode => unsafe { crustacean_tree_pager_report_mode(self.0) },
            Objection::OtherEncoding => unsafe { crustacean_tree_pager_report_encoding(self.0) },
            Objection::Unfit { required, actual } => unsafe {
                crustacean_tree_pager_report_unfit(self.0, required, actual)
            },
        }
    }

    fn adopt(&self, mode: Mode, encoding: Encoding) -> Result<(), Fault> {
        unsafe { crustacean_tree_pager_adopt(self.0, mode, encoding) }.finished()
    }

    fn begin(&self) {
        unsafe { crustacean_tree_pager_begin(self.0) };
    }

    fn resume(&self) -> Result<(), Fault> {
        unsafe { crustacean_tree_pager_resume(self.0) }.finished()
    }
}

impl Pager for FlowPager {
    type Page = FlowPage;
    type Draft = FlowDraft;
    type Snapshot = FlowSnapshot;

    fn recover(&self) -> Operation<()> {
        finished(unsafe { crustacean_tree_pager_recover(self.0) })
    }

    fn restore(&self) -> Result<Option<Root>, Fault> {
        match lay(self)? {
            Foundation::New => Ok(None),
            Foundation::Existing => {
                let mut root = RawRoot::blank();
                unsafe { crustacean_tree_pager_root(self.0, &mut root) };
                Root::stored(root.height as u8, unsafe { root.ids.to_vec() }).map(Some)
            }
        }
    }

    fn start_backlog(&self, page: PageId) -> Result<(), Fault> {
        unsafe { crustacean_tree_pager_start_backlog(self.0, page) }.finished()
    }

    fn opened(&self) {
        unsafe { crustacean_tree_pager_opened(self.0) };
    }

    fn fail(&self, fault: Fault) {
        unsafe { crustacean_tree_pager_fail(self.0, Outcome::from(fault)) };
    }

    fn observe(&self, observation: Observation) {
        match observation {
            Observation::Committed => Self::tally(Tally::Committed, 0, RawFill::default()),
            Observation::Started { height } => {
                Self::tally(Tally::Started, height, RawFill::default());
            }
            Observation::Built(fill) => Self::tally(Tally::Built, fill.height, fill.into()),
            Observation::Modified(fill) => Self::tally(Tally::Modified, fill.height, fill.into()),
            Observation::Forced { height } => {
                Self::tally(Tally::Forced, height, RawFill::default());
            }
            Observation::Detached { height } => {
                Self::tally(Tally::Detached, height, RawFill::default());
            }
            Observation::Freed { height, pages } => {
                Self::tally(Tally::Freed, height, RawFill::of_pages(pages));
            }
            Observation::Requeued { height, pages } => {
                Self::tally(Tally::Requeued, height, RawFill::of_pages(pages));
            }
            Observation::ScanStarted => Self::tally(Tally::ScanStarted, 0, RawFill::default()),
            Observation::Scanned { bytes } => {
                Self::tally(Tally::Scanned, 0, RawFill::of_bytes(bytes));
            }
            Observation::LookupStarted => Self::tally(Tally::LookupStarted, 0, RawFill::default()),
            Observation::LookedUp { bytes } => {
                Self::tally(Tally::LookedUp, 0, RawFill::of_bytes(bytes));
            }
        }
    }

    fn audit(&self) -> Operation<()> {
        finished(unsafe { crustacean_tree_pager_audit(self.0) })
    }

    fn block_size(&self) -> usize {
        unsafe { crustacean_tree_pager_block_size(self.0) }
    }

    fn usable_size(&self) -> usize {
        unsafe { crustacean_tree_pager_usable_size(self.0) }
    }

    fn committed(&self) -> Version {
        Version(unsafe { crustacean_tree_pager_committed(self.0) })
    }

    fn oldest(&self) -> Version {
        Version(unsafe { crustacean_tree_pager_oldest(self.0) })
    }

    fn retain_from(&self, version: Version) -> Result<(), Fault> {
        unsafe { crustacean_tree_pager_retain_from(self.0, version.0) }.finished()
    }

    fn snapshot(&self, version: Version) -> Result<FlowSnapshot, Fault> {
        let mut outcome = Outcome::NONE;
        let snapshot = unsafe { crustacean_tree_snapshot_open(self.0, version.0, &mut outcome) };
        outcome.finished()?;
        Ok(FlowSnapshot {
            host: self.0,
            snapshot: NonNull::new(snapshot).expect("an opened snapshot exists"),
        })
    }

    fn commit(&self, version: Version, root: &Root) -> Operation<()> {
        let root = RawRoot {
            height: u32::from(root.height),
            ids: Self::ids(&root.link),
        };
        finished(unsafe { crustacean_tree_pager_commit(self.0, version.0, &root) })
    }

    fn draft(&self, blocks: usize, height: u8) -> FlowDraft {
        FlowDraft::received(unsafe {
            crustacean_tree_draft_open(self.0, blocks, u32::from(height))
        })
    }

    fn copy(&self, page: &FlowPage) -> FlowDraft {
        FlowDraft::received(unsafe { crustacean_tree_draft_copy(page.as_ptr()) })
    }

    fn seal(&self, draft: &mut FlowDraft, domain: Option<Domain>) -> Operation<()> {
        let domain = domain.as_ref().map_or(std::ptr::null(), |domain| &domain.0);
        let sealing = unsafe { crustacean_tree_draft_seal(self.0, draft.handle.as_ptr(), domain) };
        match sealing.is_null() {
            true => std::future::ready(Ok(())).boxed_local(),
            false => finished(sealing),
        }
    }

    fn allocate(&self) -> Operation<PageId> {
        Self::allocated(unsafe { crustacean_tree_pager_allocate(self.0) })
    }

    fn write(
        &self,
        purpose: Purpose,
        height: u8,
        link: &Link,
        parent: PageId,
        draft: FlowDraft,
    ) -> Result<(), Fault> {
        unsafe {
            crustacean_tree_pager_write(
                self.0,
                purpose as u32,
                u32::from(height),
                Self::ids(link),
                parent,
                draft.handle.into_raw(),
            )
        }
        .finished()
    }

    fn replace(
        &self,
        height: u8,
        id: PageId,
        parent: PageId,
        draft: FlowDraft,
        version: Version,
    ) -> Operation<PageId> {
        Self::allocated(unsafe {
            crustacean_tree_pager_replace(
                self.0,
                u32::from(height),
                id,
                parent,
                draft.handle.into_raw(),
                version.0,
            )
        })
    }

    fn free(&self, id: PageId, version: Version) -> Result<(), Fault> {
        unsafe { crustacean_tree_pager_free(self.0, id, version.0) }.finished()
    }

    fn detach(&self, id: PageId, version: Version) -> Result<Option<PageId>, Fault> {
        let id = unsafe { crustacean_tree_pager_detach(self.0, id, version.0) }.result()?;
        let detached = PageId(id as u32);
        Ok((detached != PageId::NONE).then_some(detached))
    }
}
