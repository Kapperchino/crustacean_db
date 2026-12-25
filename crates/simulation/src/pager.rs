use crustacean_exported::exported;
use std::{ffi::c_void, mem::MaybeUninit, ops::Range, rc::Rc};

use bytes::Bytes;
use crustacean_redwood_pager::{
    binding::{Reach, Shape},
    disk::Storage,
    ids::{PageId, QueueId, Version},
    leaf::Position,
    meter::{Access, Count, Level, Meter, Origin, Reason},
    page::{Dimensions, Page, XorKey},
    pager::{Address, Caching, Disposal, Pager, Request, Statistics},
    platform::{PageFile, Platform, Presence},
    queue::{Counts, End, Queue, QueueState},
    record::{Codec, Decoded, Family},
    settings::{Eviction, Settings},
    shelf::{Shelf, Touch},
    space::Space,
    turns::{Rank, Traffic, Turns},
};
use crustacean_runtime::{
    fault::{Fault, Origin as FaultOrigin},
    host::Operation,
};
use crustacean_storage::host::File;
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Delivery, Outcome, RawCompletion, RawOperation, finished, started},
    host::{FlowFile, FlowHost},
    memory::Items,
    queue::shared,
};

#[repr(C)]
pub struct RawPage {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct Facade {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct RawSnapshot {
    opaque: [u8; 0],
}

type RawPageId = [u8; size_of::<u32>()];

#[derive(Clone, Copy)]
#[repr(C)]
pub struct PageView {
    page: *mut RawPage,
    bytes: *mut u8,
    logical: i32,
    physical: i32,
}

#[repr(C)]
struct RawXorKey {
    key: u8,
    partner: u8,
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawQueueState {
    records: i64,
    pages: i64,
    id: u32,
    head_page: u32,
    head_offset: u32,
    tail: u32,
    extents: u32,
    fresh_extent: u32,
    extent_end: u32,
}

#[derive(Default)]
#[repr(C)]
pub struct RawCounts {
    pages: i64,
    records: i64,
}

#[derive(Default)]
#[repr(C)]
pub struct RawStatistics {
    page_count: i64,
    planned_pages: i64,
    committed: i64,
    logical_page: i64,
    physical_page: i64,
    extent_pages: i64,
    free: RawCounts,
    free_extents: RawCounts,
    delayed: RawCounts,
    used_extents: RawCounts,
    remaps: RawCounts,
}

#[repr(C)]
pub struct RawSettings {
    path: Items<u8>,
    io_weights: Items<i32>,
    page_size: i64,
    extent_size: i64,
    cleanup_window: i64,
    cleanup_tolerance: f64,
    concurrent_extent_reads: i64,
    extent_read_size: i64,
    growth_pages: i64,
    io_slots: i32,
    memory_only: i32,
    evict_updated: i32,
    eviction_attempts: i32,
}

#[repr(C)]
pub struct RawRequest {
    reason: u32,
    level: u32,
    priority: i32,
    cacheable: i32,
    quiet: i32,
}

#[repr(C)]
pub struct RawTraffic {
    running: i32,
    waiting: i32,
}

#[repr(C)]
pub struct RawUsage {
    limit: i64,
    used: i64,
    count: i64,
    prioritized: i64,
}

unsafe extern "C-unwind" {
    fn crustacean_pager_page_new(logical: i32, physical: i32) -> PageView;
    fn crustacean_pager_page_retain(page: *mut RawPage);
    fn crustacean_pager_page_release(page: *mut RawPage);
    fn crustacean_pager_page_copy(page: *mut RawPage) -> PageView;
    fn crustacean_pager_page_portion(
        page: *mut RawPage,
        start: i32,
        length: i32,
        portion: *mut MaybeUninit<PageView>,
    ) -> Outcome;
    fn crustacean_pager_page_reveal(page: *mut RawPage);
    fn crustacean_pager_page_xor_key(page: *mut RawPage) -> RawXorKey;
    fn crustacean_pager_page_encrypt(page: *mut RawPage, id: u32) -> Outcome;
    fn crustacean_pager_page_decrypt(page: *mut RawPage, id: u32) -> Outcome;

    fn crustacean_pager_snapshot_new(
        facade: *mut Facade,
        version: i64,
        record: Items<u8>,
    ) -> *mut RawSnapshot;
    fn crustacean_pager_snapshot_retain(snapshot: *mut RawSnapshot);
    fn crustacean_pager_snapshot_release(snapshot: *mut RawSnapshot);
    fn crustacean_pager_snapshot_idle(snapshot: *mut RawSnapshot) -> i32;

    fn crustacean_pager_count(count: u32);
    fn crustacean_pager_observe(access: u32, reason: u32, level: u32);
    fn crustacean_pager_file_exists(path: Items<u8>) -> i32;
    fn crustacean_pager_file_open(path: Items<u8>, existing: i32) -> *mut RawOperation;
    fn crustacean_pager_file_delete(path: Items<u8>) -> *mut RawOperation;
    fn crustacean_pager_unlock(facade: *mut Facade, page: *mut RawPage) -> *mut RawOperation;
    fn crustacean_pager_corrupts_pages() -> i32;
    fn crustacean_pager_corrupted(path: Items<u8>, first: i64, end: i64) -> i32;
    fn crustacean_pager_restarted() -> i32;
    fn crustacean_pager_resized(page_size: i64);
    fn crustacean_pager_recovered(facade: *mut Facade, existing: i32) -> Outcome;
    fn crustacean_pager_drained(facade: *mut Facade) -> Outcome;
    fn crustacean_pager_closed(facade: *mut Facade);
}

pub struct FlowPage(PageView);

impl FlowPage {
    fn into_raw(self) -> *mut RawPage {
        let page = self.0.page;
        std::mem::forget(self);
        page
    }
}

impl Clone for FlowPage {
    fn clone(&self) -> Self {
        unsafe { crustacean_pager_page_retain(self.0.page) };
        Self(self.0)
    }
}

impl Drop for FlowPage {
    fn drop(&mut self) {
        unsafe { crustacean_pager_page_release(self.0.page) };
    }
}

impl Page for FlowPage {
    fn dimensions(&self) -> Dimensions {
        Dimensions {
            logical: self.0.logical as usize,
            physical: self.0.physical as usize,
        }
    }

    fn read<R>(&self, inspect: impl FnOnce(&[u8]) -> R) -> R {
        inspect(unsafe { std::slice::from_raw_parts(self.0.bytes, self.0.logical as usize) })
    }

    fn write<R>(&self, change: impl FnOnce(&mut [u8]) -> R) -> R {
        change(unsafe { std::slice::from_raw_parts_mut(self.0.bytes, self.0.logical as usize) })
    }

    fn duplicate(&self) -> Self {
        Self(unsafe { crustacean_pager_page_copy(self.0.page) })
    }

    fn portion(&self, range: Range<usize>) -> Result<Self, Fault> {
        let (start, length) = (range.start as i32, range.len() as i32);
        let mut portion = MaybeUninit::uninit();
        unsafe { crustacean_pager_page_portion(self.0.page, start, length, &mut portion) }
            .finished()?;
        Ok(Self(unsafe { portion.assume_init() }))
    }

    fn reveal(&self) {
        unsafe { crustacean_pager_page_reveal(self.0.page) };
    }

    fn xor_key(&self) -> XorKey {
        let RawXorKey { key, partner } = unsafe { crustacean_pager_page_xor_key(self.0.page) };
        XorKey { key, partner }
    }

    fn encrypt(&self, id: PageId) -> Result<(), Fault> {
        unsafe { crustacean_pager_page_encrypt(self.0.page, id.0) }.finished()
    }

    fn decrypt(&self, id: PageId) -> Result<(), Fault> {
        unsafe { crustacean_pager_page_decrypt(self.0.page, id.0) }.finished()
    }
}

impl Delivery for FlowPage {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        self.into_raw() as u64
    }
}

impl Delivery for PageId {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        u64::from(self.0)
    }
}

impl Delivery for Vec<PageId> {
    fn deliver(self, completion: &RawCompletion) -> u64 {
        let bytes: Vec<u8> = self.iter().flat_map(|page| page.0.to_le_bytes()).collect();
        bytes.deliver(completion)
    }
}

impl Delivery for Option<Bytes> {
    fn deliver(self, completion: &RawCompletion) -> u64 {
        self.map_or(0, |record| record.to_vec().deliver(completion))
    }
}

impl Delivery for Vec<Bytes> {
    fn deliver(self, completion: &RawCompletion) -> u64 {
        self.concat().deliver(completion)
    }
}

pub struct FlowSnapshot(*mut RawSnapshot);

impl FlowSnapshot {
    fn into_raw(self) -> *mut RawSnapshot {
        let snapshot = self.0;
        std::mem::forget(self);
        snapshot
    }
}

impl Clone for FlowSnapshot {
    fn clone(&self) -> Self {
        unsafe { crustacean_pager_snapshot_retain(self.0) };
        Self(self.0)
    }
}

impl Drop for FlowSnapshot {
    fn drop(&mut self) {
        unsafe { crustacean_pager_snapshot_release(self.0) };
    }
}

pub struct PagerFile(FlowFile);

impl PageFile<FlowPage> for PagerFile {
    fn size(&self) -> Operation<i64> {
        File::size(&self.0)
    }

    fn read(&self, landing: &FlowPage, range: Range<usize>, offset: i64) -> Operation<()> {
        unsafe {
            let start = landing.0.bytes.add(range.start);
            self.0
                .read_into(start, range.len(), offset, landing.clone())
        }
    }

    fn write(&self, page: &FlowPage, range: Range<usize>, offset: i64) -> Operation<()> {
        unsafe {
            let start = page.0.bytes.add(range.start);
            self.0.write_from(start, range.len(), offset, page.clone())
        }
    }

    fn truncate(&self, size: i64) -> Operation<()> {
        File::truncate(&self.0, size)
    }

    fn sync(&self) -> Operation<()> {
        File::sync(&self.0)
    }
}

impl From<QueueState> for RawQueueState {
    fn from(state: QueueState) -> Self {
        let (fresh_extent, extent_end) = match state.reach {
            Reach::Fresh => (1, PageId::NONE),
            Reach::Within(last) => (0, last),
        };
        Self {
            records: state.counts.records,
            pages: state.counts.pages,
            id: state.id.0,
            head_page: state.head.page.0,
            head_offset: state.head.offset as u32,
            tail: state.tail.0,
            extents: match state.shape {
                Shape::Scattered => 0,
                Shape::Extents => 1,
            },
            fresh_extent,
            extent_end: extent_end.0,
        }
    }
}

fn shape(extents: u32) -> Shape {
    match extents {
        0 => Shape::Scattered,
        _ => Shape::Extents,
    }
}

impl From<RawQueueState> for QueueState {
    fn from(raw: RawQueueState) -> Self {
        Self {
            id: QueueId(raw.id),
            shape: shape(raw.extents),
            head: Position {
                page: PageId(raw.head_page),
                offset: raw.head_offset as usize,
            },
            tail: PageId(raw.tail),
            counts: Counts {
                pages: raw.pages,
                records: raw.records,
            },
            reach: match raw.fresh_extent {
                0 => Reach::Within(PageId(raw.extent_end)),
                _ => Reach::Fresh,
            },
        }
    }
}

impl From<Counts> for RawCounts {
    fn from(counts: Counts) -> Self {
        Self {
            pages: counts.pages,
            records: counts.records,
        }
    }
}

impl From<Statistics> for RawStatistics {
    fn from(statistics: Statistics) -> Self {
        Self {
            page_count: statistics.page_count,
            planned_pages: statistics.planned_pages,
            committed: statistics.committed.0,
            logical_page: statistics.geometry.page.logical as i64,
            physical_page: statistics.geometry.page.physical as i64,
            extent_pages: i64::from(statistics.geometry.extent_pages),
            free: statistics.free.into(),
            free_extents: statistics.free_extents.into(),
            delayed: statistics.delayed.into(),
            used_extents: statistics.used_extents.into(),
            remaps: statistics.remaps.into(),
        }
    }
}

impl From<Traffic> for RawTraffic {
    fn from(traffic: Traffic) -> Self {
        Self {
            running: traffic.running,
            waiting: traffic.waiting,
        }
    }
}

impl From<&RawRequest> for Request {
    fn from(raw: &RawRequest) -> Self {
        Self {
            origin: Origin {
                reason: Reason(raw.reason),
                level: Level(raw.level),
            },
            rank: Rank(raw.priority as usize),
            caching: match raw.cacheable {
                0 => Caching::Uncached,
                _ => Caching::Cached,
            },
            touch: match raw.quiet {
                0 => Touch::Hit,
                _ => Touch::Quiet,
            },
        }
    }
}

impl RawSettings {
    unsafe fn decode(&self) -> Settings {
        Settings {
            path: String::from_utf8_lossy(unsafe { self.path.as_slice() }).into_owned(),
            storage: match self.memory_only {
                0 => Storage::File,
                _ => Storage::Memory,
            },
            page_size: self.page_size as usize,
            extent_size: self.extent_size as usize,
            cleanup_window: self.cleanup_window as u64,
            cleanup_tolerance: self.cleanup_tolerance,
            concurrent_extent_reads: self.concurrent_extent_reads,
            extent_read_size: self.extent_read_size as usize,
            growth_pages: self.growth_pages,
            io_slots: self.io_slots,
            io_weights: unsafe { self.io_weights.as_slice() }.to_vec(),
            eviction: match self.evict_updated {
                0 => Eviction::Usual,
                _ => Eviction::UpdatedFirst,
            },
            eviction_attempts: self.eviction_attempts as u32,
        }
    }
}

#[derive(Clone)]
pub struct Bridge {
    host: FlowHost,
    facade: *mut Facade,
}

fn injected_if(corrupted: i32, fault: Fault) -> Fault {
    match corrupted {
        0 => fault,
        _ => Fault {
            origin: FaultOrigin::Injected,
            ..fault
        },
    }
}

fn existing(presence: Presence) -> i32 {
    match presence {
        Presence::Absent => 0,
        Presence::Existing => 1,
    }
}

impl Meter for Bridge {
    fn count(&self, count: Count) {
        unsafe { crustacean_pager_count(count as u32) };
    }

    fn observe(&self, access: Access, origin: Origin) {
        unsafe { crustacean_pager_observe(access as u32, origin.reason.0, origin.level.0) };
    }
}

impl Platform for Bridge {
    type Host = FlowHost;
    type Page = FlowPage;
    type File = PagerFile;
    type Snapshot = FlowSnapshot;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn blank(&self, dimensions: Dimensions) -> FlowPage {
        let Dimensions { logical, physical } = dimensions;
        FlowPage(unsafe { crustacean_pager_page_new(logical as i32, physical as i32) })
    }

    fn presence(&self, path: &str) -> Presence {
        match unsafe { crustacean_pager_file_exists(Items::from(path.as_bytes())) } {
            0 => Presence::Absent,
            _ => Presence::Existing,
        }
    }

    fn open(&self, path: &str, presence: Presence) -> Operation<PagerFile> {
        let path = Items::from(path.as_bytes());
        started(unsafe { crustacean_pager_file_open(path, existing(presence)) })
            .map(|opened| opened.and_then(FlowFile::received))
            .map_ok(PagerFile)
            .boxed_local()
    }

    fn delete(&self, path: &str) -> Operation<()> {
        finished(unsafe { crustacean_pager_file_delete(Items::from(path.as_bytes())) })
    }

    fn snapshot(&self, version: Version, record: &Bytes) -> FlowSnapshot {
        let record = Items::from(&record[..]);
        FlowSnapshot(unsafe { crustacean_pager_snapshot_new(self.facade, version.0, record) })
    }

    fn is_idle(&self, snapshot: &FlowSnapshot) -> bool {
        unsafe { crustacean_pager_snapshot_idle(snapshot.0) != 0 }
    }

    fn unlock(&self, page: &FlowPage) -> Operation<()> {
        finished(unsafe { crustacean_pager_unlock(self.facade, page.0.page) })
    }

    fn excuse_page(&self, fault: Fault) -> Fault {
        injected_if(unsafe { crustacean_pager_corrupts_pages() }, fault)
    }

    fn excuse_blocks(&self, path: &str, blocks: Range<i64>, fault: Fault) -> Fault {
        let path = Items::from(path.as_bytes());
        injected_if(
            unsafe { crustacean_pager_corrupted(path, blocks.start, blocks.end) },
            fault,
        )
    }

    fn excuse_restart(&self, fault: Fault) -> Fault {
        injected_if(unsafe { crustacean_pager_restarted() }, fault)
    }

    fn resized(&self, page_size: usize) {
        unsafe { crustacean_pager_resized(page_size as i64) };
    }

    fn recovered(&self, presence: Presence) -> Result<(), Fault> {
        unsafe { crustacean_pager_recovered(self.facade, existing(presence)) }.finished()
    }

    fn drained(&self) -> Result<(), Fault> {
        unsafe { crustacean_pager_drained(self.facade) }.finished()
    }

    fn closed(&self) {
        unsafe { crustacean_pager_closed(self.facade) };
    }
}

const LONGEST_RECORD: usize = 1030;

type FlowPager = Pager<Bridge>;
type FlowShelf = Shelf<FlowPage>;

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawCodec {
    family: usize,
    measure: extern "C-unwind" fn(*const u8) -> usize,
}

impl RawCodec {
    fn measured(&self, bytes: &[u8]) -> usize {
        match bytes.len() < LONGEST_RECORD {
            true => {
                let mut padded = [0; LONGEST_RECORD];
                padded[..bytes.len()].copy_from_slice(bytes);
                (self.measure)(padded.as_ptr())
            }
            false => (self.measure)(bytes.as_ptr()),
        }
    }
}

impl Codec for RawCodec {
    type Record = Bytes;

    fn family(&self) -> Family {
        Family(self.family)
    }

    fn size(&self, record: &Bytes) -> usize {
        record.len()
    }

    fn encode(&self, record: &Bytes, room: &mut [u8]) {
        room.copy_from_slice(record);
    }

    fn decode(&self, bytes: &[u8]) -> Option<Decoded<Bytes>> {
        let size = self.measured(bytes);
        Some(Decoded {
            record: Bytes::copy_from_slice(bytes.get(..size)?),
            size,
        })
    }

    fn exceeds(&self, record: &Bytes, limit: &Bytes) -> bool {
        record > limit
    }
}

type RecordQueue = Queue<FlowPager, RawCodec>;

#[exported]
pub extern "C-unwind" fn crustacean_pager_shelf_new() -> *const FlowShelf {
    Rc::into_raw(Shelf::new(0))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_shelf_reserved(
    shelf: *const FlowShelf,
) -> *mut i64 {
    unsafe { &*shelf }.reserved().as_ptr()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_shelf_limit(shelf: *const FlowShelf, limit: i64) {
    unsafe { &*shelf }.set_limit(limit);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_shelf_usage(shelf: *const FlowShelf) -> RawUsage {
    let shelf = unsafe { &*shelf };
    RawUsage {
        limit: shelf.limit(),
        used: shelf.used(),
        count: shelf.count() as i64,
        prioritized: shelf.prioritized(),
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_turns_ranks(turns: *const Turns) -> i32 {
    unsafe { &*turns }.ranks() as i32
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_turns_traffic(turns: *const Turns) -> RawTraffic {
    unsafe { &*turns }.traffic().into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_turns_traffic_at(
    turns: *const Turns,
    rank: u32,
) -> RawTraffic {
    unsafe { &*turns }.traffic_at(Rank(rank as usize)).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_open(
    facade: *mut Facade,
    settings: RawSettings,
    shelf: *const FlowShelf,
) -> *const FlowPager {
    let bridge = Bridge {
        host: FlowHost { id: [0, 0] },
        facade,
    };
    let pager = unsafe { Pager::new(bridge, settings.decode(), shared(shelf)) };
    Rc::into_raw(pager)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_start(pager: *const FlowPager) {
    unsafe { shared(pager) }.start();
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_drop(pager: *const FlowPager) {
    drop(unsafe { Rc::from_raw(pager) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_close(pager: *const FlowPager, destroy: i32) {
    unsafe { shared(pager) }.close(match destroy {
        0 => Disposal::Keep,
        _ => Disposal::Delete,
    });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_turns(pager: *const FlowPager) -> *const Turns {
    Rc::as_ptr(unsafe { &*pager }.turns())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_failure(
    pager: *const FlowPager,
    completion: RawCompletion,
) -> u64 {
    let failure = unsafe { &*pager }.failure();
    completion.run(failure.into_future())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_init(
    pager: *const FlowPager,
    completion: RawCompletion,
) -> u64 {
    let recovered = unsafe { &*pager }.recovered();
    completion.run(recovered.into_future())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_statistics(
    pager: *const FlowPager,
) -> RawStatistics {
    unsafe { &*pager }
        .statistics()
        .map_or_else(RawStatistics::default, RawStatistics::from)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_cached_pages(pager: *const FlowPager) -> i64 {
    unsafe { &*pager }.cached_pages() as i64
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_cached_extents(pager: *const FlowPager) -> i64 {
    unsafe { &*pager }.cached_extents() as i64
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_clear_extents(pager: *const FlowPager) {
    unsafe { &*pager }.clear_extents();
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_new_page(
    pager: *const FlowPager,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { shared(pager) }.allocate().into_future())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_new_extent(
    pager: *const FlowPager,
    queue: u32,
    completion: RawCompletion,
) -> u64 {
    let extent = unsafe { shared(pager) }.allocate_extent(QueueId(queue));
    completion.run(extent.into_future())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_new_queue(pager: *const FlowPager) -> u32 {
    unsafe { &*pager }.new_queue().0
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_grow_extent(pager: *const FlowPager) -> u32 {
    unsafe { &*pager }.grow_extent().0
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_note_extent(
    pager: *const FlowPager,
    queue: u32,
    extent: u32,
) {
    unsafe { &*pager }.note_extent(QueueId(queue), PageId(extent));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_extents_of(
    pager: *const FlowPager,
    queue: u32,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { shared(pager) }.extents_of(QueueId(queue)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_free(
    pager: *const FlowPager,
    page: u32,
    version: i64,
) {
    unsafe { &*pager }.free(PageId(page), Version(version));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_free_extent(pager: *const FlowPager, extent: u32) {
    unsafe { shared(pager) }.recycle_extent(PageId(extent));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_detach(
    pager: *const FlowPager,
    page: u32,
    version: i64,
) -> Outcome {
    let detached = unsafe { &*pager }.detach(PageId(page), Version(version));
    detached.map(|replacement| u64::from(replacement.0)).into()
}

unsafe fn ids(pages: &Items<RawPageId>) -> Vec<PageId> {
    unsafe { pages.as_slice() }
        .iter()
        .map(|page| PageId(u32::from_ne_bytes(*page)))
        .collect()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_update(
    pager: *const FlowPager,
    reason: u32,
    level: u32,
    pages: Items<RawPageId>,
    contents: PageView,
) {
    let origin = Origin {
        reason: Reason(reason),
        level: Level(level),
    };
    unsafe { shared(pager).update(origin, ids(&pages), FlowPage(contents)) };
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_update_atomically(
    pager: *const FlowPager,
    reason: u32,
    level: u32,
    page: u32,
    contents: PageView,
    version: i64,
    completion: RawCompletion,
) -> u64 {
    let origin = Origin {
        reason: Reason(reason),
        level: Level(level),
    };
    let updated = unsafe { shared(pager) }.update_atomically(
        origin,
        PageId(page),
        FlowPage(contents),
        Version(version),
    );
    completion.run(updated.into_future())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_read(
    pager: *const FlowPager,
    page: u32,
    request: RawRequest,
    completion: RawCompletion,
) -> u64 {
    let address = Address::Single(PageId(page));
    let read = unsafe { shared(pager) }.read(address, Request::from(&request));
    completion.run(read.into_future())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_read_at(
    pager: *const FlowPager,
    page: u32,
    version: i64,
    request: RawRequest,
    completion: RawCompletion,
) -> u64 {
    let pager = unsafe { shared(pager) };
    let read = pager.read_at(PageId(page), Version(version), Request::from(&request));
    completion.run(read.into_future())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_read_scattered(
    pager: *const FlowPager,
    pages: Items<RawPageId>,
    request: RawRequest,
    completion: RawCompletion,
) -> u64 {
    let address = Address::Scattered(unsafe { ids(&pages) });
    let read = unsafe { shared(pager) }.read(address, Request::from(&request));
    completion.run(read.into_future())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_read_extent(
    pager: *const FlowPager,
    extent: u32,
    completion: RawCompletion,
) -> u64 {
    let read = unsafe { shared(pager) }.load_extent(PageId(extent));
    completion.run(read.into_future())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_leave_extent(pager: *const FlowPager) {
    unsafe { &*pager }.leave_extent();
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_snapshot_at(
    pager: *const FlowPager,
    version: i64,
) -> *mut RawSnapshot {
    unsafe { &*pager }
        .snapshot_at(Version(version))
        .map_or(std::ptr::null_mut(), FlowSnapshot::into_raw)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_commit(
    pager: *const FlowPager,
    version: i64,
    record: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let commit = unsafe { shared(pager).commit(Version(version), record.to_bytes()) };
    completion.run(commit.into_future())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_commit_record(
    pager: *const FlowPager,
    completion: RawCompletion,
) -> u64 {
    let record = unsafe { &*pager }.commit_record().to_vec();
    completion.run(std::future::ready(Ok(record)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_last_committed(pager: *const FlowPager) -> i64 {
    unsafe { &*pager }.last_committed().0
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_oldest(pager: *const FlowPager) -> i64 {
    unsafe { &*pager }.oldest().0
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_set_oldest(
    pager: *const FlowPager,
    version: i64,
) -> Outcome {
    let advanced = unsafe { &*pager }.set_oldest(Version(version));
    advanced.map(|()| 0).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_drain(
    pager: *const FlowPager,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { shared(pager) }.drain().into_future())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_user_pages(
    pager: *const FlowPager,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { shared(pager) }.user_pages())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_records_create(
    pager: *const FlowPager,
    codec: RawCodec,
    id: u32,
    extents: u32,
    first: u32,
) -> *const RecordQueue {
    let pager = unsafe { shared(pager) };
    let queue = Queue::create(&pager, codec, QueueId(id), shape(extents), PageId(first));
    Rc::into_raw(queue)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_records_recover(
    pager: *const FlowPager,
    codec: RawCodec,
    state: RawQueueState,
) -> *const RecordQueue {
    let pager = unsafe { shared(pager) };
    Rc::into_raw(Queue::recover(&pager, codec, &state.into()))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_records_close(queue: *const RecordQueue) {
    unsafe { Rc::from_raw(queue) }.cancel();
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_records_state(
    queue: *const RecordQueue,
) -> RawQueueState {
    unsafe { &*queue }.state().into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_records_push(
    queue: *const RecordQueue,
    front: i32,
    record: Items<u8>,
) {
    let end = match front {
        0 => End::Back,
        _ => End::Front,
    };
    unsafe { shared(queue).push(end, record.to_bytes()) };
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_records_pop(
    queue: *const RecordQueue,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { shared(queue) }.pop(None).into_future())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_records_peek_all(
    queue: *const RecordQueue,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { shared(queue) }.peek_all())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_records_replay(
    queue: *const RecordQueue,
    receive: extern "C-unwind" fn(*mut c_void, Items<u8>),
    receiver: *mut c_void,
    completion: RawCompletion,
) -> u64 {
    let replay = unsafe { shared(queue) }.replay(move |records: Vec<Bytes>| {
        receive(receiver, Items::from(&records.concat()[..]));
    });
    completion.run(replay)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_records_reset_head(queue: *const RecordQueue) {
    unsafe { &*queue }.reset_head();
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_pager_records_flush(
    queue: *const RecordQueue,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { shared(queue) }.flush())
}
