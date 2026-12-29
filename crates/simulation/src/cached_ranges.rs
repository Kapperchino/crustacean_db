use std::{
    ptr::NonNull,
    rc::{Rc, Weak},
};

use crustacean_core::{key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::{eventual::Eventual, fault::Fault, host::Operation};
use crustacean_storage_server::{
    arriving::{Arriving, Surveyor},
    cache::warming::{self, Reply, Warming, warm},
    clock::LATEST,
    estate::{Deed, Kinship, Layout, Tenancy},
    feed_copy::Custody,
    frontier::Frontier,
    shard_assignment::{
        Availability, Difference, Fetching, Holding, Reassignment, Shards, Stretch, Territory,
        reassign,
    },
};

use crate::{
    flow::{Outcome, RawOperation, finished},
    host::FlowHost,
    memory::{Collector, Span, collected},
    storage_acquisition::{FlowArriving, FlowUpdate},
    storage_assignment::RawReassignment,
    storage_estate::{FlowArrival, FlowEstate},
    storage_feeds::failed,
    storage_moves::FlowMover,
};

#[repr(C)]
pub struct RawCache {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawWarming {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_cache_id(cache: *mut RawCache, id: *mut [u64; 2]);
    fn crustacean_cache_estate(cache: *mut RawCache) -> *const FlowEstate;
    fn crustacean_cache_offer(cache: *mut RawCache, range: Span, newest: i64);
    fn crustacean_cache_warmup_new(cache: *mut RawCache, range: Span) -> *mut RawWarming;
    fn crustacean_cache_warmup_drop(source: *mut RawWarming);
    fn crustacean_cache_warmup_started(source: *mut RawWarming) -> *mut RawOperation;
    fn crustacean_cache_warmup_check(source: *mut RawWarming) -> Outcome;
    fn crustacean_cache_warmup_last_available(source: *mut RawWarming) -> Outcome;
    fn crustacean_cache_warmup_oldest(source: *mut RawWarming) -> i64;
    fn crustacean_cache_warmup_version(source: *mut RawWarming) -> i64;
    fn crustacean_cache_warmup_forgotten(
        source: *mut RawWarming,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_cache_warmup_report_settled(source: *mut RawWarming);
    fn crustacean_cache_warmup_take_slot(source: *mut RawWarming) -> *mut RawOperation;
    fn crustacean_cache_warmup_hold_slot(source: *mut RawWarming);
    fn crustacean_cache_warmup_release_slot(source: *mut RawWarming);
    fn crustacean_cache_warmup_lock(source: *mut RawWarming) -> *mut RawOperation;
    fn crustacean_cache_warmup_unlock(source: *mut RawWarming);
    fn crustacean_cache_warmup_report_unblocked(source: *mut RawWarming, version: i64);
    fn crustacean_cache_warmup_open_read(source: *mut RawWarming, version: i64) -> Outcome;
    fn crustacean_cache_warmup_read(source: *mut RawWarming) -> *mut RawOperation;
    fn crustacean_cache_warmup_reply(source: *mut RawWarming) -> u32;
    fn crustacean_cache_warmup_keep_last(source: *mut RawWarming);
    fn crustacean_cache_warmup_keep_part(source: *mut RawWarming) -> Outcome;
    fn crustacean_cache_warmup_read_from_mark(source: *mut RawWarming);
    fn crustacean_cache_warmup_read_past_last(source: *mut RawWarming);
    fn crustacean_cache_warmup_has_progressed(source: *mut RawWarming) -> u32;
    fn crustacean_cache_warmup_cut_short(source: *mut RawWarming);
    fn crustacean_cache_warmup_contents(source: *mut RawWarming) -> u32;
    fn crustacean_cache_warmup_count_block(source: *mut RawWarming, version: i64);
    fn crustacean_cache_warmup_rows(source: *mut RawWarming) -> usize;
    fn crustacean_cache_warmup_store(
        source: *mut RawWarming,
        index: usize,
        version: i64,
    ) -> Outcome;
    fn crustacean_cache_warmup_report_overflow(source: *mut RawWarming);
    fn crustacean_cache_warmup_lingering(source: *mut RawWarming) -> *mut RawOperation;
    fn crustacean_cache_warmup_report_failed_block(source: *mut RawWarming, fault: Outcome);
    fn crustacean_cache_warmup_ignore_locality(source: *mut RawWarming);
    fn crustacean_cache_warmup_report_attempts(
        source: *mut RawWarming,
        count: u32,
        last: i64,
        next: i64,
    );
    fn crustacean_cache_warmup_retry_delay(source: *mut RawWarming) -> f64;
    fn crustacean_cache_warmup_turn_in_update(source: *mut RawWarming) -> *mut RawOperation;
    fn crustacean_cache_warmup_transfer(source: *mut RawWarming, version: i64) -> Outcome;
    fn crustacean_cache_warmup_discard_fetched(source: *mut RawWarming);
    fn crustacean_cache_warmup_discard_applied(source: *mut RawWarming);
    fn crustacean_cache_warmup_fail(source: *mut RawWarming, fault: Outcome);
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct FlowCache(NonNull<RawCache>);

impl FlowCache {
    fn as_ptr(&self) -> *mut RawCache {
        self.0.as_ptr()
    }

    fn host(&self) -> FlowHost {
        let mut id = [0; 2];
        unsafe { crustacean_cache_id(self.as_ptr(), &mut id) };
        FlowHost { id }
    }

    pub fn estate(&self) -> &FlowEstate {
        unsafe { &*crustacean_cache_estate(self.as_ptr()) }
    }

    fn offer(&self, range: &KeyRange, newest: Version) {
        unsafe { crustacean_cache_offer(self.as_ptr(), range.into(), newest.0) };
    }
}

impl Surveyor for FlowCache {
    type Contents = FlowUpdate;

    fn layout(&self) -> Layout {
        Layout::Logical
    }

    fn arrive(&self, range: KeyRange) -> Rc<FlowArriving> {
        Arriving::begin(range.clone(), |landing| {
            let raw = unsafe { crustacean_cache_warmup_new(self.as_ptr(), (&range).into()) };
            Eventual::launch(warm(FlowWarming {
                source: NonNull::new(raw).expect("a new warm-up exists"),
                cache: *self,
                landing,
                host: self.host(),
            }))
        })
    }

    fn announce(&self, _: &KeyRange, _: Holding, _: Deed) {}

    fn offer(&self, range: &KeyRange) {
        self.offer(range, LATEST);
    }
}

struct FlowWarming {
    source: NonNull<RawWarming>,
    cache: FlowCache,
    landing: Weak<FlowArriving>,
    host: FlowHost,
}

impl FlowWarming {
    fn raw(&self) -> *mut RawWarming {
        self.source.as_ptr()
    }
}

impl Drop for FlowWarming {
    fn drop(&mut self) {
        unsafe { crustacean_cache_warmup_drop(self.raw()) };
    }
}

impl Warming for FlowWarming {
    type Host = FlowHost;
    type Contents = FlowUpdate;
    type Moved = FlowMover;
    type Surveyor = FlowCache;

    fn landing(&self) -> Result<Rc<FlowArriving>, Fault> {
        let landing = self.landing.upgrade();
        landing.ok_or_else(|| Fault::violated("a cached range outlives its warm-up"))
    }

    fn grounds(&self) -> &FlowEstate {
        self.cache.estate()
    }

    fn surveyor(&self) -> &FlowCache {
        &self.cache
    }

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn started(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_warmup_started(self.raw()) })
    }

    fn check(&self) -> Result<(), Fault> {
        unsafe { crustacean_cache_warmup_check(self.raw()) }.finished()
    }

    fn last_available(&self) -> Result<Version, Fault> {
        unsafe { crustacean_cache_warmup_last_available(self.raw()) }
            .result()
            .map(|version| Version(version as i64))
    }

    fn oldest(&self) -> Version {
        Version(unsafe { crustacean_cache_warmup_oldest(self.raw()) })
    }

    fn version(&self) -> Version {
        Version(unsafe { crustacean_cache_warmup_version(self.raw()) })
    }

    fn forgotten(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_cache_warmup_forgotten(self.raw(), version.0) })
    }

    fn report_settled(&self) {
        unsafe { crustacean_cache_warmup_report_settled(self.raw()) };
    }

    fn take_slot(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_warmup_take_slot(self.raw()) })
    }

    fn hold_slot(&self) {
        unsafe { crustacean_cache_warmup_hold_slot(self.raw()) };
    }

    fn release_slot(&self) {
        unsafe { crustacean_cache_warmup_release_slot(self.raw()) };
    }

    fn lock(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_warmup_lock(self.raw()) })
    }

    fn unlock(&self) {
        unsafe { crustacean_cache_warmup_unlock(self.raw()) };
    }

    fn report_unblocked(&self, version: Version) {
        unsafe { crustacean_cache_warmup_report_unblocked(self.raw(), version.0) };
    }

    fn open_read(&self, version: Version) -> Result<(), Fault> {
        unsafe { crustacean_cache_warmup_open_read(self.raw(), version.0) }.finished()
    }

    fn read(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_warmup_read(self.raw()) })
    }

    fn reply(&self) -> Reply {
        match unsafe { crustacean_cache_warmup_reply(self.raw()) } {
            0 => Reply::Last,
            1 => Reply::ReadThrough,
            _ => Reply::Partial,
        }
    }

    fn keep_last(&self) {
        unsafe { crustacean_cache_warmup_keep_last(self.raw()) };
    }

    fn keep_part(&self) -> Result<(), Fault> {
        unsafe { crustacean_cache_warmup_keep_part(self.raw()) }.finished()
    }

    fn read_from_mark(&self) {
        unsafe { crustacean_cache_warmup_read_from_mark(self.raw()) };
    }

    fn read_past_last(&self) {
        unsafe { crustacean_cache_warmup_read_past_last(self.raw()) };
    }

    fn has_progressed(&self) -> bool {
        let raw = unsafe { crustacean_cache_warmup_has_progressed(self.raw()) };
        raw != 0
    }

    fn cut_short(&self) {
        unsafe { crustacean_cache_warmup_cut_short(self.raw()) };
    }

    fn contents(&self) -> warming::Contents {
        match unsafe { crustacean_cache_warmup_contents(self.raw()) } {
            0 => warming::Contents::Whole,
            _ => warming::Contents::Cut,
        }
    }

    fn count_block(&self, version: Version) {
        unsafe { crustacean_cache_warmup_count_block(self.raw(), version.0) };
    }

    fn rows(&self) -> usize {
        unsafe { crustacean_cache_warmup_rows(self.raw()) }
    }

    fn store(&self, index: usize, version: Version) -> Result<(), Fault> {
        unsafe { crustacean_cache_warmup_store(self.raw(), index, version.0) }.finished()
    }

    fn report_overflow(&self) {
        unsafe { crustacean_cache_warmup_report_overflow(self.raw()) };
    }

    fn lingering(&self) -> Option<Operation<()>> {
        NonNull::new(unsafe { crustacean_cache_warmup_lingering(self.raw()) })
            .map(|operation| finished(operation.as_ptr()))
    }

    fn report_failed_block(&self, fault: &Fault) {
        unsafe { crustacean_cache_warmup_report_failed_block(self.raw(), failed(fault)) };
    }

    fn ignore_locality(&self) {
        unsafe { crustacean_cache_warmup_ignore_locality(self.raw()) };
    }

    fn report_attempts(&self, count: u32, last: Version, next: Version) {
        unsafe { crustacean_cache_warmup_report_attempts(self.raw(), count, last.0, next.0) };
    }

    fn retry_delay(&self) -> f64 {
        unsafe { crustacean_cache_warmup_retry_delay(self.raw()) }
    }

    fn turn_in_update(&self) -> Operation<()> {
        finished(unsafe { crustacean_cache_warmup_turn_in_update(self.raw()) })
    }

    fn transfer(&self, version: Version) -> Result<(), Fault> {
        unsafe { crustacean_cache_warmup_transfer(self.raw(), version.0) }.finished()
    }

    fn discard_fetched(&self) {
        unsafe { crustacean_cache_warmup_discard_fetched(self.raw()) };
    }

    fn discard_applied(&self) {
        unsafe { crustacean_cache_warmup_discard_applied(self.raw()) };
    }

    fn fail(&self, fault: &Fault) {
        unsafe { crustacean_cache_warmup_fail(self.raw(), failed(fault)) };
    }
}

#[repr(C)]
struct RawStretch {
    range: Span,
    newest: i64,
}

impl From<RawStretch> for Stretch {
    fn from(raw: RawStretch) -> Self {
        Self {
            range: unsafe { raw.range.to_range() },
            newest: Version(raw.newest),
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_cache_validate(cache: *mut RawCache) -> Outcome;
    fn crustacean_cache_check_removal(cache: *mut RawCache, range: Span, version: i64) -> Outcome;
    fn crustacean_cache_remove(cache: *mut RawCache, range: Span);
    fn crustacean_cache_report_difference(cache: *mut RawCache, range: Span, differs: u32);
    fn crustacean_cache_stretches(cache: *mut RawCache, range: Span, found: Collector<RawStretch>);
}

struct FlowTerritory {
    cache: FlowCache,
    frontier: Frontier<FlowArrival, FlowMover>,
    change: Reassignment,
}

impl Territory for FlowTerritory {
    fn validate(&self) -> Result<(), Fault> {
        unsafe { crustacean_cache_validate(self.cache.as_ptr()) }.finished()
    }

    fn count(&self) {}

    fn pieces(&self) -> usize {
        self.frontier.survey(self.cache.estate())
    }

    fn piece(&self, index: usize) -> Option<Holding> {
        self.frontier
            .piece_shard(index)
            .map(|shard| shard.holding())
    }

    fn check_removal(&self, range: &KeyRange) -> Result<(), Fault> {
        let version = self.change.version;
        unsafe { crustacean_cache_check_removal(self.cache.as_ptr(), range.into(), version.0) }
            .finished()
    }

    fn offer(&self, range: &KeyRange, newest: Version) {
        self.cache.offer(range, newest);
    }

    fn deny_metrics(&self) {}

    fn merge(&self) -> Result<(), Fault> {
        let estate = self.cache.estate();
        self.frontier
            .merge(estate, Layout::Logical, Kinship::Tenure)
    }

    fn release(&self) {
        self.frontier.release();
    }

    fn remove(&self, range: &KeyRange) -> Result<(), Fault> {
        unsafe { crustacean_cache_remove(self.cache.as_ptr(), range.into()) };
        Ok(())
    }

    fn mark(&self, _: &KeyRange, _: Availability) -> Result<(), Fault> {
        Ok(())
    }

    fn clear(&self, _: &KeyRange) -> Result<(), Fault> {
        Err(Fault::violated("a cached range is never made empty"))
    }

    fn feeds(&self) -> usize {
        0
    }

    fn feed_custody(&self, _: usize) -> Custody {
        Custody::Kept
    }

    fn remove_feed(&self, _: usize) {}

    fn move_feed(&self, _: usize) {}

    fn tracked_from(&self) -> Option<Version> {
        None
    }

    fn remember(&self) {}

    fn forget_history(&self) {}
}

impl Shards for FlowTerritory {
    fn difference(&self) -> Difference {
        let estate = self.cache.estate();
        let different = self.frontier.first_different(estate, self.change.custody);
        let (range, difference) = match &different {
            Some(lot) => (&lot.range, Difference::Different),
            None => (self.frontier.range(), Difference::Same),
        };
        let differs = u32::from(difference == Difference::Different);
        unsafe { crustacean_cache_report_difference(self.cache.as_ptr(), range.into(), differs) };
        difference
    }

    fn check_piece(&self, index: usize) -> Result<(), Fault> {
        self.frontier.check_piece(index)
    }

    fn split(&self, index: usize, holding: Holding) -> Result<(), Fault> {
        self.place(&self.frontier.piece_range(index)?, holding)
    }

    fn stretches(&self) -> Result<Vec<Stretch>, Fault> {
        let range = self.frontier.range();
        Ok(collected(|found| unsafe {
            crustacean_cache_stretches(self.cache.as_ptr(), range.into(), found);
        }))
    }

    fn place(&self, range: &KeyRange, holding: Holding) -> Result<(), Fault> {
        let tenancy = match holding {
            Holding::Unassigned => Tenancy::Unassigned,
            Holding::Arriving | Holding::MovingIn => {
                Tenancy::Arriving(self.cache.arrive(range.clone()))
            }
            Holding::Readable => Tenancy::Readable,
        };
        let estate = self.cache.estate();
        estate.place(Layout::Logical, range.clone(), tenancy, Deed::default())
    }

    fn fetching(&self, range: &KeyRange) -> Fetching {
        Frontier::fetching(self.cache.estate(), range)
    }

    fn trigger_watches(&self, _: &KeyRange) {}

    fn report_empty(&self, _: &KeyRange) {}

    fn report_founding(&self, _: &KeyRange) {}
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cache_reassign(
    cache: FlowCache,
    range: Span,
    change: RawReassignment,
) -> Outcome {
    let change = Reassignment::from(change);
    let territory = FlowTerritory {
        cache,
        frontier: Frontier::around(unsafe { range.to_range() }),
        change,
    };
    reassign(&territory, &change).into()
}
