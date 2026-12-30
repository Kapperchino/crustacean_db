use std::{
    cell::OnceCell,
    ops::Range,
    path::Path,
    rc::{Rc, Weak},
};

use bytes::Bytes;
use crustacean_native_files::disk::Disk;
use crustacean_redwood_pager::{
    ids::Version,
    journal::Tally,
    meter::{Access, Count, Meter, Origin},
    page::Dimensions,
    pager::Pager,
    platform::{Platform, Presence},
    queue::Counts,
};
use crustacean_redwood_tree::link::Link;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::Operation,
    promise::{Promise, Promised},
};
use crustacean_storage::host::{Opening, Removal, Volume};
use futures::{FutureExt, TryFutureExt};

use crate::{file::NativeFile, leaf::NativePage, pantry::Pantry};

pub trait Ground: Volume {
    fn presence(&self, path: &str) -> Presence;
}

impl Ground for Disk {
    fn presence(&self, path: &str) -> Presence {
        match Path::new(path).exists() {
            true => Presence::Existing,
            false => Presence::Absent,
        }
    }
}

pub struct Moment {
    pub version: Version,
    pub record: Bytes,
    pub root: OnceCell<Option<Link>>,
}

struct Plot<G: Ground> {
    ground: G,
    path: String,
    pantry: Pantry,
    closed: Promise<()>,
    pager: OnceCell<Weak<Pager<Site<G>>>>,
}

pub struct Site<G: Ground>(Rc<Plot<G>>);

impl<G: Ground> Clone for Site<G> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

fn described(event: Event, names: [&'static std::ffi::CStr; 3], counts: Counts) -> Event {
    let [records, pages, density] = names;
    let per_page = match counts.pages {
        ..=0 => 0.0,
        pages => counts.records as f64 / pages as f64,
    };
    event
        .detail(records, counts.records)
        .detail(pages, counts.pages)
        .detail(density, per_page)
}

impl<G: Ground> Site<G> {
    pub fn new(ground: G, path: String, pantry: Pantry) -> Self {
        Self(Rc::new(Plot {
            ground,
            path,
            pantry,
            closed: Promise::default(),
            pager: OnceCell::new(),
        }))
    }

    pub fn employ(&self, pager: &Rc<Pager<Self>>) {
        self.0.pager.get_or_init(|| Rc::downgrade(pager));
        self.0.pantry.watch(pager.turns());
    }

    pub fn closed(&self) -> Promised<()> {
        self.0.closed.promised()
    }

    pub fn path(&self) -> &str {
        &self.0.path
    }

    pub fn change(&self, change: impl FnOnce(&mut Tally)) {
        self.0.pantry.change(change);
    }

    pub fn described(&self, event: Event) -> Event {
        let pager = self.0.pager.get().and_then(Weak::upgrade);
        let known = pager.and_then(|pager| pager.statistics());
        let named = event.detail(c"FileName", self.0.path.clone());
        known.map_or(named.clone(), |now| {
            let physical = now.geometry.page.physical as i64;
            let sized = named
                .detail(c"LogicalFileSize", now.page_count * physical)
                .detail(c"PhysicalFileSize", now.planned_pages * physical)
                .detail(c"CommittedVersion", now.committed.0)
                .detail(c"LogicalPageSize", now.geometry.page.logical)
                .detail(c"PhysicalPageSize", physical);
            let queues = [
                (
                    [
                        c"RemapQueueRecords",
                        c"RemapQueuePages",
                        c"RemapQueueRecordsPerPage",
                    ],
                    now.remaps,
                ),
                (
                    [
                        c"FreeQueueRecords",
                        c"FreeQueuePages",
                        c"FreeQueueRecordsPerPage",
                    ],
                    now.delayed,
                ),
                (
                    [
                        c"DelayedFreeQueueRecords",
                        c"DelayedFreeQueuePages",
                        c"DelayedFreeQueueRecordsPerPage",
                    ],
                    now.free,
                ),
                (
                    [
                        c"UsedExtentQueueRecords",
                        c"UsedExtentQueuePages",
                        c"UsedExtentQueueRecordsPerPage",
                    ],
                    now.used_extents,
                ),
                (
                    [
                        c"FreeExtentQueueRecords",
                        c"FreeExtentQueuePages",
                        c"FreeExtentQueueRecordsPerPage",
                    ],
                    now.free_extents,
                ),
            ];
            queues.into_iter().fold(sized, |event, (names, counts)| {
                described(event, names, counts)
            })
        })
    }
}

impl<G: Ground> Meter for Site<G> {
    fn count(&self, count: Count) {
        self.change(|tally| {
            let known = &mut tally.operations;
            let counter = match count {
                Count::DiskWrite => &mut known.disk_writes,
                Count::DiskRead => &mut known.disk_reads,
                Count::RemapFree => &mut known.remap_frees,
                Count::RemapCopy => &mut known.remap_copies,
                Count::RemapSkip => &mut known.remap_skips,
                Count::CacheHit => &mut known.cache_hits,
                Count::CacheMiss => &mut known.cache_misses,
                Count::ProbeHit => &mut known.probe_hits,
                Count::ProbeMiss => &mut known.probe_misses,
                Count::EvictUnhit => &mut known.unhit_evictions,
                Count::EvictFail => &mut known.failed_evictions,
            };
            *counter = counter.wrapping_add(1);
        });
    }

    fn observe(&self, access: Access, origin: Origin) {
        self.change(|tally| {
            let pages = tally.at_height(origin.level.0 as usize);
            let counter = &mut pages.accesses.0[access as usize][origin.reason.0 as usize];
            *counter = counter.wrapping_add(1);
        });
    }
}

impl<G: Ground> Platform for Site<G> {
    type Host = G;
    type Page = NativePage;
    type File = NativeFile<G::File>;
    type Snapshot = Rc<Moment>;

    fn host(&self) -> &G {
        &self.0.ground
    }

    fn blank(&self, dimensions: Dimensions) -> NativePage {
        NativePage::blank(dimensions)
    }

    fn presence(&self, path: &str) -> Presence {
        self.0.ground.presence(path)
    }

    fn open(&self, path: &str, presence: Presence) -> Operation<Self::File> {
        let opening = match presence {
            Presence::Absent => Opening::Creating,
            Presence::Existing => Opening::Existing,
        };
        let opened = self.0.ground.open(path, opening);
        opened.map_ok(NativeFile).boxed_local()
    }

    fn delete(&self, path: &str) -> Operation<()> {
        self.0.ground.remove(path, Removal::Durable)
    }

    fn snapshot(&self, version: Version, record: &Bytes) -> Rc<Moment> {
        Rc::new(Moment {
            version,
            record: record.clone(),
            root: OnceCell::new(),
        })
    }

    fn is_idle(&self, snapshot: &Rc<Moment>) -> bool {
        Rc::strong_count(snapshot) == 1
    }

    fn unlock(&self, _page: &NativePage) -> Operation<()> {
        Promised::settled(Ok(())).boxed_local()
    }

    fn excuse_page(&self, fault: Fault) -> Fault {
        fault
    }

    fn excuse_blocks(&self, _path: &str, _blocks: Range<i64>, fault: Fault) -> Fault {
        fault
    }

    fn excuse_restart(&self, fault: Fault) -> Fault {
        fault
    }

    fn resized(&self, _page_size: usize) {}

    fn recovered(&self, presence: Presence) -> Result<(), Fault> {
        let existing = i64::from(presence == Presence::Existing);
        let event = Event::info(c"RedwoodRecoveredPager").detail(c"OpenedExisting", existing);
        self.0.ground.report(self.described(event));
        Ok(())
    }

    fn drained(&self) -> Result<(), Fault> {
        let event = Event::info(c"RedwoodClearRemapQueue");
        self.0.ground.report(self.described(event));
        Ok(())
    }

    fn closed(&self) {
        self.0.closed.settle(Ok(()));
    }
}
