use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_redwood_pager::{
    disk::Storage,
    journal::Operations,
    pager::{Disposal, Pager},
    settings::{Eviction, Settings},
};
use crustacean_redwood_tree::{
    btree::BTree,
    cursor::Direction,
    engine::{Health, Inspection, Opening, Retirement, open_engine, retire_engine},
    foundation::Wishes,
    pager::{Caching, Pager as TreePager, Purpose},
    record::Record,
    search::Appetite,
    shelf::{Settings as Manners, Shelf as Desk, SweepLimits},
    split::Slack,
    store::{Ending, Prefetching, Range, Sink, read_range, read_value},
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::Operation,
    promise::{Promise, Promised},
};
use crustacean_storage::table::{Extent, Limits, Order, Row, Scan};
use futures::{FutureExt, TryFutureExt, future::select};

use crate::{
    ground::{Ground, Site},
    tree::{NativePager, NativeTree},
};

pub use crate::pantry::Pantry;

const PAGE_SIZE: usize = 8192;
const EXTENT_SIZE: usize = 32 << 20;
const EXTENT_READ_SIZE: usize = 1 << 20;
const CLEANUP_WINDOW: u64 = 4 << 30;
const CLEANUP_TOLERANCE: f64 = 0.05;
const CONCURRENT_EXTENT_READS: i64 = 4;
const GROWTH_PAGES: i64 = 20_000;
const IO_SLOTS: i32 = 64;
const IO_WEIGHTS: [i32; 4] = [32; 4];
const EVICTION_ATTEMPTS: u32 = 100;
const MANNERS: Manners = Manners {
    slack: Slack {
        largest: 0.33,
        spread: 0.5,
    },
    cached_from_height: 2,
    imbalance: 2,
    sweep: SweepLimits {
        batch: 10,
        fewest_pages: 0,
        most_pages: 1_000_000,
    },
};

#[derive(Clone, Copy, Debug)]
pub struct Sizes {
    pub page: usize,
    pub extent: usize,
    pub growth_pages: i64,
    pub cleanup_window: u64,
}

impl Sizes {
    pub const USUAL: Self = Self {
        page: PAGE_SIZE,
        extent: EXTENT_SIZE,
        growth_pages: GROWTH_PAGES,
        cleanup_window: CLEANUP_WINDOW,
    };

    fn settings(self, path: String) -> Settings {
        Settings {
            path,
            storage: Storage::File,
            page_size: self.page,
            extent_size: self.extent,
            cleanup_window: self.cleanup_window,
            cleanup_tolerance: CLEANUP_TOLERANCE,
            concurrent_extent_reads: CONCURRENT_EXTENT_READS,
            extent_read_size: EXTENT_READ_SIZE,
            growth_pages: self.growth_pages,
            io_slots: IO_SLOTS,
            io_weights: IO_WEIGHTS.to_vec(),
            eviction: Eviction::UpdatedFirst,
            eviction_attempts: EVICTION_ATTEMPTS,
        }
    }
}

struct Rooms<G: Ground> {
    ground: G,
    path: String,
    site: Site<G>,
    pager: Rc<NativePager<G>>,
    tree: RefCell<Option<Rc<BTree<G, NativeTree<G>>>>>,
    tree_failure: Promised<()>,
    next: Cell<Version>,
    latest: RefCell<Promised<()>>,
    failed: Promise<()>,
    stopped: Promise<()>,
}

pub struct NativeStore<G: Ground>(Rc<Rooms<G>>);

impl<G: Ground> Clone for NativeStore<G> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

#[derive(Default)]
struct Basket(Vec<Row>);

impl<P: TreePager> Sink<P> for Basket {
    fn take(&mut self, record: Record<'_>) {
        self.0.push(Row {
            key: Bytes::copy_from_slice(record.key),
            value: record.value.map(Bytes::copy_from_slice).unwrap_or_default(),
        });
    }

    fn hold(&mut self, _page: &P::Page) {}
}

impl<G: Ground> NativeStore<G> {
    pub fn open(ground: G, path: String, pantry: Pantry, sizes: Sizes, wishes: Wishes) -> Self {
        let shelf = pantry.shelf();
        let site = Site::new(ground.clone(), path.clone(), pantry);
        let pager = Pager::new(site.clone(), sizes.settings(path.clone()), shelf.clone());
        site.employ(&pager);
        pager.start();
        let tree = NativeTree::new(pager.clone(), site.clone(), wishes);
        let tree_failure = tree.failure();
        let desk = Desk::new(ground.clone(), tree, MANNERS, shelf.reserved(), None);
        Self(Rc::new(Rooms {
            ground,
            path,
            site,
            pager,
            tree: RefCell::new(Some(Rc::new(BTree::open(desk)))),
            tree_failure,
            next: Cell::new(Version(0)),
            latest: RefCell::new(Promised::settled(Ok(()))),
            failed: Promise::default(),
            stopped: Promise::default(),
        }))
    }

    fn tree(&self) -> Result<Rc<BTree<G, NativeTree<G>>>, Fault> {
        self.0.tree.borrow().clone().ok_or(Fault::CANCELLED)
    }

    fn noting<T: 'static>(
        &self,
        work: impl Future<Output = Result<T, Fault>> + 'static,
    ) -> Operation<T> {
        let failed = self.0.failed.clone();
        work.map(move |outcome| {
            outcome.inspect_err(|fault| {
                if *fault != Fault::CANCELLED {
                    failed.settle(Err(*fault));
                }
            })
        })
        .boxed_local()
    }

    pub fn opened(&self) -> Operation<()> {
        self.noting(open_engine(Entrance(self.clone())))
    }

    pub fn failure(&self) -> Operation<()> {
        let pager = self.0.pager.failure().into_future();
        let tree = self.0.tree_failure.clone();
        let either = select(pager.boxed_local(), tree).map(|ended| ended.factor_first().0);
        select(self.0.failed.promised(), either.boxed_local())
            .map(|ended| ended.factor_first().0)
            .boxed_local()
    }

    fn count(&self, change: impl FnOnce(&mut Operations)) {
        self.0.site.change(|tally| change(&mut tally.operations));
    }

    pub fn set(&self, key: &[u8], value: &[u8]) {
        if let Ok(tree) = self.tree() {
            self.count(|work| {
                work.sets += 1;
                work.set_key_bytes += key.len() as u32;
                work.set_value_bytes += value.len() as u32;
            });
            tree.set(key, value);
        }
    }

    pub fn clear(&self, range: &KeyRange) {
        let (begin, end) = (range.begin(), range.end());
        let is_one_key =
            end.len() == begin.len() + 1 && end.starts_with(begin) && end.ends_with(&[0]);
        if let Ok(tree) = self.tree() {
            self.count(|work| {
                work.clears += 1;
                work.key_clears += u32::from(is_one_key);
            });
            match is_one_key {
                true => tree.clear_key(begin),
                false => tree.clear(begin, end),
            }
        }
    }

    pub fn commit(&self) -> Operation<()> {
        let version = self.0.next.get();
        match self.tree() {
            Err(fault) => Promised::settled(Err(fault)).boxed_local(),
            Ok(tree) => {
                let committed = tree.commit(version);
                self.0.latest.replace(committed.clone());
                tree.retain_from(version);
                self.0.next.set(version.next());
                self.noting(committed)
            }
        }
    }

    pub fn read(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        let (tree, key) = (self.tree(), Bytes::copy_from_slice(key));
        self.noting(async move {
            let tree = tree?;
            let search = tree.search(tree.committed(), Purpose::PointRead, Caching::Keep)?;
            let mut basket = Basket::default();
            read_value(search, &key, &mut basket).await?;
            Ok(basket.0.pop().map(|row| row.value))
        })
    }

    pub fn scan(&self, range: &KeyRange, limits: Limits, order: Order) -> Operation<Vec<Row>> {
        let page = self.page(range, limits, order);
        page.map_ok(|page| page.rows).boxed_local()
    }

    pub fn page(&self, range: &KeyRange, limits: Limits, order: Order) -> Operation<Scan> {
        let (tree, range) = (self.tree(), range.clone());
        self.noting(async move {
            let tree = tree?;
            let search = tree.search(tree.committed(), Purpose::RangeRead, Caching::Keep)?;
            let mut basket = Basket::default();
            let range = Range {
                begin: range.begin(),
                end: range.end(),
                direction: match order {
                    Order::Ascending => Direction::Forward,
                    Order::Descending => Direction::Backward,
                },
                appetite: Appetite {
                    records: limits.rows as i64,
                    bytes: limits.bytes,
                },
                prefetching: Prefetching::Siblings,
            };
            let ending = read_range(search, range, &mut basket).await?;
            Ok(Scan {
                rows: basket.0,
                extent: match ending {
                    Ending::Exhausted => Extent::Exhausted,
                    Ending::Satisfied => Extent::Limited,
                },
            })
        })
    }

    pub fn close(&self, disposal: Disposal) -> Operation<()> {
        let retirement = Exit {
            store: self.clone(),
            disposal,
        };
        retire_engine(retirement).boxed_local()
    }

    pub fn bytes(&self) -> i64 {
        self.0.pager.statistics().map_or(0, |known| {
            known.planned_pages * known.geometry.page.physical as i64
        })
    }

    pub fn clear_and_audit(&self) -> Operation<()> {
        match self.tree() {
            Err(fault) => Promised::settled(Err(fault)).boxed_local(),
            Ok(tree) => tree.clear_and_audit(),
        }
    }
}

struct Entrance<G: Ground>(NativeStore<G>);

impl<G: Ground> Opening for Entrance<G> {
    fn report_start(&self) {
        let Rooms { ground, path, .. } = self.0.0.as_ref();
        ground.report(Event::info(c"RedwoodInit").detail(c"FilePrefix", path.clone()));
    }

    fn open(&self) -> Operation<()> {
        match self.0.tree() {
            Err(fault) => Promised::settled(Err(fault)).boxed_local(),
            Ok(tree) => tree.opened().boxed_local(),
        }
    }

    fn adopt(&self) {
        let Rooms {
            ground,
            path,
            pager,
            next,
            ..
        } = self.0.0.as_ref();
        let committed = Version(pager.last_committed().0);
        ground.report(
            Event::info(c"RedwoodInitComplete")
                .detail(c"Filename", path.clone())
                .detail(c"Version", committed.0),
        );
        next.set(committed.next());
    }
}

struct Exit<G: Ground> {
    store: NativeStore<G>,
    disposal: Disposal,
}

impl<G: Ground> Exit<G> {
    fn report(&self, kind: &'static std::ffi::CStr) {
        let Rooms { ground, path, .. } = self.store.0.as_ref();
        let disposed = i64::from(self.disposal == Disposal::Delete);
        ground.report(
            Event::info(kind)
                .detail(c"Filename", path.clone())
                .detail(c"Dispose", disposed),
        );
    }
}

impl<G: Ground> Retirement for Exit<G> {
    fn begin(&self) {
        self.report(c"RedwoodShutdown");
    }

    fn inspection(&self) -> Inspection {
        Inspection::Waived
    }

    fn last_commit(&self) -> Operation<()> {
        self.store.0.latest.borrow().clone().boxed_local()
    }

    fn forget_commit(&self) {
        self.store.0.latest.replace(Promised::settled(Ok(())));
    }

    fn health(&self) -> Health {
        match self.store.0.failed.is_settled() {
            true => Health::Failed,
            false => Health::Sound,
        }
    }

    fn clear_and_audit(&self) -> Operation<()> {
        self.store.clear_and_audit()
    }

    fn dismiss_users(&self) {
        self.store.0.failed.settle(Err(Fault::CANCELLED));
    }

    fn close_tree(&self) -> Operation<()> {
        let Rooms {
            tree, pager, site, ..
        } = self.store.0.as_ref();
        let closed = site.closed();
        drop(tree.take());
        pager.clone().close(self.disposal);
        closed.boxed_local()
    }

    fn finish(&self) {
        self.report(c"RedwoodShutdownComplete");
        self.store.0.stopped.settle(Ok(()));
    }
}
