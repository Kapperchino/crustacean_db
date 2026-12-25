use crustacean_exported::exported;
use std::{
    cell::{Cell, RefCell},
    cmp::Ordering,
    ffi::c_void,
    rc::Rc,
};

use crustacean_core::version::Version;
use crustacean_redwood_tree::{
    btree::BTree,
    cursor::Direction,
    pager::{Caching, Purpose},
    record::Record,
    search::{Appetite, Found, Search},
    shelf::{Settings, Shelf, SweepLimits},
    split::Slack,
    store::{Ending, Prefetching, Range, Sink, read_range, read_value},
    witness::Witness,
};
use crustacean_runtime::fault::Fault;

use crate::{
    flow::{Delivery, Outcome, RawCompletion},
    host::FlowHost,
    memory::{Items, Span},
    tree_pager::{FlowPage, FlowPager, RawHost, RawPage},
};

type Tree = BTree<FlowHost, FlowPager>;
type FlowSearch = Search<FlowHost, FlowPager>;

#[repr(C)]
pub struct RawOptions {
    name: Items<u8>,
    is_witnessed: i32,
    imbalance: i32,
    largest_slack: f64,
    slack_spread: f64,
    cached_from_height: i64,
    swept_at_once: i64,
    fewest_swept: i64,
    most_swept: i64,
}

impl RawOptions {
    fn settings(&self) -> Settings {
        Settings {
            slack: Slack {
                largest: self.largest_slack,
                spread: self.slack_spread,
            },
            cached_from_height: self.cached_from_height,
            imbalance: self.imbalance as usize,
            sweep: SweepLimits {
                batch: self.swept_at_once as usize,
                fewest_pages: self.fewest_swept,
                most_pages: self.most_swept,
            },
        }
    }

    unsafe fn witness(&self) -> Option<Rc<Witness>> {
        (self.is_witnessed != 0).then(|| unsafe { witness_named(&self.name) })
    }
}

unsafe fn witness_named(name: &Items<u8>) -> Rc<Witness> {
    Witness::named(&String::from_utf8_lossy(unsafe { name.as_slice() }))
}

#[derive(Clone, Copy)]
#[repr(u32)]
#[allow(dead_code)]
pub enum RawPurpose {
    PointRead,
    FetchRange,
    RangeRead,
}

impl From<RawPurpose> for Purpose {
    fn from(purpose: RawPurpose) -> Self {
        match purpose {
            RawPurpose::PointRead => Self::PointRead,
            RawPurpose::FetchRange => Self::FetchRange,
            RawPurpose::RangeRead => Self::RangeRead,
        }
    }
}

fn caching(bypasses_cache: i32) -> Caching {
    match bypasses_cache {
        0 => Caching::Keep,
        _ => Caching::Bypass,
    }
}

fn direction(is_backward: i32) -> Direction {
    match is_backward {
        0 => Direction::Forward,
        _ => Direction::Backward,
    }
}

#[repr(C)]
pub struct RawQuery {
    range: Span,
    rows: i64,
    bytes: i64,
    purpose: RawPurpose,
    is_backward: i32,
    bypasses_cache: i32,
    prefetches: i32,
}

impl Delivery for Ending {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        match self {
            Self::Satisfied => 1,
            Self::Exhausted => 0,
        }
    }
}

struct Compared(Found);

impl Delivery for Compared {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        let order = match self.0 {
            Found::Near(order) => order,
            Found::Nothing => Ordering::Equal,
        };
        order as i64 as u64
    }
}

unsafe extern "C-unwind" {
    fn crustacean_tree_range_take(sink: *mut c_void, key: Items<u8>, value: Items<u8>);
    fn crustacean_tree_range_hold(sink: *mut c_void, page: *const RawPage);
    fn crustacean_tree_value_take(sink: *mut c_void, value: Items<u8>);
    fn crustacean_tree_value_hold(sink: *mut c_void, page: *const RawPage);
}

struct RangeSink(*mut c_void);

impl Sink<FlowPager> for RangeSink {
    fn take(&mut self, record: Record<'_>) {
        let value = Items::from(record.value.unwrap_or_default());
        unsafe { crustacean_tree_range_take(self.0, Items::from(record.key), value) };
    }

    fn hold(&mut self, page: &FlowPage) {
        unsafe { crustacean_tree_range_hold(self.0, page.as_ptr()) };
    }
}

struct ValueSink(*mut c_void);

impl Sink<FlowPager> for ValueSink {
    fn take(&mut self, record: Record<'_>) {
        let value = Items::from(record.value.unwrap_or_default());
        unsafe { crustacean_tree_value_take(self.0, value) };
    }

    fn hold(&mut self, page: &FlowPage) {
        unsafe { crustacean_tree_value_hold(self.0, page.as_ptr()) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_btree_open(
    host: *mut RawHost,
    meter: &'static Cell<i64>,
    options: &RawOptions,
) -> *mut Tree {
    let witness = unsafe { options.witness() };
    let shelf = Shelf::new(
        FlowHost { id: [0; 2] },
        FlowPager(host),
        options.settings(),
        meter,
        witness,
    );
    Box::into_raw(Box::new(BTree::open(shelf)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_btree_close(tree: *mut Tree) {
    drop(unsafe { Box::from_raw(tree) });
}

#[exported]
pub extern "C-unwind" fn crustacean_btree_opened(tree: &Tree, completion: RawCompletion) -> u64 {
    completion.run(tree.opened())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_btree_set(
    tree: &Tree,
    key: Items<u8>,
    value: Items<u8>,
) {
    unsafe { tree.set(key.as_slice(), value.as_slice()) };
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_btree_clear_key(tree: &Tree, key: Items<u8>) {
    tree.clear_key(unsafe { key.as_slice() });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_btree_clear(tree: &Tree, range: Span) {
    let (begin, end) = unsafe { range.as_slices() };
    tree.clear(begin, end);
}

#[exported]
pub extern "C-unwind" fn crustacean_btree_retain_from(tree: &Tree, version: i64) {
    tree.retain_from(Version(version));
}

#[exported]
pub extern "C-unwind" fn crustacean_btree_commit(
    tree: &Tree,
    version: i64,
    completion: RawCompletion,
) -> u64 {
    completion.run(tree.commit(Version(version)))
}

#[exported]
pub extern "C-unwind" fn crustacean_btree_clear_and_audit(
    tree: &Tree,
    completion: RawCompletion,
) -> u64 {
    completion.run(tree.clear_and_audit())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_btree_read_range(
    tree: &Tree,
    query: &RawQuery,
    sink: *mut c_void,
    completion: RawCompletion,
) -> u64 {
    let (begin, end) = unsafe { query.range.as_slices() };
    let (begin, end) = (Box::<[u8]>::from(begin), Box::<[u8]>::from(end));
    let appetite = Appetite {
        records: query.rows,
        bytes: query.bytes,
    };
    let direction = direction(query.is_backward);
    let prefetching = match query.prefetches {
        0 => Prefetching::Nothing,
        _ => Prefetching::Siblings,
    };
    let search = tree.search(
        tree.committed(),
        query.purpose.into(),
        caching(query.bypasses_cache),
    );
    completion.run(async move {
        let range = Range {
            begin: &begin,
            end: &end,
            direction,
            appetite,
            prefetching,
        };
        read_range(search?, range, &mut RangeSink(sink)).await
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_btree_read_value(
    tree: &Tree,
    key: Items<u8>,
    bypasses_cache: i32,
    sink: *mut c_void,
    completion: RawCompletion,
) -> u64 {
    let key = Box::<[u8]>::from(unsafe { key.as_slice() });
    let search = tree.search(
        tree.committed(),
        Purpose::PointRead,
        caching(bypasses_cache),
    );
    completion.run(async move { read_value(search?, &key, &mut ValueSink(sink)).await })
}

struct Loaned {
    place: Rc<RefCell<Option<FlowSearch>>>,
    search: Option<FlowSearch>,
}

impl Loaned {
    fn from(place: Rc<RefCell<Option<FlowSearch>>>) -> Self {
        Self {
            search: place.take(),
            place,
        }
    }

    fn search(&mut self) -> &mut FlowSearch {
        self.search
            .as_mut()
            .expect("a search is used by one reader at a time")
    }
}

impl Drop for Loaned {
    fn drop(&mut self) {
        if let Some(search) = self.search.take() {
            self.place.replace(Some(search));
        }
    }
}

pub struct Explorer(Rc<RefCell<Option<FlowSearch>>>);

impl Explorer {
    fn run<T: Delivery + 'static>(
        &self,
        completion: RawCompletion,
        explore: impl AsyncFnOnce(&mut FlowSearch) -> Result<T, Fault> + 'static,
    ) -> u64 {
        let place = self.0.clone();
        completion.run(async move {
            let mut loaned = Loaned::from(place);
            explore(loaned.search()).await
        })
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_btree_search(
    tree: &Tree,
    version: i64,
    purpose: RawPurpose,
    bypasses_cache: i32,
    outcome: &mut Outcome,
) -> *mut Explorer {
    match tree.search(Version(version), purpose.into(), caching(bypasses_cache)) {
        Ok(search) => {
            *outcome = Outcome::from(Ok(0));
            let place = Rc::new(RefCell::new(Some(search)));
            Box::into_raw(Box::new(Explorer(place)))
        }
        Err(fault) => {
            *outcome = Outcome::from(fault);
            std::ptr::null_mut()
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tree_search_close(search: *mut Explorer) {
    drop(unsafe { Box::from_raw(search) });
}

#[exported]
pub extern "C-unwind" fn crustacean_tree_search_open(
    search: &Explorer,
    completion: RawCompletion,
) -> u64 {
    search.run(completion, async |search| search.open().await)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tree_search_seek(
    search: &Explorer,
    key: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let key = Box::<[u8]>::from(unsafe { key.as_slice() });
    search.run(completion, async move |search| {
        search.seek(&key).await.map(Compared)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tree_search_at_least(
    search: &Explorer,
    key: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let key = Box::<[u8]>::from(unsafe { key.as_slice() });
    search.run(completion, async move |search| {
        search.seek_at_least(&key).await
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tree_search_less_than(
    search: &Explorer,
    key: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let key = Box::<[u8]>::from(unsafe { key.as_slice() });
    search.run(completion, async move |search| {
        search.seek_less_than(&key).await
    })
}

#[exported]
pub extern "C-unwind" fn crustacean_tree_search_step(
    search: &Explorer,
    is_backward: i32,
    completion: RawCompletion,
) -> u64 {
    let direction = direction(is_backward);
    search.run(completion, async move |search| search.step(direction).await)
}

#[repr(C)]
pub struct RawPosition {
    key: Items<u8>,
    value: Items<u8>,
    is_placed: i32,
}

impl RawPosition {
    fn nowhere() -> Self {
        Self {
            key: Items::from([].as_slice()),
            value: Items::from([].as_slice()),
            is_placed: 0,
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_tree_search_position(search: &Explorer) -> RawPosition {
    let search = search.0.borrow();
    let leaf = search
        .as_ref()
        .filter(|search| search.is_placed())
        .and_then(Search::lowest);
    leaf.and_then(|leaf| {
        leaf.cursor.item(leaf.tree()).map(|item| RawPosition {
            key: Items::from(item.record().key),
            value: Items::from(item.record().value.unwrap_or_default()),
            is_placed: 1,
        })
    })
    .unwrap_or_else(RawPosition::nowhere)
}

#[exported]
pub extern "C-unwind" fn crustacean_tree_search_page(search: &Explorer) -> *const RawPage {
    let search = search.0.borrow();
    let leaf = search.as_ref().and_then(Search::lowest);
    leaf.map_or(std::ptr::null(), |leaf| leaf.page.as_ptr())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tree_search_prefetch(
    search: &Explorer,
    limit: Items<u8>,
    is_backward: i32,
    records: i64,
    bytes: i64,
) -> Outcome {
    let limit = unsafe { limit.as_slice() };
    let appetite = Appetite { records, bytes };
    let search = search.0.borrow();
    Outcome::from(search.as_ref().map_or(Ok(0), |search| {
        search
            .prefetch(direction(is_backward), limit, appetite)
            .map(|()| 0)
    }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tree_witness_samples(name: Items<u8>) -> usize {
    unsafe { witness_named(&name) }.samples()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tree_witness_sample(
    name: Items<u8>,
    index: usize,
) -> Items<u8> {
    Items::from(&*unsafe { witness_named(&name) }.sample(index))
}
