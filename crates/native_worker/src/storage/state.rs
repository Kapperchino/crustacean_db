use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    convert::Infallible,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, range_map::RangeMap, version::Version};
use crustacean_runtime::{
    crew::Crew,
    fault::Fault,
    host::Host,
    notified::Notified,
    permits::Permits,
    promise::{Promise, Promised},
    trigger::{Trigger, Watched},
};
use crustacean_storage_server::{
    arriving::Arriving,
    clock::LATEST,
    delivery::Phase,
    durability::{Budget, Progress},
    estate::{Deed, Estate, Layout, Tenancy},
    feed_copy::Extent,
    foresight::Effect,
    oversight::Running,
};
use crustacean_wire::uid::Uid;

use super::{
    alarms::Alarms,
    feed_service::FIRST,
    feed_store::{Audiences, Feed, FeedStore, description_row, durable_rows},
    gauges::Boundaries,
    injection::Turns,
    ledger::Count,
    letters::Letter,
    rows::{self, Book, Flag, Format},
    tenants::{StoredTenant, Tenants, tenant_key},
    vault::{Change, Destination, Vault},
};

pub type Update = RefCell<Vec<Letter>>;
pub type Arrival = Rc<Arriving<Update>>;
pub type Ground<H> = Estate<H, Arrival, Infallible>;

const FETCHES: i64 = 2;
const FEED_FETCHES: i64 = 6;
const EVERY_KEY: &[u8] = b"\xff\xff";

fn settled() -> Promise<()> {
    let promise = Promise::default();
    promise.settle(Ok(()));
    promise
}

pub fn every_key() -> KeyRange {
    KeyRange::until_key(EVERY_KEY.into())
}

pub struct Versions {
    pub current: Notified<Version>,
    pub previous: Cell<Version>,
    pub desired: Notified<Version>,
    pub oldest: Notified<Version>,
    pub durable: Notified<Version>,
    pub committed: Notified<Version>,
    pub recoverable: Cell<Version>,
    pub logged: Cell<Version>,
    pub with_data: Cell<Version>,
    pub restored: Cell<Version>,
    pub reboots_after: Cell<Version>,
    pub initial: Cell<Version>,
}

impl Default for Versions {
    fn default() -> Self {
        let zero = || Notified::new(Version(0));
        Self {
            current: zero(),
            previous: Cell::default(),
            desired: zero(),
            oldest: zero(),
            durable: zero(),
            committed: zero(),
            recoverable: Cell::default(),
            logged: Cell::default(),
            with_data: Cell::default(),
            restored: Cell::default(),
            reboots_after: Cell::new(Version::LAST),
            initial: Cell::new(Version(1)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Reach(Version);

impl Default for Reach {
    fn default() -> Self {
        Self(Version::NONE)
    }
}

#[derive(Default)]
pub struct Reaches(RefCell<RangeMap<Reach, Boundaries>>);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reached {
    pub range: KeyRange,
    pub newest: Version,
}

impl Reaches {
    pub fn set(&self, range: &KeyRange, newest: Version) {
        let changed = self.0.borrow().assign(range, Reach(newest));
        self.0.replace(changed);
    }

    pub fn at(&self, key: &[u8]) -> Version {
        self.0.borrow().at(key).0
    }

    pub fn within(&self, range: &KeyRange) -> Vec<Reached> {
        let reaches = self.0.borrow();
        let segments = reaches.segments(range).map(|segment| Reached {
            range: segment.range,
            newest: segment.value.0,
        });
        segments.collect()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Assignment {
    pub version: Version,
    pub range: KeyRange,
}

#[derive(Default)]
pub struct Assignments {
    tracked_from: Cell<Option<Version>>,
    history: RefCell<Vec<Assignment>>,
}

impl Assignments {
    pub fn tracked_from(&self) -> Option<Version> {
        self.tracked_from.get()
    }

    pub fn track(&self, from: Option<Version>) {
        self.tracked_from.set(from);
    }

    pub fn add(&self, version: Version, range: &KeyRange) {
        let range = range.clone();
        self.history
            .borrow_mut()
            .push(Assignment { version, range });
    }

    pub fn clear(&self) {
        self.history.borrow_mut().clear();
    }

    pub fn since(&self, version: Version) -> Vec<Assignment> {
        let history = self.history.borrow();
        let later = history.iter().filter(|entry| entry.version >= version);
        later.cloned().collect()
    }
}

pub struct Purse {
    left: Cell<i64>,
    whole: i64,
    used: Watched<Budget>,
}

impl Purse {
    pub fn new(whole: i64) -> Self {
        Self {
            left: Cell::new(whole),
            whole,
            used: Watched::new(Budget::Left),
        }
    }

    pub fn budget(&self) -> Budget {
        self.used.get()
    }

    pub fn changed(&self) -> Promised<()> {
        self.used.next_change()
    }

    pub fn grant(&self, bytes: i64) {
        self.left.update(|left| left + bytes);
        self.used.set(match self.left.get() {
            ..=0 => Budget::Used,
            _ => Budget::Left,
        });
    }

    pub fn renew(&self) {
        self.left.set(self.whole);
        self.used.set(Budget::Left);
    }
}

#[derive(Default)]
pub struct Runs(RefCell<BTreeMap<Uid, Running>>);

impl Runs {
    pub fn begin(&self, fetch: Uid, running: Running) {
        self.0.borrow_mut().insert(fetch, running);
    }

    pub fn end(&self, fetch: Uid) {
        self.0.borrow_mut().remove(&fetch);
    }

    pub fn every(&self) -> Vec<Running> {
        self.0.borrow().values().cloned().collect()
    }
}

pub struct State<H: Host> {
    pub host: H,
    pub vault: Rc<Vault<H>>,
    pub versions: Versions,
    pub ground: Ground<H>,
    pub available: Reaches,
    pub dirty: Reaches,
    pub purse: Purse,
    pub journal_lock: Rc<Permits<H>>,
    pub fetches: Rc<Permits<H>>,
    pub feed_fetches: Rc<Permits<H>>,
    pub running: Runs,
    pub alarms: Rc<Alarms>,
    pub tenants: Tenants,
    pub assignments: Assignments,
    pub feeds: FeedStore<H>,
    pub audiences: Audiences,
    pub updated: Trigger,
    pub trouble: Promise<()>,
    pub fetched: Cell<i64>,
    pub turns: Turns,
    pub round: RefCell<Promise<()>>,
    pub started: Promise<()>,
    pub crew: Crew,
}

impl<H: Host> State<H> {
    pub fn new(vault: Rc<Vault<H>>, purse: Purse) -> Result<Rc<Self>, Fault> {
        let host = vault.host.clone();
        let state = Self {
            versions: Versions::default(),
            ground: Estate::new(host.clone()),
            available: Reaches::default(),
            dirty: Reaches::default(),
            purse,
            journal_lock: Permits::new(host.clone(), 1),
            fetches: Permits::new(host.clone(), FETCHES),
            feed_fetches: Permits::new(host.clone(), FEED_FETCHES),
            running: Runs::default(),
            alarms: Rc::default(),
            tenants: Tenants::default(),
            assignments: Assignments::default(),
            feeds: FeedStore::new(host.clone()),
            audiences: Audiences::default(),
            updated: Trigger::default(),
            trouble: Promise::default(),
            fetched: Cell::default(),
            turns: Turns::default(),
            round: RefCell::new(settled()),
            started: Promise::default(),
            crew: Crew::default(),
            host,
            vault,
        };
        let nobody = Tenancy::Unassigned;
        state
            .ground
            .place(Layout::Logical, every_key(), nobody, Deed::default())?;
        Ok(Rc::new(state))
    }

    pub fn found_store(&self, id: Uid) {
        let vault = &self.vault;
        let version = self.versions.current.get();
        vault.write_row(rows::FORMAT, Format::Ranges.text());
        vault.write_row(rows::ID, &rows::identity(id));
        vault.write_version(version);
        for book in [Book::Assigned, Book::Available] {
            vault.write_row(&book.prefix(), Flag::Unset.text());
        }
        for (tenant, latch) in self.tenants.current() {
            let key = Bytes::copy_from_slice(&tenant_key(tenant));
            vault.write_row(&Book::Tenants.row(&key), &StoredTenant { latch }.encoded());
        }
    }

    pub fn begin_at(&self, version: Version) {
        let versions = &self.versions;
        [
            &versions.current,
            &versions.desired,
            &versions.oldest,
            &versions.durable,
        ]
        .into_iter()
        .for_each(|notified| notified.set(version));
        [
            &versions.recoverable,
            &versions.with_data,
            &versions.restored,
        ]
        .into_iter()
        .for_each(|cell| cell.set(version));
        let mut window = self.vault.memory.window_mut();
        window.advance(version);
        drop(window.forget_before(version));
    }

    pub fn apply(&self, version: Version, effect: Effect) {
        match self.vault.apply(version, effect) {
            None => {}
            Some(Change::Set { key, .. }) => self.alarms.ring(&key),
            Some(Change::Clear(range)) => self.alarms.ring_within(&range),
        }
    }

    pub fn record_feed(&self, feed: &Feed<H>) -> Version {
        let version = self.vault.memory.latest();
        let row = Change::Set {
            key: description_row(&feed.id),
            value: feed.description().encoded(),
        };
        self.vault.put(Destination::Journal(version), &row);
        version
    }

    pub fn forget_feed(&self, id: &Bytes, until: Version) -> Version {
        let version = self.vault.memory.latest();
        let row = Change::Clear(KeyRange::single(description_row(id)));
        self.vault.put(Destination::Journal(version), &row);
        self.vault.ledger.count(Count::KvSystemClearRanges);
        let extent = Extent {
            begin: FIRST,
            end: until,
        };
        self.clear_feed(version, id, extent);
        version
    }

    pub fn clear_feed(&self, version: Version, id: &[u8], extent: Extent) {
        let rows = Change::Clear(durable_rows(id, extent));
        self.vault.put(Destination::Journal(version), &rows);
        self.vault.ledger.count(Count::KvSystemClearRanges);
    }

    pub fn follow_feeds(&self, version: Version, effect: &Effect) {
        let committed = self.versions.committed.get();
        let followed = self.feeds.follow(version, committed, effect);
        let ledger = &self.vault.ledger;
        ledger.add(Count::ChangeFeedMutations, followed.mutations);
        ledger.add(Count::BytesInput, followed.bytes);
    }

    pub fn check_trouble(&self) -> Result<(), Fault> {
        match self.trouble.promised().outcome() {
            Some(outcome) => outcome,
            None => Ok(()),
        }
    }

    pub fn advance_durable(&self, wanted: Version) -> Progress {
        let versions = &self.versions;
        let memory = &self.vault.memory;
        let first = memory.first_kept().filter(|first| *first <= wanted);
        if first.is_some() {
            memory.advance_past(versions.current.get());
            memory.retire_first();
        }
        let reached = first.unwrap_or(wanted);
        let released = self.feeds.release_bytes(reached);
        self.vault.ledger.add(Count::BytesDurable, released);
        versions.recoverable.set(versions.durable.get());
        versions.durable.set(reached);
        match reached == wanted {
            true => Progress::Complete,
            false => Progress::Partial,
        }
    }

    fn beyond(&self, book: Book, range: &KeyRange) -> Option<Flag> {
        let lot = (range.end() < every_key().end())
            .then(|| self.ground.at(range.end()))
            .flatten()?;
        let is_set = match (book, &lot.shard.tenancy) {
            (_, Tenancy::Unassigned) => false,
            (Book::Assigned, _) | (_, Tenancy::Readable) => true,
            (_, Tenancy::Arriving(arriving)) => arriving.phase() == Phase::Waiting,
            (_, Tenancy::MovingIn(never)) => match *never {},
        };
        Some(match is_set {
            true => Flag::Set,
            false => Flag::Unset,
        })
    }

    pub fn mark(&self, book: Book, range: &KeyRange, flag: Flag) {
        self.vault.mark(book, range, flag, self.beyond(book, range));
    }

    pub fn remove(&self, range: &KeyRange) -> Result<(), Fault> {
        let journal = Destination::Journal(self.vault.memory.latest());
        self.vault.put(journal, &Change::Clear(range.clone()));
        let mut end = range.end().clone();
        while let Some(lot) = (end < *every_key().end())
            .then(|| self.ground.at(&end))
            .flatten()
            .filter(|lot| !is_in_memory(&lot.shard.tenancy))
        {
            end = lot.range.end().clone();
        }
        let widened = KeyRange::new(range.begin().clone(), end).map_err(Fault::genuine)?;
        let overhang = self.vault.memory.window().overhang(widened.end());
        if let Some(overhang) = overhang {
            let hanging = KeyRange::new(widened.end().clone(), overhang);
            let hanging = Change::Clear(hanging.map_err(Fault::genuine)?);
            self.vault.put(journal, &hanging);
            self.vault.ledger.count(Count::KvSystemClearRanges);
        }
        self.vault.memory.window_mut().exclude(&widened);
        Ok(())
    }

    pub fn is_available(&self, range: &KeyRange) -> bool {
        let reaches = self.available.within(range);
        reaches.iter().all(|reached| reached.newest == LATEST)
    }
}

fn is_in_memory(tenancy: &Tenancy<Arrival, Infallible>) -> bool {
    match tenancy {
        Tenancy::Readable => true,
        Tenancy::Arriving(arriving) => match arriving.phase() {
            Phase::FetchingFeeds | Phase::Waiting => true,
            Phase::AwaitsPrevious | Phase::Fetching => false,
        },
        Tenancy::Unassigned => false,
        Tenancy::MovingIn(never) => match *never {},
    }
}
