use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet, VecDeque},
    rc::Rc,
};

use bytes::{BufMut, Bytes, BytesMut};
use crustacean_commit_proxy::fields::Fields;
use crustacean_core::{address::Address, key::KeyRange, range_map::RangeMap, version::Version};
use crustacean_runtime::{
    conveyor::Conveyor,
    fault::Fault,
    host::Host,
    notified::Notified,
    permits::Permits,
    promise::{Promise, Promised},
    trigger::Trigger,
};
use crustacean_storage_server::{
    feed::{Audience, Clip},
    feed_change::{FeedOrder, Standing, Status},
    feed_copy::{Custody, Extent},
    foresight::Effect,
};
use crustacean_wire::{
    domain::Bounds,
    interface::{feeds::VersionedMutations, proxy::MutationRecord},
    uid::Uid,
};

use super::{gauges::Boundaries, rows::Book};

const DURABLE: &[u8] = b"\xff\xff/cf/";
const FEED_PROTOCOL: u64 = 0x0FDB00B071010000;
const LAST_EPOCH_END: &[u8] = b"\xff\xff/globals/lastEpochEnd";
const LOGGED_BYTES: usize = 14;
const VERSION_BYTES: usize = 32;
const MUTATION_BYTES: usize = 44;

#[derive(Clone, Debug, PartialEq)]
pub struct Entry {
    pub version: Version,
    pub committed: Version,
    pub mutations: Vec<MutationRecord>,
}

impl From<VersionedMutations> for Entry {
    fn from(versioned: VersionedMutations) -> Self {
        let mutations = versioned.mutations.iter();
        Self {
            version: versioned.version,
            committed: versioned.known_committed,
            mutations: mutations.map(MutationRecord::expanded).collect(),
        }
    }
}

impl Entry {
    pub fn bytes(&self) -> i64 {
        let texts = self.mutations.iter();
        let texts = texts.map(|change| MUTATION_BYTES + change.first.len() + change.second.len());
        (VERSION_BYTES + texts.sum::<usize>()) as i64
    }

    fn marks_epoch_end(&self) -> bool {
        matches!(&self.mutations[..], [only] if only.first == LAST_EPOCH_END)
    }

    pub fn clipped(self, range: &KeyRange) -> Self {
        match self.marks_epoch_end() {
            true => self,
            false => {
                let mutations = self.mutations.into_iter();
                let mutations = mutations.filter_map(|mutation| clip(mutation, range));
                Self {
                    mutations: mutations.collect(),
                    ..self
                }
            }
        }
    }

    pub fn encoded(&self) -> Bytes {
        let mut value = BytesMut::new();
        value.put_u64_le(FEED_PROTOCOL);
        value.put_u32_le(self.mutations.len() as u32);
        let mutations = self.mutations.iter().cloned();
        mutations
            .map(MutationRecord::abbreviated)
            .for_each(|change| {
                value.put_u8(change.kind);
                put_text(&mut value, &change.first);
                put_text(&mut value, &change.second);
            });
        value.put_i64_le(self.committed.0);
        value.freeze()
    }

    pub fn decode(version: Version, value: &[u8]) -> Self {
        let mut fields = Fields::versioned(value);
        let mutations = (0..fields.count()).map(|_| {
            let [kind] = fields.take();
            let mut text = || Bytes::copy_from_slice(fields.text());
            MutationRecord {
                kind,
                first: text(),
                second: text(),
            }
            .expanded()
        });
        let mutations = mutations.collect();
        Self {
            version,
            committed: Version(i64::from_le_bytes(fields.take())),
            mutations,
        }
    }

    pub fn sealed(self) -> VersionedMutations {
        let mutations = self.mutations.into_iter();
        VersionedMutations {
            mutations: mutations.map(MutationRecord::abbreviated).collect(),
            version: self.version,
            known_committed: self.committed,
        }
    }
}

fn clip(mutation: MutationRecord, range: &KeyRange) -> Option<MutationRecord> {
    let audience = Audience::new(range.begin(), range.end());
    let clip = match mutation.cleared() {
        None => audience.clip_key(&mutation.first),
        Some(_) => audience.clip_range(&mutation.first, &mutation.second),
    };
    match clip {
        Clip::Outside => None,
        Clip::Part { begin, end } => {
            let [first, second] = [begin, end].map(Bytes::copy_from_slice);
            Some(MutationRecord {
                kind: mutation.kind,
                first,
                second,
            })
        }
        Clip::Whole => Some(mutation),
    }
}

fn put_text(value: &mut BytesMut, text: &[u8]) {
    value.put_u32_le(text.len() as u32);
    value.put_slice(text);
}

pub fn durable_row(id: &[u8], version: Version) -> Bytes {
    let mut key = BytesMut::from(DURABLE);
    put_text(&mut key, id);
    key.put_i64(version.0);
    key.freeze()
}

pub fn durable_rows(id: &[u8], extent: Extent) -> KeyRange {
    KeyRange::new(durable_row(id, extent.begin), durable_row(id, extent.end))
        .expect("the versions of a feed are in order")
}

pub fn row_version(key: &[u8]) -> Option<Version> {
    let version = key.last_chunk().copied();
    version.map(|version| Version(i64::from_be_bytes(version)))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Announced {
    pub range: KeyRange,
    pub order: FeedOrder,
}

impl Announced {
    pub fn decode(value: &[u8]) -> Result<Self, Fault> {
        let mut fields = Fields::versioned(value);
        let range = fields.range().map_err(Fault::genuine)?;
        let popped = Version(i64::from_le_bytes(fields.take()));
        let status = match u32::from_le_bytes(fields.take()) {
            0 => Ok(Status::Created),
            1 => Ok(Status::Stopped),
            2 => Ok(Status::Destroyed),
            _ => Err(Fault::violated("a feed is created, stopped or destroyed")),
        };
        Ok(Self {
            range,
            order: FeedOrder {
                popped: Some(popped).filter(|popped| *popped != Version::NONE),
                status: status?,
            },
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Description {
    pub range: KeyRange,
    pub popped: Version,
    pub stopped: Version,
    pub described: Version,
}

impl Description {
    pub fn encoded(&self) -> Bytes {
        let mut value = BytesMut::new();
        value.put_u64_le(FEED_PROTOCOL);
        let Bounds { begin, end } = Bounds::abbreviated(self.range.begin(), self.range.end());
        put_text(&mut value, &begin);
        put_text(&mut value, &end);
        [self.popped, self.stopped, self.described]
            .into_iter()
            .for_each(|version| value.put_i64_le(version.0));
        value.freeze()
    }

    pub fn decode(value: &[u8]) -> Result<Self, Fault> {
        let mut fields = Fields::versioned(value);
        let range = fields.range().map_err(Fault::genuine)?;
        let mut version = || Version(i64::from_le_bytes(fields.take()));
        Ok(Self {
            range,
            popped: version(),
            stopped: version(),
            described: version(),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Progress {
    pub stored: Version,
    pub durable: Version,
    pub fetched: Version,
}

const NOWHERE: Progress = Progress {
    stored: Version::NONE,
    durable: Version::NONE,
    fetched: Version::NONE,
};

type Listeners = Rc<BTreeMap<Uid, Promise<()>>>;

pub struct Feed<H: Host> {
    pub id: Bytes,
    pub range: KeyRange,
    pub created: Version,
    pub changed: Trigger,
    pub fetching: Rc<Permits<H>>,
    recent: RefCell<VecDeque<Entry>>,
    progress: Cell<Progress>,
    emptied: Cell<Version>,
    stopped: Cell<Version>,
    described: Cell<Version>,
    standing: Cell<Standing>,
    arrived: RefCell<Rc<Notified<Version>>>,
    moves: RefCell<RangeMap<Moves, Boundaries>>,
}

#[derive(Clone, Default)]
struct Moves(Listeners);

impl PartialEq for Moves {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.0, &other.0)
    }
}

pub struct Origin {
    pub id: Bytes,
    pub range: KeyRange,
    pub emptied: Version,
    pub stopped: Version,
    pub created: Version,
}

impl<H: Host> Feed<H> {
    fn new(host: H, origin: Origin) -> Self {
        Self {
            id: origin.id,
            range: origin.range,
            created: origin.created,
            changed: Trigger::default(),
            fetching: Permits::new(host, 1),
            recent: RefCell::default(),
            progress: Cell::new(NOWHERE),
            emptied: Cell::new(origin.emptied),
            stopped: Cell::new(origin.stopped),
            described: Cell::new(Version::NONE),
            standing: Cell::new(Standing::Present),
            arrived: RefCell::new(Rc::new(Notified::new(Version(0)))),
            moves: RefCell::default(),
        }
    }

    pub fn progress(&self) -> Progress {
        self.progress.get()
    }

    pub fn emptied(&self) -> Version {
        self.emptied.get()
    }

    pub fn stopped(&self) -> Version {
        self.stopped.get()
    }

    pub fn described(&self) -> Version {
        self.described.get()
    }

    pub fn standing(&self) -> Standing {
        self.standing.get()
    }

    pub fn custody(&self) -> Custody {
        match self.standing.get() {
            Standing::Present => Custody::Kept,
            Standing::Removing | Standing::Destroyed => Custody::Leaving,
        }
    }

    pub fn arrived(&self) -> Rc<Notified<Version>> {
        self.arrived.borrow().clone()
    }

    pub fn description(&self) -> Description {
        Description {
            range: self.range.clone(),
            popped: self.emptied.get().next(),
            stopped: self.stopped.get(),
            described: self.described.get(),
        }
    }

    pub fn wants(&self, version: Version) -> bool {
        let is_open = version < self.stopped.get() && version > self.emptied.get();
        is_open && self.custody() == Custody::Kept
    }

    fn view(&self, effect: &Effect) -> Option<MutationRecord> {
        match effect {
            Effect::Nothing => None,
            Effect::Set { key, value } => Some(MutationRecord::set(key.clone(), value.clone())),
            Effect::Clear { requested, .. } => {
                let part = requested.since(self.range.begin()).until(self.range.end());
                Some(MutationRecord::clear(&part).expanded())
            }
        }
    }

    pub fn add(&self, version: Version, committed: Version, mutation: MutationRecord) {
        let mut recent = self.recent.borrow_mut();
        if recent.back().is_none_or(|entry| entry.version != version) {
            recent.push_back(Entry {
                version,
                committed,
                mutations: Vec::new(),
            });
        }
        let last = recent.back_mut().expect("an entry was just added");
        last.mutations.push(mutation);
    }

    pub fn append(&self, entry: Entry) {
        self.recent.borrow_mut().push_back(entry);
    }

    pub fn first_from(&self, version: Version) -> usize {
        let recent = self.recent.borrow();
        recent.partition_point(|entry| entry.version < version)
    }

    pub fn entry(&self, index: usize) -> Option<Entry> {
        self.recent.borrow().get(index).cloned()
    }

    pub fn between(&self, after: Version, until: Version) -> Vec<Entry> {
        let recent = self.recent.borrow();
        let first = recent.partition_point(|entry| entry.version <= after);
        let end = recent.partition_point(|entry| entry.version <= until);
        recent.range(first..end.max(first)).cloned().collect()
    }

    pub fn trim(&self, before: Version) {
        let mut recent = self.recent.borrow_mut();
        let kept = recent.partition_point(|entry| entry.version < before);
        drop(recent.drain(..kept));
    }

    pub fn set_emptied(&self, emptied: Version) {
        self.emptied.set(emptied);
    }

    pub fn empty(&self, emptied: Version) {
        self.set_emptied(emptied);
        self.trim(emptied.next());
    }

    pub fn stop(&self, version: Version) {
        self.stopped.set(version);
    }

    pub fn date(&self, version: Version) -> bool {
        let is_newer = self.custody() == Custody::Kept && version > self.described.get();
        if is_newer {
            self.described.set(version);
        }
        is_newer
    }

    pub fn store(&self, stored: Version) {
        self.progress
            .update(|progress| Progress { stored, ..progress });
    }

    pub fn settle(&self) {
        self.progress.update(|progress| Progress {
            durable: progress.stored,
            ..progress
        });
    }

    pub fn forget_stored(&self) {
        self.progress.update(|progress| Progress {
            stored: Version::NONE,
            durable: Version::NONE,
            ..progress
        });
    }

    pub fn fetch(&self, fetched: Version) {
        self.progress.update(|progress| Progress {
            fetched,
            ..progress
        });
    }

    pub fn revive(&self) {
        self.standing.set(Standing::Present);
        self.fetch(Version::NONE);
        self.arrived.replace(Rc::new(Notified::new(Version(0))));
    }

    pub fn leave(&self, version: Version) {
        self.date(version);
        self.standing.update(|standing| match standing {
            Standing::Present | Standing::Removing => Standing::Removing,
            Standing::Destroyed => Standing::Destroyed,
        });
        self.moved(&self.range);
        self.changed.fire();
    }

    pub fn destroy(&self, version: Version) {
        self.date(version);
        self.standing.set(Standing::Destroyed);
        self.moved(&self.range);
        self.changed.fire();
    }

    pub fn on_move(&self, range: &KeyRange, stream: Uid) -> Promised<()> {
        let left = Promise::default();
        self.change_listeners(range, |listeners| {
            listeners.insert(stream, left.clone());
        });
        left.promised()
    }

    pub fn ignore_moves(&self, range: &KeyRange, stream: Uid) {
        self.change_listeners(range, |listeners| {
            listeners.remove(&stream);
        });
    }

    fn change_listeners(&self, range: &KeyRange, change: impl Fn(&mut BTreeMap<Uid, Promise<()>>)) {
        let segments: Vec<_> = self.moves.borrow().segments(range).collect();
        segments.into_iter().for_each(|segment| {
            let mut listeners = segment.value.0.as_ref().clone();
            change(&mut listeners);
            let changed = Moves(Rc::new(listeners));
            let moves = self.moves.borrow().assign(&segment.range, changed);
            self.moves.replace(moves);
        });
    }

    pub fn moved(&self, range: &KeyRange) {
        let segments: Vec<_> = self.moves.borrow().segments(range).collect();
        let silent = self.moves.borrow().assign(range, Moves::default());
        self.moves.replace(silent);
        let listeners = segments.iter().flat_map(|segment| segment.value.0.values());
        listeners.for_each(|listener| listener.settle(Ok(())));
    }
}

type Sharing<H> = Rc<Vec<Rc<Feed<H>>>>;

struct Tenants<H: Host>(Sharing<H>);

impl<H: Host> Clone for Tenants<H> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<H: Host> Default for Tenants<H> {
    fn default() -> Self {
        Self(Rc::default())
    }
}

impl<H: Host> PartialEq for Tenants<H> {
    fn eq(&self, other: &Self) -> bool {
        let ids = |tenants: &Self| Vec::from_iter(tenants.0.iter().map(|feed| feed.id.clone()));
        ids(self) == ids(other)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Followed {
    pub mutations: i64,
    pub bytes: i64,
}

struct Closed {
    feeds: BTreeSet<Bytes>,
    version: Version,
}

pub struct FeedStore<H: Host> {
    host: H,
    feeds: RefCell<BTreeMap<Bytes, Rc<Feed<H>>>>,
    places: RefCell<RangeMap<Tenants<H>, Boundaries>>,
    open: RefCell<BTreeSet<Bytes>>,
    closed: RefCell<VecDeque<Closed>>,
    fetching: RefCell<BTreeSet<Bytes>>,
    cleanups: RefCell<BTreeMap<Bytes, Version>>,
    kept: RefCell<BTreeMap<Version, i64>>,
    destroyed: RefCell<BTreeMap<Uid, Rc<Conveyor<Bytes>>>>,
}

impl<H: Host> FeedStore<H> {
    pub fn new(host: H) -> Self {
        Self {
            host,
            feeds: RefCell::default(),
            places: RefCell::default(),
            open: RefCell::default(),
            closed: RefCell::default(),
            fetching: RefCell::default(),
            cleanups: RefCell::default(),
            kept: RefCell::default(),
            destroyed: RefCell::default(),
        }
    }

    pub fn find(&self, id: &[u8]) -> Option<Rc<Feed<H>>> {
        self.feeds.borrow().get(id).cloned()
    }

    pub fn count(&self) -> usize {
        self.feeds.borrow().len()
    }

    pub fn every(&self) -> Vec<Rc<Feed<H>>> {
        self.feeds.borrow().values().cloned().collect()
    }

    pub fn add(&self, origin: Origin) -> Rc<Feed<H>> {
        let feed = Rc::new(Feed::new(self.host.clone(), origin));
        self.feeds
            .borrow_mut()
            .insert(feed.id.clone(), feed.clone());
        self.change_places(&feed.range, |sharing| sharing.push(feed.clone()));
        feed
    }

    fn change_places(&self, range: &KeyRange, change: impl Fn(&mut Vec<Rc<Feed<H>>>)) {
        let segments: Vec<_> = self.places.borrow().segments(range).collect();
        segments.into_iter().for_each(|segment| {
            let mut sharing = segment.value.0.as_ref().clone();
            change(&mut sharing);
            let changed = Tenants(Rc::new(sharing));
            let places = self.places.borrow().assign(&segment.range, changed);
            self.places.replace(places);
        });
    }

    fn once_per_place(&self, range: &KeyRange) -> Vec<Rc<Feed<H>>> {
        let places = self.places.borrow();
        let sharing = places.segments(range);
        let feeds = sharing.flat_map(|segment| segment.value.0.as_ref().clone());
        feeds.collect()
    }

    pub fn within(&self, range: &KeyRange) -> Vec<Rc<Feed<H>>> {
        let feeds = self.once_per_place(range).into_iter();
        let feeds = feeds.map(|feed| (feed.id.clone(), feed));
        let feeds: BTreeMap<_, _> = feeds.collect();
        feeds.into_values().collect()
    }

    pub fn note(&self, id: &Bytes) {
        self.open.borrow_mut().insert(id.clone());
    }

    pub fn follow(&self, version: Version, committed: Version, effect: &Effect) -> Followed {
        let (feeds, texts) = match effect {
            Effect::Nothing => (Vec::new(), 0),
            Effect::Set { key, value } => {
                let feeds = self.within(&KeyRange::single(key.clone()));
                (feeds, key.len() + value.len())
            }
            Effect::Clear { requested, .. } => {
                let texts = requested.begin().len() + requested.end().len();
                (self.once_per_place(requested), texts)
            }
        };
        let added = feeds
            .iter()
            .filter(|feed| feed.wants(version))
            .filter_map(|feed| Some((feed, feed.view(effect)?)))
            .map(|(feed, mutation)| {
                feed.add(version, committed, mutation);
                self.note(&feed.id);
            });
        let mutations = added.count() as i64;
        let bytes = mutations * (LOGGED_BYTES + texts) as i64;
        if mutations > 0 {
            self.keep(version, bytes);
        }
        Followed { mutations, bytes }
    }

    fn keep(&self, version: Version, bytes: i64) {
        let mut kept = self.kept.borrow_mut();
        *kept.entry(version).or_default() += bytes;
    }

    pub fn kept_bytes(&self) -> i64 {
        self.kept.borrow().values().sum()
    }

    pub fn release_bytes(&self, until: Version) -> i64 {
        let mut kept = self.kept.borrow_mut();
        let later = kept.split_off(&until.next());
        let released = std::mem::replace(&mut *kept, later);
        released.into_values().sum()
    }

    pub fn close(&self, version: Version) -> BTreeSet<Bytes> {
        let feeds = self.open.take();
        if !feeds.is_empty() {
            let closed = Closed {
                feeds: feeds.clone(),
                version,
            };
            self.closed.borrow_mut().push_back(closed);
        }
        feeds
    }

    pub fn note_fetch(&self, id: &Bytes) {
        self.fetching.borrow_mut().insert(id.clone());
    }

    pub fn changed_until(&self, version: Version) -> Vec<Bytes> {
        let mut closed = self.closed.borrow_mut();
        let count = closed.partition_point(|closed| closed.version <= version);
        let mut changed = self.fetching.take();
        closed
            .drain(..count)
            .for_each(|closed| changed.extend(closed.feeds));
        changed.into_iter().collect()
    }

    pub fn cleanup(&self, id: &[u8]) -> Option<Version> {
        self.cleanups.borrow().get(id).copied()
    }

    pub fn clean_up_at(&self, id: &Bytes, version: Version) {
        self.cleanups.borrow_mut().insert(id.clone(), version);
    }

    pub fn drop_cleaned(&self, version: Version) {
        let mut cleanups = self.cleanups.borrow_mut();
        let cleaned: Vec<Bytes> = cleanups
            .extract_if(.., |_, cleanup| *cleanup <= version)
            .map(|(id, _)| id)
            .collect();
        drop(cleanups);
        cleaned
            .iter()
            .filter_map(|id| self.find(id))
            .filter(|feed| feed.custody() == Custody::Leaving)
            .for_each(|feed| {
                self.change_places(&feed.range, |sharing| {
                    sharing.retain(|other| other.id != feed.id);
                });
                self.feeds.borrow_mut().remove(&feed.id);
            });
    }

    pub fn follow_destroyed(&self, fetch: Uid) -> Rc<Conveyor<Bytes>> {
        let removed = Rc::<Conveyor<Bytes>>::default();
        let mut destroyed = self.destroyed.borrow_mut();
        destroyed.insert(fetch, removed.clone());
        removed
    }

    pub fn ignore_destroyed(&self, fetch: Uid) {
        self.destroyed.borrow_mut().remove(&fetch);
    }

    pub fn announce_destroyed(&self, id: &Bytes) {
        let followers = self.destroyed.borrow();
        followers
            .values()
            .for_each(|removed| removed.put(id.clone()));
    }
}

#[derive(Default)]
pub struct Audiences {
    clients: RefCell<BTreeMap<Address, BTreeMap<Uid, Version>>>,
    streams: Cell<usize>,
}

impl Audiences {
    pub fn streams(&self) -> usize {
        self.streams.get()
    }

    pub fn enter(&self) {
        self.streams.update(|streams| streams + 1);
    }

    pub fn leave(&self) {
        self.streams.update(|streams| streams - 1);
    }

    pub fn register(&self, client: Address, stream: Uid, version: Version) {
        let mut clients = self.clients.borrow_mut();
        clients.entry(client).or_default().insert(stream, version);
    }

    pub fn unregister(&self, client: Address, stream: Uid) {
        let mut clients = self.clients.borrow_mut();
        let streams = clients.get_mut(&client);
        streams
            .into_iter()
            .for_each(|streams| streams.retain(|other, _| *other != stream));
    }

    pub fn drop_idle(&self, client: Address) {
        let mut clients = self.clients.borrow_mut();
        if clients.get(&client).is_some_and(BTreeMap::is_empty) {
            clients.remove(&client);
        }
    }

    pub fn slowest(&self, client: Address, version: Version) -> Version {
        let clients = self.clients.borrow();
        let streams = clients.get(&client).into_iter().flat_map(BTreeMap::values);
        streams.copied().fold(version, Version::min)
    }
}

pub fn description_row(id: &Bytes) -> Bytes {
    Book::Feeds.row(id)
}
