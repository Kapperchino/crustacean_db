use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_core::{address::Address, error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_storage::table::{Limits, Order, Row as Stored};
use crustacean_storage_server::{
    clock::admit_any_age,
    feed_copy::{Custody, Extent},
    feed_read::{
        Answer, Ciphers, Completeness, Mode, Place, Popped, Query, Reading, Recorded, Relevance,
        Row, Scrutiny, Snapshot, Stamp, read_feed,
    },
    feed_stream::{Admission, Progress, Subscription},
    replies::Audience,
};
use crustacean_wire::{
    domain::Flag,
    interface::{common::ReadOptions, feeds::ChangeFeedStreamRequest},
};
use futures::{FutureExt, future::pending};

use super::{
    feed_service::Followed,
    feed_store::{Entry, Feed, durable_rows, row_version},
    ledger::Count,
    server::Server,
    turnstile::{Entry as Permit, Lane},
};

const REPLY_BYTES: i64 = 80_000;
const ROW_BYTES: usize = 24;
const REPLY_OVERHEAD: i64 = 80;
const MOST_STREAMS: usize = 100_000;
pub const STREAM_BYTES: i64 = 1_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum View {
    Whole,
    Clipped,
}

#[derive(Clone, Debug)]
pub struct Shipment {
    pub entries: Vec<Entry>,
    pub place: Place,
    pub slowest: Version,
    pub popped: Version,
}

impl Shipment {
    fn greeting(version: Version) -> Self {
        Self {
            entries: vec![nothing_at(Stamp {
                version,
                known_committed: Version::NONE,
            })],
            place: Place::Behind,
            slowest: Version::NONE,
            popped: Version::NONE,
        }
    }

    pub fn payload(&self) -> i64 {
        self.entries.iter().map(Entry::bytes).sum()
    }

    pub fn bytes(&self) -> i64 {
        REPLY_OVERHEAD + self.payload()
    }
}

fn nothing_at(stamp: Stamp) -> Entry {
    Entry {
        version: stamp.version,
        committed: stamp.known_committed,
        mutations: Vec::new(),
    }
}

pub trait Outlet {
    fn client(&self) -> Address;
    fn ready(&self) -> Operation<()>;
    fn send(&self, shipment: Shipment) -> Result<(), Fault>;
    fn end(&self, code: ErrorCode);
}

struct Read<H: Host> {
    server: Rc<Server<H>>,
    feed: Rc<Feed<H>>,
    request: Rc<ChangeFeedStreamRequest>,
    query: Query,
    view: View,
    client: Address,
    epoch: Cell<u64>,
    recent: RefCell<Vec<Entry>>,
    answered: RefCell<Vec<Entry>>,
    stored: Rc<RefCell<Vec<Stored>>>,
    permit: Rc<RefCell<Option<Permit>>>,
    decoded: RefCell<Vec<Entry>>,
    shipped: Rc<RefCell<Option<Shipped>>>,
}

#[derive(Clone, Debug)]
struct Shipped {
    entries: Vec<Entry>,
    popped: Version,
}

impl<H: Host> Read<H> {
    fn seen(&self, entry: Entry) -> Entry {
        match self.view {
            View::Whole => entry,
            View::Clipped => entry.clipped(&self.request.range),
        }
    }
}

fn lane(options: Option<&ReadOptions>) -> Lane {
    options.map_or(Lane::Normal, |options| Lane::from(options.kind))
}

impl<H: Host> Reading for Read<H> {
    type Host = H;

    fn host(&self) -> &H {
        &self.server.state.host
    }

    fn query(&self) -> Query {
        self.query
    }

    fn version(&self) -> Version {
        self.server.state.versions.current.get()
    }

    fn reached(&self, version: Version) -> Operation<()> {
        let current = &self.server.state.versions.current;
        current.at_least(version).boxed_local()
    }

    fn check(&self) -> Result<Custody, Fault> {
        let ground = &self.server.state.ground;
        self.epoch.set(ground.changes());
        match ground.is_readable(&self.request.range) {
            true => Ok(self.feed.custody()),
            false => Err(Fault::genuine(ErrorCode::WRONG_SHARD_SERVER)),
        }
    }

    fn snapshot(&self) -> Snapshot {
        let versions = &self.server.state.versions;
        let progress = self.feed.progress();
        Snapshot {
            latest: Stamp {
                version: versions.current.get(),
                known_committed: versions.committed.get(),
            },
            emptied: self.feed.emptied(),
            stored: progress.durable,
            fetched: progress.fetched,
            durably_fetched: self.feed.arrived().get(),
            durable: versions.durable.get(),
        }
    }

    fn scrutiny(&self) -> Scrutiny {
        Scrutiny::Off
    }

    fn first_recorded(&self) -> usize {
        self.feed.first_from(self.query.extent.begin)
    }

    fn recorded(&self, index: usize) -> Option<Recorded> {
        self.feed.entry(index).map(|entry| Recorded {
            version: entry.version,
            bytes: entry.bytes(),
        })
    }

    fn remember(&self, index: usize) -> Stamp {
        let entry = self.feed.entry(index).expect("a recorded entry is kept");
        let stamp = Stamp {
            version: entry.version,
            known_committed: entry.committed,
        };
        let seen = self.seen(entry);
        if !seen.mutations.is_empty() {
            self.recent.borrow_mut().push(seen);
        }
        stamp
    }

    fn remembered(&self, index: usize) -> Option<Version> {
        let recent = self.recent.borrow();
        recent.get(index).map(|entry| entry.version)
    }

    fn durably_fetched(&self, version: Version) -> Operation<()> {
        self.feed.arrived().at_least(version).boxed_local()
    }

    fn lock(&self) -> Operation<()> {
        let entered = lane(self.request.options.as_ref());
        let entered = self.server.serving.turnstile.enter(entered);
        let slot = self.permit.clone();
        async move {
            slot.replace(Some(entered.await?));
            Ok(())
        }
        .boxed_local()
    }

    fn read_disk(&self, extent: Extent) -> Operation<()> {
        let rows = durable_rows(&self.request.feed, extent);
        let limits = Limits {
            rows: 1 << 30,
            bytes: REPLY_BYTES,
        };
        let engine = self.server.state.vault.engine();
        let page = engine.page(&rows, limits, Order::Ascending);
        let stored = self.stored.clone();
        async move {
            stored.replace(page.await?.rows);
            Ok(())
        }
        .boxed_local()
    }

    fn count_disk_read(&self) -> Result<(), Fault> {
        drop(self.permit.take());
        let state = &self.server.state;
        let stored = self.stored.borrow();
        let bytes = stored.iter().map(|row| row.key.len() + row.value.len());
        let ledger = &state.vault.ledger;
        ledger.add(Count::KvScanBytes, bytes.sum::<usize>() as i64);
        ledger.count(Count::ChangeFeedDiskReads);
        let range = &self.request.range;
        match range.is_empty() || state.ground.has_kept(range, self.epoch.get()) {
            true => Ok(()),
            false => Err(Fault::genuine(ErrorCode::WRONG_SHARD_SERVER)),
        }
    }

    fn decode(&self) -> Result<Ciphers, Fault> {
        let stored = self.stored.borrow();
        let decoded = stored.iter().map(|row| {
            let version = row_version(&row.key);
            let version = version.ok_or_else(|| Fault::violated("a feed row has a version"));
            Ok(Entry::decode(version?, &row.value))
        });
        self.decoded.replace(decoded.collect::<Result<_, Fault>>()?);
        Ok(Ciphers::Present)
    }

    fn fetch_ciphers(&self) -> Operation<()> {
        async { Err(Fault::violated("no feed is encrypted")) }.boxed_local()
    }

    fn rows(&self) -> usize {
        self.decoded.borrow().len()
    }

    fn row_version(&self, index: usize) -> Version {
        self.decoded.borrow()[index].version
    }

    fn answer_row(&self, index: usize) -> Row {
        let entry = self.decoded.borrow()[index].clone();
        let stamp = Stamp {
            version: entry.version,
            known_committed: entry.committed,
        };
        let stored = &self.stored.borrow()[index];
        let bytes = (ROW_BYTES + stored.key.len() + stored.value.len()) as i64;
        let seen = self.seen(entry);
        let relevance = match seen.mutations.is_empty() {
            true => Relevance::Filtered,
            false => {
                self.answered.borrow_mut().push(seen);
                Relevance::Kept
            }
        };
        Row {
            stamp,
            bytes,
            relevance,
        }
    }

    fn emptied(&self) -> Version {
        self.feed.emptied()
    }

    fn is_forced_to_catch_up(&self) -> bool {
        false
    }

    fn answered(&self) -> Option<Version> {
        self.answered.borrow().last().map(|entry| entry.version)
    }

    fn answer_remembered(&self, from: usize) {
        let recent = self.recent.borrow();
        let newer = recent.iter().skip(from).cloned();
        self.answered.borrow_mut().extend(newer);
    }

    fn answer_nothing_new(&self, stamp: Stamp) {
        self.answered.borrow_mut().push(nothing_at(stamp));
    }

    fn report_popped(&self) {
        let state = &self.server.state;
        let current = state.versions.current.get();
        let slowest = state.audiences.slowest(self.client, current);
        let emptied = self.feed.emptied();
        let is_valid = self.query.place == Place::Latest && slowest > emptied;
        if !is_valid {
            let request = &self.request;
            self.host().report(
                Event::info(c"ChangeFeedMutationsPopped")
                    .detail(c"FeedID", &request.feed)
                    .detail(c"StreamUID", request.id.to_string())
                    .detail(c"Range", &request.range)
                    .detail(c"Begin", self.query.extent.begin.0)
                    .detail(c"End", self.query.extent.end.0)
                    .detail(c"EmptyVersion", emptied.0)
                    .detail(c"MinVersionSent", slowest.0),
            );
        }
    }

    fn finish(&self) {
        self.shipped.replace(Some(Shipped {
            entries: self.answered.take(),
            popped: self.feed.emptied().next(),
        }));
    }
}

pub struct Subscriber<H: Host> {
    server: Rc<Server<H>>,
    request: Rc<ChangeFeedStreamRequest>,
    outlet: Rc<dyn Outlet>,
    feed: RefCell<Option<Rc<Feed<H>>>>,
    room: RefCell<Option<Eventual<()>>>,
    reading: RefCell<Option<Eventual<Completeness>>>,
    mode: Rc<Cell<Mode>>,
    shipped: Rc<RefCell<Option<Shipped>>>,
}

impl<H: Host> Subscriber<H> {
    pub fn new(
        server: Rc<Server<H>>,
        request: Rc<ChangeFeedStreamRequest>,
        outlet: Rc<dyn Outlet>,
    ) -> Self {
        Self {
            server,
            request,
            outlet,
            feed: RefCell::default(),
            room: RefCell::default(),
            reading: RefCell::default(),
            mode: Rc::new(Cell::new(Mode::Starting)),
            shipped: Rc::default(),
        }
    }

    fn feed(&self) -> Rc<Feed<H>> {
        let feed = self.feed.borrow();
        feed.clone().expect("a followed feed was found")
    }

    fn view(&self) -> View {
        let (wanted, whole) = (&self.request.range, &self.feed().range);
        match wanted.begin() <= whole.begin() && whole.end() <= wanted.end() {
            true => View::Whole,
            false => View::Clipped,
        }
    }

    fn read(&self, begin: Version, place: Place) -> Read<H> {
        let request = &self.request;
        Read {
            server: self.server.clone(),
            feed: self.feed(),
            request: request.clone(),
            query: Query {
                extent: Extent {
                    begin,
                    end: request.end,
                },
                place,
                mode: self.mode.get(),
                popped: self.popped(),
                limit: REPLY_BYTES,
            },
            view: self.view(),
            client: self.outlet.client(),
            epoch: Cell::default(),
            recent: RefCell::default(),
            answered: RefCell::default(),
            stored: Rc::default(),
            permit: Rc::default(),
            decoded: RefCell::default(),
            shipped: self.shipped.clone(),
        }
    }
}

fn started<T>(eventual: &Eventual<T>) -> Progress {
    match eventual.is_settled() {
        true => Progress::Ready,
        false => Progress::Blocked,
    }
}

impl<H: Host> Subscription for Subscriber<H> {
    type Host = H;

    fn host(&self) -> &H {
        &self.server.state.host
    }

    fn extent(&self) -> Extent {
        Extent {
            begin: self.request.begin,
            end: self.request.end,
        }
    }

    fn popped(&self) -> Popped {
        match self.request.can_read_popped {
            Flag::On => Popped::Allowed,
            Flag::Off => Popped::Refused,
        }
    }

    fn count(&self) {
        let ledger = &self.server.state.vault.ledger;
        ledger.count(Count::FeedStreamQueries);
    }

    fn admission(&self) -> Admission {
        match self.server.state.audiences.streams() {
            MOST_STREAMS.. => Admission::Refused,
            _ => Admission::Granted,
        }
    }

    fn refuse(&self) {
        self.outlet.end(ErrorCode::STORAGE_TOO_MANY_FEED_STREAMS);
        let ledger = &self.server.state.vault.ledger;
        ledger.count(Count::RejectedFeedStreamQueries);
    }

    fn open(&self) {
        self.server.state.audiences.enter();
    }

    fn close(&self) {
        self.server.state.audiences.leave();
    }

    fn available(&self, version: Version) -> Operation<()> {
        let server = self.server.clone();
        async move { admit_any_age(server.as_ref(), version).await.map(drop) }.boxed_local()
    }

    fn find(&self) -> Option<Custody> {
        let found = self.server.state.feeds.find(&self.request.feed);
        self.feed.replace(found.clone());
        found.map(|feed| feed.custody())
    }

    fn custody(&self) -> Custody {
        self.feed().custody()
    }

    fn watch_end(&self) {}

    fn greet(&self, version: Version) -> Result<(), Fault> {
        self.outlet.send(Shipment::greeting(version))
    }

    fn ask_room(&self) -> Progress {
        let room = Eventual::launch(self.outlet.ready());
        let progress = started(&room);
        self.room.replace(Some(room));
        progress
    }

    fn has_room(&self) -> Operation<()> {
        let room = self.room.borrow().clone();
        async move { room.expect("room was asked for").await }.boxed_local()
    }

    fn start_reading(&self, begin: Version, place: Place) -> Progress {
        let read = self.read(begin, place);
        let next = self.mode.clone();
        let reading = Eventual::launch(async move {
            let Answer { completeness, mode } = read_feed(read).await?;
            next.set(mode);
            Ok(completeness)
        });
        let progress = started(&reading);
        self.reading.replace(Some(reading));
        progress
    }

    fn finish_reading(&self) -> Operation<Completeness> {
        let reading = self.reading.borrow().clone();
        async move { reading.expect("a reading was started").await }.boxed_local()
    }

    fn answered(&self) -> Version {
        let shipped = self.shipped.borrow();
        let last = shipped.as_ref().and_then(|shipped| shipped.entries.last());
        last.expect("every answer reaches a version").version
    }

    fn version(&self) -> Version {
        self.server.state.versions.current.get()
    }

    fn previous_version(&self) -> Version {
        self.server.state.versions.previous.get()
    }

    fn register(&self, version: Version) {
        let audiences = &self.server.state.audiences;
        audiences.register(self.outlet.client(), self.request.id, version);
    }

    fn unregister(&self) {
        let audiences = &self.server.state.audiences;
        audiences.unregister(self.outlet.client(), self.request.id);
    }

    fn slowest(&self, version: Version) -> Version {
        let audiences = &self.server.state.audiences;
        audiences.slowest(self.outlet.client(), version)
    }

    fn send(&self, _: Version, place: Place, slowest: Version) -> Result<(), Fault> {
        let shipped = self.shipped.take();
        let Shipped { entries, popped } = shipped.expect("an answer is sent once");
        let shipment = Shipment {
            entries,
            place,
            slowest,
            popped,
        };
        let ledger = &self.server.state.vault.ledger;
        ledger.add(Count::FeedRowsQueried, shipment.entries.len() as i64);
        ledger.add(Count::FeedBytesQueried, shipment.payload());
        self.reading.take();
        self.outlet.send(shipment)
    }

    fn triggered(&self) -> Operation<()> {
        self.feed().changed.next().boxed_local()
    }

    fn ended(&self) -> Operation<()> {
        match self.request.end {
            Version::LAST => pending().boxed_local(),
            end => {
                let current = &self.server.state.versions.current;
                current.at_least(end).boxed_local()
            }
        }
    }

    fn fail(&self, code: ErrorCode) {
        self.outlet.end(code);
    }

    fn drop_idle_client(&self) {
        let audiences = &self.server.state.audiences;
        audiences.drop_idle(self.outlet.client());
    }

    fn reply_error(&self, fault: &Fault) -> Result<(), Fault> {
        match Audience::from(fault.code) {
            Audience::Client => {
                self.outlet.end(fault.code);
                Ok(())
            }
            Audience::Server => Err(*fault),
        }
    }
}

pub fn followed(request: &ChangeFeedStreamRequest) -> Followed {
    Followed {
        feed: request.feed.clone(),
        range: request.range.clone(),
        stream: request.id,
    }
}
