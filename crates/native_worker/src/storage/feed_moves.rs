use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_native_client::feed::route::ReplyBuffer;
use crustacean_native_database::{
    database::NativeDatabase,
    feeds::{Current, Subject},
};
use crustacean_runtime::{
    conveyor::Conveyor,
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    permits::{Permit, Permits},
    priority::Priority,
    shared::Shared,
};
use crustacean_storage_server::{
    acquisition::Server as Service,
    durability::Budget as Funds,
    feed_copy::{Budget, Copied, Copying, Custody, Extent, Local, Pursuit, copy_feed, pursue_feed},
    feed_dispatch::{Dispatch, Removal, Selection, dispatch_feeds},
    feed_survey::{Description, Existence, Known, Listed, Missing, Sighting, Survey, survey_feeds},
};
use crustacean_wire::{domain::Flag, interface::feeds::OverlappingChangeFeed, uid::Uid};
use futures::FutureExt;

use crate::voice::Voice;

use super::{
    feed_service::{FIRST, existence},
    feed_store::{Entry, Feed, Origin, durable_row, durable_rows},
    feed_streams::STREAM_BYTES,
    feeds::{Listing, listed},
    ledger::Count,
    state::State,
    vault::Change,
};

pub type Removed = Rc<Conveyor<Bytes>>;
pub type Selected = Rc<RefCell<Vec<Bytes>>>;

struct Reader {
    current: Current,
    _pursuit: Shared<()>,
}

struct Copy {
    state: Rc<State<Voice>>,
    database: NativeDatabase,
    feed: Rc<Feed<Voice>>,
    extent: Extent,
    turn: Rc<RefCell<Option<Permit<Voice>>>>,
    reader: RefCell<Option<Reader>>,
    batch: Rc<RefCell<Vec<Entry>>>,
}

impl Copy {
    fn new(chase: &Chase) -> Self {
        let first = chase.feed.emptied().next();
        Self {
            state: chase.state.clone(),
            database: chase.database.clone(),
            feed: chase.feed.clone(),
            extent: Extent {
                begin: chase.extent.begin.max(first),
                end: chase.extent.end,
            },
            turn: Rc::default(),
            reader: RefCell::default(),
            batch: Rc::default(),
        }
    }

    fn event(&self, name: &'static std::ffi::CStr) -> Event {
        Event::new(Severity::Debug, name)
            .detail(c"FeedID", &self.feed.id)
            .detail(c"Range", &self.feed.range)
            .detail(c"EndVersion", self.extent.end.0)
    }
}

impl Copying for Copy {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.state.host
    }

    fn wanted(&self) -> Extent {
        self.extent
    }

    fn local(&self) -> Local {
        Local {
            emptied: self.feed.emptied(),
            fetched: self.feed.progress().fetched,
            durably_fetched: self.feed.arrived().get(),
            custody: self.feed.custody(),
        }
    }

    fn lock(&self) -> Operation<()> {
        let (turns, turn) = (self.feed.fetching.clone(), self.turn.clone());
        async move {
            turn.replace(Some(turns.take(1, Priority::DEFAULT_YIELD).await?));
            Ok(())
        }
        .boxed_local()
    }

    fn hold_lock(&self) {}

    fn durably_fetched(&self, version: Version) -> Operation<()> {
        self.feed.arrived().at_least(version).boxed_local()
    }

    fn report_nothing(&self, start: Version) {
        let nothing = self.event(c"FetchChangeFeedNoOp");
        self.host().report(nothing.detail(c"StartVersion", start.0));
    }

    fn open(&self, start: Version) {
        let subject = Subject {
            id: self.feed.id.clone(),
            begin: start,
            end: self.extent.end,
            range: self.feed.range.clone(),
            buffer: ReplyBuffer {
                bytes: STREAM_BYTES as i32,
                ..self.database.tuning().feeds.unlimited()
            },
            popped_data: Flag::On,
        };
        let current = Current::new(&self.database);
        let pursuit = current.follow(subject);
        self.reader.replace(Some(Reader {
            current,
            _pursuit: pursuit,
        }));
    }

    fn reached(&self, version: Version) -> Operation<()> {
        let current = &self.state.versions.current;
        current.at_least(version).boxed_local()
    }

    fn budget(&self) -> Budget {
        match self.state.purse.budget() {
            Funds::Left => Budget::Left,
            Funds::Used => Budget::Used,
        }
    }

    fn budget_changed(&self) -> Operation<()> {
        self.state.purse.changed().boxed_local()
    }

    fn next_batch(&self) -> Operation<usize> {
        let reader = self.reader.borrow();
        let current = reader.as_ref().map(|reader| reader.current.clone());
        let batch = self.batch.clone();
        async move {
            let current = current.ok_or_else(|| Fault::violated("a feed is followed"))?;
            let versions = current.next().await?.into_iter();
            batch.replace(versions.map(Entry::from).collect());
            Ok(batch.borrow().len())
        }
        .boxed_local()
    }

    fn batch_version(&self, index: usize) -> Version {
        self.batch.borrow()[index].version
    }

    fn popped(&self) -> Version {
        let reader = self.reader.borrow();
        let popped = reader.as_ref().map(|reader| reader.current.popped());
        popped.unwrap_or(Version::NONE)
    }

    fn pop(&self) {
        let popped = self.popped();
        self.feed.empty(popped.previous());
        let version = self.state.record_feed(&self.feed);
        let extent = Extent {
            begin: FIRST,
            end: popped,
        };
        self.state.clear_feed(version, &self.feed.id, extent);
    }

    fn write(&self, index: usize) {
        let batch = self.batch.borrow();
        let entry = &batch[index];
        let row = durable_row(&self.feed.id, entry.version);
        self.state.vault.write_row(&row, &entry.encoded());
        let ledger = &self.state.vault.ledger;
        ledger.count(Count::KvSystemClearRanges);
        let fetched = self.feed.progress().fetched;
        self.feed.fetch(fetched.max(entry.version));
    }

    fn skip(&self, _: usize) {}

    fn clear_written(&self, extent: Extent) {
        let rows = durable_rows(&self.feed.id, extent);
        self.state.vault.write(&Change::Clear(rows));
        let ledger = &self.state.vault.ledger;
        ledger.count(Count::KvSystemClearRanges);
    }

    fn clear_logged(&self, extent: Extent) {
        let latest = self.state.vault.memory.latest();
        self.state.clear_feed(latest, &self.feed.id, extent);
    }

    fn count_batch(&self) {
        let bytes = self.batch.borrow().iter().map(Entry::bytes).sum();
        self.state.feeds.note_fetch(&self.feed.id);
        let ledger = &self.state.vault.ledger;
        ledger.add(Count::FeedBytesFetched, bytes);
        self.state.purse.grant(-bytes);
    }

    fn report_failure(&self, fault: &Fault) {
        let failure = self.event(c"FetchChangeFeedError");
        self.host().report(failure.because(*fault));
    }

    fn report(&self, start: Version, copied: Copied) {
        self.host().report(
            self.event(c"FetchChangeFeedDone")
                .detail(c"StartVersion", start.0)
                .detail(c"EmptyVersion", self.feed.emptied().0)
                .detail(c"FirstFetchedVersion", copied.first.0)
                .detail(c"LastFetchedVersion", copied.last.0)
                .detail(c"VersionsFetched", copied.versions),
        );
    }
}

struct Chase {
    state: Rc<State<Voice>>,
    database: NativeDatabase,
    feed: Rc<Feed<Voice>>,
    extent: Extent,
}

impl Chase {
    fn event(&self, name: &'static std::ffi::CStr) -> Event {
        Event::new(Severity::Debug, name)
            .detail(c"FeedID", &self.feed.id)
            .detail(c"Range", &self.feed.range)
            .detail(c"BeginVersion", self.extent.begin.0)
            .detail(c"EndVersion", self.extent.end.0)
    }
}

impl State<Voice> {
    fn destroy_feed(&self, feed: &Feed<Voice>) {
        let version = self.vault.memory.latest();
        self.forget_feed(&feed.id, version);
        feed.destroy(version);
        self.feeds.clean_up_at(&feed.id, version);
        self.feeds.announce_destroyed(&feed.id);
    }
}

impl Pursuit for Chase {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.state.host
    }

    fn wanted(&self) -> Extent {
        self.extent
    }

    fn announce(&self) {
        self.host().report(self.event(c"FetchChangeFeed"));
    }

    fn cleanup(&self) -> Option<Version> {
        self.state.feeds.cleanup(&self.feed.id)
    }

    fn report_cleanup(&self, version: Version) {
        let waiting = self.event(c"FetchChangeFeedWaitCleanup");
        self.host()
            .report(waiting.detail(c"CleanupVersion", version.0));
    }

    fn report_interruption(&self) {
        let cancelled = self.event(c"FetchChangeFeedCancelledByCleanup");
        self.host().report(cancelled);
    }

    fn made_durable(&self, version: Version) -> Operation<()> {
        let durable = &self.state.versions.durable;
        durable.at_least(version).boxed_local()
    }

    fn committed(&self) -> Version {
        self.state.versions.desired.get()
    }

    fn reached_commit(&self, version: Version) -> Operation<()> {
        let desired = &self.state.versions.desired;
        desired.at_least(version).boxed_local()
    }

    fn copy(&self) -> Operation<Version> {
        copy_feed(Copy::new(self)).boxed_local()
    }

    fn note_fetch(&self) {
        self.state.feeds.note_fetch(&self.feed.id);
    }

    fn destroy(&self) {
        self.host()
            .report(self.event(c"DestroyingChangeFeedFromFetch"));
        self.state.destroy_feed(&self.feed);
    }
}

pub struct Inquest {
    pub state: Rc<State<Voice>>,
    pub database: NativeDatabase,
    pub range: KeyRange,
    pub removed: Removed,
    pub selected: Selected,
    pub listing: Rc<RefCell<Listing>>,
    pub leaving: RefCell<BTreeMap<Bytes, Version>>,
}

impl Inquest {
    fn entry(&self, index: usize) -> OverlappingChangeFeed {
        self.listing.borrow().feeds[index].clone()
    }

    fn feed(&self, index: usize) -> Rc<Feed<Voice>> {
        let feed = self.state.feeds.find(&self.entry(index).feed);
        feed.expect("a listed feed is known by now")
    }

    fn absentee(&self, index: usize) -> Option<(Rc<Feed<Voice>>, Version)> {
        let leaving = self.leaving.borrow();
        let (id, left_at) = leaving.iter().nth(index)?;
        let feed = self.state.feeds.find(id);
        Some((feed.expect("a leaving feed is known"), *left_at))
    }
}

impl Survey for Inquest {
    fn version(&self) -> Version {
        self.state.versions.current.get()
    }

    fn reached(&self, version: Version) -> Operation<()> {
        let current = &self.state.versions.current;
        current.at_least(version).boxed_local()
    }

    fn announce(&self, version: Version) {
        self.state.host.report(
            Event::new(Severity::Debug, c"FetchChangeFeedMetadata")
                .detail(c"Range", &self.range)
                .detail(c"FetchVersion", version.0),
        );
    }

    fn request(&self, version: Version) -> Operation<()> {
        let (database, range) = (self.database.clone(), self.range.clone());
        let listing = self.listing.clone();
        async move {
            listing.replace(listed(&database, &range, version).await?);
            Ok(())
        }
        .boxed_local()
    }

    fn collect_leaving(&self) {
        let feeds = self.state.feeds.within(&self.range);
        let leaving = feeds.iter().filter(|feed| {
            let is_alive = existence(feed.standing()) == Existence::Alive;
            is_alive && feed.custody() == Custody::Leaving
        });
        let leaving = leaving.map(|feed| (feed.id.clone(), feed.described()));
        self.leaving.borrow_mut().extend(leaving);
    }

    fn drop_destroyed(&self) -> Result<(), Fault> {
        while let Some(removed) = (!self.removed.is_empty())
            .then(|| self.removed.next().now_or_never())
            .flatten()
        {
            let removed = removed?;
            let mut listing = self.listing.borrow_mut();
            if listing.feeds.iter().any(|entry| entry.feed == removed) {
                listing.feeds.retain(|entry| entry.feed != removed);
                self.leaving.borrow_mut().remove(&removed);
            }
        }
        Ok(())
    }

    fn listed(&self, index: usize) -> Option<Listed> {
        let listing = self.listing.borrow();
        listing.feeds.get(index).map(|entry| Listed {
            emptied: entry.empty_version,
            stopped: entry.stop_version,
            described: entry.metadata_version,
        })
    }

    fn report(&self, index: usize, version: Version) {
        let entry = self.entry(index);
        self.state.host.report(
            Event::new(Severity::Debug, c"FetchedChangeFeedInfo")
                .detail(c"FeedID", &entry.feed)
                .detail(c"Range", &entry.range)
                .detail(c"FetchVersion", version.0)
                .detail(c"EmptyVersion", entry.empty_version.0)
                .detail(c"StopVersion", entry.stop_version.0)
                .detail(c"FeedMetadataVersion", entry.metadata_version.0),
        );
    }

    fn known(&self, index: usize) -> Option<Known> {
        let feed = self.state.feeds.find(&self.entry(index).feed)?;
        Some(Known {
            emptied: feed.emptied(),
            stopped: feed.stopped(),
            custody: feed.custody(),
            existence: existence(feed.standing()),
        })
    }

    fn create(&self, index: usize) {
        let entry = self.entry(index);
        self.state.feeds.add(Origin {
            id: entry.feed,
            range: entry.range,
            emptied: entry.empty_version,
            stopped: entry.stop_version,
            created: Version::NONE,
        });
    }

    fn sight(&self, index: usize) -> Sighting {
        let id = self.entry(index).feed;
        match self.leaving.borrow_mut().remove(&id) {
            Some(_) => Sighting::Expected,
            None => Sighting::Unexpected,
        }
    }

    fn revive(&self, index: usize, version: Version) {
        let feed = self.feed(index);
        self.state.host.report(
            Event::new(Severity::Debug, c"ResetChangeFeedInfoFromFetch")
                .detail(c"FeedID", &feed.id)
                .detail(c"Range", &feed.range)
                .detail(c"FetchVersion", version.0),
        );
        feed.revive();
    }

    fn stop(&self, index: usize, version: Version) {
        self.feed(index).stop(version);
    }

    fn empty(&self, index: usize, version: Version) {
        self.feed(index).set_emptied(version);
    }

    fn select(&self, index: usize) {
        let id = self.entry(index).feed;
        self.selected.borrow_mut().push(id);
    }

    fn describe(&self, index: usize, version: Version) -> Description {
        match self.feed(index).date(version) {
            true => Description::Changed,
            false => Description::Current,
        }
    }

    fn record(&self, index: usize) {
        let feed = self.feed(index);
        self.state.record_feed(&feed);
        feed.trim(feed.emptied().next());
    }

    fn missing(&self, index: usize) -> Option<Missing> {
        let (feed, left_at) = self.absentee(index)?;
        Some(Missing {
            left_at,
            surveyed_at: self.listing.borrow().version_of(&feed.range),
        })
    }

    fn destroy(&self, index: usize) {
        let absentee = self.absentee(index);
        absentee.into_iter().for_each(|(feed, _)| {
            self.state.host.report(
                Event::new(Severity::Debug, c"DestroyingChangeFeedFromFetchMetadata")
                    .detail(c"FeedID", &feed.id)
                    .detail(c"Range", &feed.range),
            );
            self.state.destroy_feed(&feed);
        });
    }
}

pub fn survey(inquest: Inquest) -> Eventual<()> {
    Eventual::launch(survey_feeds(inquest))
}

pub struct Expedition {
    pub state: Rc<State<Voice>>,
    pub database: NativeDatabase,
    pub slots: Rc<Permits<Voice>>,
    pub fetch: Uid,
    pub extent: Extent,
    pub removed: Removed,
    pub selected: Selected,
    pub added: BTreeSet<Bytes>,
    pub slot: Rc<RefCell<Option<Permit<Voice>>>>,
    pub fetches: RefCell<BTreeMap<Bytes, Eventual<Version>>>,
    pub gone: Rc<RefCell<Option<Bytes>>>,
}

impl Expedition {
    fn start_one(&self, id: &Bytes, begin: Version) {
        let feed = self.state.feeds.find(id);
        let feed = feed.filter(|feed| feed.custody() == Custody::Kept);
        feed.into_iter().for_each(|feed| {
            let chase = Chase {
                state: self.state.clone(),
                database: self.database.clone(),
                feed,
                extent: Extent {
                    begin,
                    end: self.extent.end,
                },
            };
            let fetch = Eventual::launch(pursue_feed(chase));
            self.fetches.borrow_mut().insert(id.clone(), fetch);
        });
    }
}

impl Dispatch for Expedition {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.state.host
    }

    fn server(&self) -> Service {
        Service::Running
    }

    fn selection(&self) -> Selection {
        match self.selected.borrow().is_empty() && self.added.is_empty() {
            true => Selection::Empty,
            false => Selection::Feeds,
        }
    }

    fn take_slot(&self) -> Operation<()> {
        let (slots, slot) = (self.slots.clone(), self.slot.clone());
        async move {
            slot.replace(Some(slots.take(1, Priority::DEFAULT_YIELD).await?));
            Ok(())
        }
        .boxed_local()
    }

    fn hold_slot(&self) {}

    fn start(&self) {
        let selected = self.selected.borrow().clone();
        selected
            .iter()
            .for_each(|id| self.start_one(id, self.extent.begin));
        self.added.iter().for_each(|id| self.start_one(id, FIRST));
    }

    fn removal(&self) -> Removal {
        match self.removed.is_empty() {
            true => Removal::Absent,
            false => Removal::Pending,
        }
    }

    fn next_removal(&self) -> Operation<()> {
        let (removed, gone) = (self.removed.clone(), self.gone.clone());
        async move {
            gone.replace(Some(removed.next().await?));
            Ok(())
        }
        .boxed_local()
    }

    fn drop_removed(&self) {
        self.gone.take().into_iter().for_each(|gone| {
            self.fetches.borrow_mut().remove(&gone);
            self.selected.borrow_mut().retain(|id| *id != gone);
        });
    }

    fn drop_fetched(&self) -> Result<usize, Fault> {
        let mut fetches = self.fetches.borrow_mut();
        while let Some(outcome) = fetches
            .first_key_value()
            .and_then(|(_, fetch)| fetch.outcome().cloned())
        {
            outcome?;
            fetches.pop_first();
        }
        Ok(fetches.len())
    }

    fn first_fetched(&self) -> Operation<()> {
        let fetches = self.fetches.borrow();
        let first = fetches.first_key_value().map(|(_, fetch)| fetch.clone());
        async move {
            match first {
                Some(first) => first.await.map(drop),
                None => Ok(()),
            }
        }
        .boxed_local()
    }

    fn forget_feed_removals(&self) {
        self.state.feeds.ignore_destroyed(self.fetch);
    }
}

pub fn dispatch(expedition: Expedition) -> Eventual<()> {
    Eventual::launch(dispatch_feeds(expedition))
}
