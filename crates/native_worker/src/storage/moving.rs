use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    convert::Infallible,
    rc::{Rc, Weak},
};

use bytes::Bytes;
use crustacean_backup::database::{
    Database, Dialect, Isolation, Privilege, Selection, Transaction,
};
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    protocol::{Continuation, Row},
    version::Version,
};
use crustacean_granules::{paging::PageRows, restoration::Restoration};
use crustacean_native_database::{database::NativeDatabase, transaction::NativeTransaction};
use crustacean_read_your_writes::page::{Page, Rest};
use crustacean_runtime::{
    conveyor::Conveyor,
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    permits::Permit,
    priority::Priority,
    promise::Promised,
};
use crustacean_storage_server::{
    acquisition::{Budget, Mishap, Reach, Server as Service, Shard, Source, acquire},
    arriving::{Arriving, Withheld, publish, split},
    durability::Budget as Funds,
    feed_copy::{Custody, Extent},
    oversight::{FetchRecords, FetchTuning, Running},
    slow_fetch::{SlowFetch, warn_of_slow_fetch},
};
use crustacean_wire::uid::Uid;
use futures::{
    FutureExt,
    future::{ready, try_join},
};

use crate::voice::Voice;

use super::{
    feed_moves::{Expedition, Inquest, Removed, Selected, dispatch, survey},
    feed_service::FIRST,
    injection::{Injected, Injection},
    ledger::Count,
    rows::{Book, Flag},
    state::{State, Update},
    territory::{Fetcher, Reeve},
    vault::{Change, Destination},
};

const BLOCK_BYTES: i32 = 2_000_000;
const ROW_BYTES: usize = 8;
const FETCH_REPORTS: FetchTuning = FetchTuning {
    interval: 30.0,
    too_long: 300.0,
};
const RETRY: f64 = 0.01;
const COMMAND_ROWS: PageRows = PageRows(1000);
const READS_UNCACHED: i32 = 508;

pub struct Courier {
    database: NativeDatabase,
}

impl Courier {
    pub fn new(database: &NativeDatabase) -> Rc<Self> {
        Rc::new(Self {
            database: database.clone(),
        })
    }
}

#[derive(Clone)]
struct Block {
    rows: Vec<Row>,
    covered: KeyRange,
    next: Bytes,
    more: Continuation,
}

impl Block {
    fn new(page: &Page, missing: &KeyRange) -> Result<Self, Fault> {
        let rows: Vec<Row> = page.rows.iter().cloned().collect();
        let last = rows.last().map(|row| successor(&row.key));
        let whole = missing.end().clone();
        let (end, next, more) = match page.rest {
            Rest::Nothing => (whole.clone(), whole, Continuation::Exhausted),
            Rest::More => {
                let next = page.through.clone().or_else(|| last.clone());
                let next = next.ok_or_else(|| Fault::violated("a limited read gets somewhere"));
                (last.unwrap_or(whole), next?, Continuation::More)
            }
        };
        Ok(Self {
            rows,
            covered: missing.until(&end),
            next,
            more,
        })
    }

    fn bytes(&self) -> i64 {
        let rows = self.rows.iter();
        let sizes = rows.map(|row| row.key.len() + row.value.len() + ROW_BYTES);
        sizes.sum::<usize>() as i64
    }
}

struct Acquirer {
    courier: Rc<Courier>,
    reeve: Reeve<Voice>,
    landing: RefCell<Weak<Arriving<Update>>>,
    warning: RefCell<Eventual<Infallible>>,
    id: Uid,
    range: RefCell<KeyRange>,
    began: f64,
    executing_since: Cell<f64>,
    slot: Rc<RefCell<Option<Permit<Voice>>>>,
    lock: Rc<RefCell<Option<Permit<Voice>>>>,
    transaction: RefCell<Option<NativeTransaction>>,
    begin: RefCell<Bytes>,
    block: Rc<RefCell<Option<Block>>>,
    ahead: RefCell<Option<Ahead>>,
    bytes: Cell<i64>,
    data: RefCell<Promised<()>>,
    durable: RefCell<Promised<()>>,
    injection: Rc<RefCell<Option<Injection>>>,
    removed: Removed,
    survey: RefCell<Option<Eventual<()>>>,
    feeds: Selected,
    feed_fetch: RefCell<Option<Eventual<()>>>,
}

fn refused(state: &State<Voice>, what: &'static str, range: &KeyRange) -> Fault {
    state.host.report(
        Event::error(c"UnsupportedStorageRequest")
            .detail(c"Request", what)
            .detail(c"Range", range),
    );
    Fault::genuine(ErrorCode::UNSUPPORTED_OPERATION)
}

struct Ahead {
    blocks: Rc<Conveyor<Block>>,
    _reading: Eventual<()>,
}

impl Ahead {
    fn begin(transaction: NativeTransaction, range: KeyRange) -> Self {
        let blocks = Rc::<Conveyor<Block>>::default();
        let read = blocks.clone();
        let reading = async move {
            let Err(ending) = read_ahead(&transaction, range, &read).await;
            read.end(ending);
            Ok(())
        };
        Self {
            blocks,
            _reading: Eventual::launch(reading),
        }
    }
}

async fn read_ahead(
    transaction: &NativeTransaction,
    range: KeyRange,
    blocks: &Conveyor<Block>,
) -> Result<Infallible, Fault> {
    let mut missing = range;
    let mut more = Continuation::More;
    while more == Continuation::More {
        let selection = Selection {
            bytes: Some(BLOCK_BYTES),
            least_rows: 0,
            isolation: Isolation::Snapshot,
            ..Selection::from(&missing)
        };
        let page = transaction.page(&selection).await?;
        let block = Block::new(&page, &missing)?;
        missing = missing.since(&block.next);
        more = block.more;
        blocks.put(block);
    }
    Err(Fault::genuine(ErrorCode::END_OF_STREAM))
}

fn give_back(withheld: Vec<Withheld<Update>>, earlier: &Arriving<Update>) -> Result<(), Fault> {
    withheld.into_iter().try_for_each(|update| {
        let letters = update.contents.into_inner().into_iter();
        let mut letters = letters.filter_map(|letter| letter.within(earlier.range()));
        letters.try_for_each(|letter| {
            earlier.withhold(update.version, Default::default, |update| {
                update.borrow_mut().push(letter);
            })
        })
    })
}

fn awaited(work: &RefCell<Option<Eventual<()>>>) -> Operation<()> {
    let work = work.borrow().clone();
    async move {
        match work {
            Some(work) => work.await,
            None => Err(Fault::violated("the feeds of a shard are looked for")),
        }
    }
    .boxed_local()
}

fn nothing() -> Operation<()> {
    ready(Ok(())).boxed_local()
}

impl Fetcher<Voice> for Courier {
    fn fetch(
        self: Rc<Self>,
        state: &Rc<State<Voice>>,
        range: &KeyRange,
        landing: Weak<Arriving<Update>>,
    ) -> Eventual<()> {
        let reeve = Reeve {
            state: state.clone(),
            fetcher: self.clone(),
        };
        let id = Uid::random();
        let began = state.host.now();
        let running = Running {
            since: began,
            range: range.clone(),
        };
        state.running.begin(id, running);
        Eventual::launch(acquire(Acquirer {
            courier: self,
            reeve,
            warning: RefCell::new(warned(&state.host, landing.clone())),
            landing: RefCell::new(landing),
            id,
            removed: state.feeds.follow_destroyed(id),
            survey: RefCell::default(),
            feeds: Rc::default(),
            feed_fetch: RefCell::default(),
            range: RefCell::new(range.clone()),
            began,
            executing_since: Cell::default(),
            slot: Rc::default(),
            lock: Rc::default(),
            transaction: RefCell::default(),
            begin: RefCell::new(range.begin().clone()),
            block: Rc::default(),
            ahead: RefCell::default(),
            bytes: Cell::default(),
            data: RefCell::new(Promised::settled(Ok(()))),
            durable: RefCell::new(Promised::settled(Ok(()))),
            injection: Rc::default(),
        }))
    }
}

impl Acquirer {
    fn state(&self) -> &Rc<State<Voice>> {
        &self.reeve.state
    }

    fn debug(&self, kind: &'static std::ffi::CStr) -> Event {
        Event::new(Severity::Debug, kind).detail(c"FKID", self.id.to_string())
    }

    fn dispatch(&self, extent: Extent, added: BTreeSet<Bytes>) {
        self.feed_fetch.replace(Some(dispatch(Expedition {
            state: self.state().clone(),
            database: self.courier.database.clone(),
            slots: self.state().feed_fetches.clone(),
            fetch: self.id,
            extent,
            removed: self.removed.clone(),
            selected: self.feeds.clone(),
            added,
            slot: Rc::default(),
            fetches: RefCell::default(),
            gone: Rc::default(),
        })));
    }

    fn milliseconds_since(&self, since: f64) -> i64 {
        (1000.0 * (self.state().host.now() - since)) as i64
    }
}

impl Drop for Acquirer {
    fn drop(&mut self) {
        self.state().running.end(self.id);
    }
}

struct Landing {
    host: Voice,
    shard: Weak<Arriving<Update>>,
}

impl SlowFetch for Landing {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.host
    }

    fn too_long(&self) -> f64 {
        FETCH_REPORTS.too_long
    }

    fn phase(&self) -> i32 {
        let shard = self.shard.upgrade();
        shard.map_or(0, |shard| shard.phase() as i32)
    }

    fn range(&self) -> KeyRange {
        let shard = self.shard.upgrade();
        shard.map_or_else(
            || KeyRange::until_key(Bytes::new()),
            |shard| shard.range().clone(),
        )
    }
}

fn warned(host: &Voice, shard: Weak<Arriving<Update>>) -> Eventual<Infallible> {
    let host = host.clone();
    Eventual::launch(warn_of_slow_fetch(Landing { host, shard }))
}

pub struct Records(pub Rc<State<Voice>>);

impl FetchRecords for Records {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.0.host
    }

    fn tuning(&self) -> FetchTuning {
        FETCH_REPORTS
    }

    fn running(&self) -> Vec<Running> {
        self.0.running.every()
    }

    fn lose_track(&self) {}
}

impl Shard for Acquirer {
    type Host = Voice;
    type Contents = Update;

    fn host(&self) -> &Voice {
        &self.state().host
    }

    fn server(&self) -> Service {
        Service::Running
    }

    fn version(&self) -> Version {
        self.state().versions.current.get()
    }

    fn durable(&self) -> Version {
        self.state().versions.durable.get()
    }

    fn reached(&self, version: Version) -> Operation<()> {
        self.state()
            .versions
            .current
            .at_least(version)
            .boxed_local()
    }

    fn made_durable(&self, version: Version) -> Operation<()> {
        self.state()
            .versions
            .durable
            .at_least(version)
            .boxed_local()
    }

    fn landing(&self) -> Result<Rc<Arriving<Update>>, Fault> {
        let landing = self.landing.borrow().upgrade();
        landing.ok_or(Fault::CANCELLED)
    }

    fn server_started(&self) -> Operation<()> {
        let started = self.state().started.promised();
        let host = self.host().clone();
        async move {
            started.await?;
            host.pause(0.0, Priority::DEFAULT_DELAY).await
        }
        .boxed_local()
    }

    fn forget_feed_removals(&self) {
        self.state().feeds.ignore_destroyed(self.id);
    }

    fn announce(&self) {
        let range = self.range.borrow();
        self.host().report(
            self.debug(c"FetchKeysBegin")
                .detail(c"KeyBegin", range.begin())
                .detail(c"KeyEnd", range.end())
                .detail(c"Version", self.version().0),
        );
        self.survey.replace(Some(survey(Inquest {
            state: self.state().clone(),
            database: self.courier.database.clone(),
            range: range.clone(),
            removed: self.removed.clone(),
            selected: self.feeds.clone(),
            listing: Rc::default(),
            leaving: RefCell::default(),
        })));
    }

    fn last_available(&self) -> Option<Version> {
        let (state, range) = (self.state(), self.range.borrow());
        let available = state.available.within(&range).into_iter();
        let reaches = available.chain(state.dirty.within(&range));
        let newest = reaches.map(|reached| reached.newest).max()?;
        (newest != Version::NONE).then_some(newest)
    }

    fn take_slot(&self) -> Operation<()> {
        let (slots, slot) = (self.state().fetches.clone(), self.slot.clone());
        async move {
            slot.replace(Some(slots.take(1, Priority::DEFAULT_YIELD).await?));
            Ok(())
        }
        .boxed_local()
    }

    fn hold_slot(&self) {
        self.executing_since.set(self.host().now());
        let ledger = &self.state().vault.ledger;
        ledger.count(Count::FetchWaitingCount);
        ledger.add(
            Count::FetchWaitingMilliseconds,
            self.milliseconds_since(self.began),
        );
    }

    fn release_slot(&self) {
        drop(self.slot.take());
    }

    fn source(&self) -> Operation<Source> {
        let restoration = Restoration {
            host: self.host().clone(),
            database: self.courier.database.clone(),
            range: self.range.borrow().clone(),
            page: COMMAND_ROWS,
        };
        let state = self.state().clone();
        async move {
            match restoration.is_running().await? {
                false => Ok(Source::Servers),
                true => Err(refused(
                    &state,
                    "a shard restored from blobs",
                    &restoration.range,
                )),
            }
        }
        .boxed_local()
    }

    fn feeds_listed(&self) -> Operation<()> {
        awaited(&self.survey)
    }

    fn lock(&self) -> Operation<()> {
        let (lock, slot) = (self.state().journal_lock.clone(), self.lock.clone());
        async move {
            slot.replace(Some(lock.take(1, Priority::DEFAULT_YIELD).await?));
            Ok(())
        }
        .boxed_local()
    }

    fn unlock(&self) {
        drop(self.lock.take());
    }

    fn forget_locations(&self) {
        let range = self.range.borrow();
        let atlas = self.courier.database.atlas();
        atlas.forget_between(range.begin(), range.end());
    }

    fn open_read(&self) {
        let transaction = self.courier.database.begin(Dialect::Native);
        let claimed = [Privilege::FirstInLine, Privilege::LockAware];
        claimed
            .into_iter()
            .for_each(|privilege| transaction.claim(privilege).unwrap_or_default());
        let uncached = transaction.option(READS_UNCACHED, None);
        uncached.unwrap_or_default();
        self.transaction.replace(Some(transaction));
    }

    fn suffers(&self, _: Mishap) -> bool {
        false
    }

    fn newest_committed(&self) -> Operation<Version> {
        let transaction = self.transaction.borrow().clone();
        match transaction {
            Some(transaction) => transaction.read_version(),
            None => ready(Err(Fault::violated("a fetch reads in a transaction"))).boxed_local(),
        }
    }

    fn report_lost_version(&self, fault: &Fault) {
        let lost = Event::new(Severity::Warning, c"FetchKeyGRVError");
        self.host().report(lost.because(*fault));
    }

    fn read_at(&self, version: Version) {
        let unblocked = self.debug(c"FetchKeysUnblocked");
        self.host().report(unblocked.detail(c"Version", version.0));
        self.ahead.take();
        self.block.take();
        let transaction = self.transaction.borrow();
        if let Some(transaction) = transaction.as_ref() {
            transaction
                .attempt()
                .set_version(version)
                .unwrap_or_default();
        }
    }

    fn restored_source(&self) -> Operation<Source> {
        self.source()
    }

    fn restored_version(&self, version: Version) -> Operation<Version> {
        ready(Ok(version)).boxed_local()
    }

    fn read_servers(&self) {
        let transaction = self.transaction.borrow().clone();
        let range = self.range.borrow().clone();
        let ahead = transaction.map(|transaction| Ahead::begin(transaction, range));
        self.ahead.replace(ahead);
    }

    fn read_backup(&self, _: Version) {}

    fn expect_blocks(&self) {
        let begin = self.range.borrow().begin().clone();
        self.begin.replace(begin);
    }

    fn budget(&self) -> Budget {
        match self.state().purse.budget() {
            Funds::Left => Budget::Left,
            Funds::Used => Budget::Used,
        }
    }

    fn budget_changed(&self) -> Operation<()> {
        self.state().purse.changed().boxed_local()
    }

    fn next_block(&self) -> Operation<()> {
        let ahead = self.ahead.borrow();
        let blocks = ahead.as_ref().map(|ahead| ahead.blocks.clone());
        let block = self.block.clone();
        async move {
            let blocks = blocks.ok_or_else(|| Fault::violated("a fetch reads its source"))?;
            block.replace(Some(blocks.next().await?));
            Ok(())
        }
        .boxed_local()
    }

    fn store_block(&self, _: Version) -> Operation<()> {
        let state = self.state();
        self.block.borrow().iter().for_each(|block| {
            let engine = state.vault.engine();
            engine.clear(&block.covered);
            let rows = block.rows.iter();
            rows.for_each(|row| engine.set(&row.key, &row.value));
            self.bytes.update(|fetched| fetched + block.bytes());
            let ledger = &state.vault.ledger;
            ledger.add(Count::BytesFetched, block.bytes());
            ledger.add(Count::KvFetched, block.rows.len() as i64);
        });
        nothing()
    }

    fn sample_block(&self) {
        let state = self.state();
        self.block.take().into_iter().for_each(|block| {
            let bytes = block.bytes();
            block.rows.into_iter().for_each(|Row { key, value }| {
                let set = Change::Set { key, value };
                state.vault.note_sample(Destination::Engine, &set);
            });
            self.begin.replace(block.next);
            state.fetched.update(|fetched| fetched + bytes);
            state.purse.grant(-bytes);
        });
    }

    fn reach(&self) -> Reach {
        let (begin, range) = (self.begin.borrow(), self.range.borrow());
        match (*begin == *range.begin(), *begin < *range.end()) {
            (true, _) => Reach::Nothing,
            (false, true) => Reach::Part,
            (false, false) => Reach::Everything,
        }
    }

    fn report_failed_block(&self, fault: &Fault) {
        let failed = Event::info(c"FKBlockFail")
            .because(*fault)
            .once_per_second();
        let id = self.id.to_string();
        self.host().report(failed.detail(c"FKID", id));
    }

    fn ignore_locality(&self) {}

    fn report_attempts(&self, attempts: u32, version: Version) {
        self.host().report(
            Event::new(Severity::Warning, c"FetchPast")
                .detail(c"TotalAttempts", i64::from(attempts))
                .detail(c"FKID", self.id.to_string())
                .detail(c"N", version.0)
                .detail(c"E", self.version().0),
        );
    }

    fn retry_delay(&self) -> f64 {
        RETRY
    }

    fn split(&self) -> Result<(), Fault> {
        let boundary = self.begin.borrow().clone();
        let landing = self.landing()?;
        let withheld = landing.take_withheld();
        let earlier = split(&self.state().ground, &self.reeve, landing, &boundary)?;
        self.landing.replace(Rc::downgrade(&earlier));
        let warning = warned(self.host(), Rc::downgrade(&earlier));
        drop(self.warning.replace(warning));
        self.range.replace(earlier.range().clone());
        give_back(withheld, &earlier)
    }

    fn trust_locality(&self) {}

    fn report_copied(&self) {
        let duration = self.host().now() - self.began;
        self.host().report(
            Event::info(c"FetchKeysStats")
                .detail(c"TotalBytes", self.bytes.get())
                .detail(c"Duration", duration)
                .detail(c"Rate", self.bytes.get() as f64 / duration),
        );
    }

    fn fetch_feeds(&self, until: Version) {
        let extent = Extent {
            begin: FIRST,
            end: until,
        };
        self.dispatch(extent, BTreeSet::new());
    }

    fn expect_data(&self, version: Version) {
        let versions = &self.state().versions;
        let next = versions.oldest.get().next();
        self.durable.replace(versions.durable.at_least(next));
        self.data.replace(versions.current.at_least(version));
    }

    fn data_arrived(&self) -> Operation<()> {
        let (data, durable) = (self.data.borrow().clone(), self.durable.borrow().clone());
        async move { try_join(data, durable).await.map(drop) }.boxed_local()
    }

    fn feeds_fetched(&self) -> Operation<()> {
        awaited(&self.feed_fetch)
    }

    fn turn_in_update(&self) -> Operation<()> {
        self.host().report(self.debug(c"FKAfterFinalCommit"));
        let (turn, slot) = (self.state().turns.next(), self.injection.clone());
        async move {
            slot.replace(Some(turn.await?));
            Ok(())
        }
        .boxed_local()
    }

    fn transfer(&self, version: Version) {
        self.host().report(self.debug(c"FKUpdateBatch"));
        self.state().vault.memory.window_mut().advance(version);
    }

    fn fetch_new_feeds(&self, after: Version, until: Version) {
        let present = self.state().feeds.within(&self.range.borrow());
        let present = present
            .iter()
            .filter(|feed| feed.custody() == Custody::Kept);
        let mut added: BTreeSet<Bytes> = present.map(|feed| feed.id.clone()).collect();
        self.feeds.borrow().iter().for_each(|id| {
            added.remove(id);
        });
        let extent = Extent {
            begin: after,
            end: until,
        };
        self.dispatch(extent, added);
    }

    fn inject(&self, version: Version, updates: Vec<Update>) {
        let injection = self.injection.borrow();
        let letters = updates.into_iter().map(|update| Injected {
            version,
            letters: update.into_inner(),
        });
        let injection = injection
            .as_ref()
            .expect("updates are handed in during a turn");
        injection.borrow_mut().extend(letters);
    }

    fn new_feeds_fetched(&self) -> Operation<()> {
        awaited(&self.feed_fetch)
    }

    fn make_available(&self, _: Version) {
        let range = self.range.borrow();
        self.state().mark(Book::Available, &range, Flag::Set);
    }

    fn publish(&self) -> Result<(), Fault> {
        publish(&self.state().ground, &self.reeve, self.landing()?)
    }

    fn report_success(&self) {
        let ledger = &self.state().vault.ledger;
        ledger.count(Count::FetchExecutingCount);
        let executing = self.milliseconds_since(self.executing_since.get());
        ledger.add(Count::FetchExecutingMilliseconds, executing);
        self.host().report(self.debug(c"FetchKeysEnd"));
    }

    fn report_end(&self, fault: &Fault) {
        let ended = self.debug(c"FetchKeysEnd").because(*fault);
        self.host()
            .report(ended.detail(c"Version", self.version().0));
    }

    fn discard_stored(&self) {
        let vault = &self.state().vault;
        let cleared = Change::Clear(self.range.borrow().clone());
        vault.put(Destination::Engine, &cleared);
        vault.ledger.count(Count::KvSystemClearRanges);
    }

    fn discard_applied(&self) {
        let state = self.state();
        let range = self.range.borrow();
        state.remove(&range).unwrap_or_default();
        state.mark(Book::Available, &range, Flag::Unset);
        state.dirty.set(&range, state.vault.memory.latest());
    }

    fn fail(&self, fault: &Fault) {
        if fault.code != ErrorCode::OPERATION_CANCELLED {
            let range = self.range.borrow();
            self.host().report(
                Event::error(c"FetchKeysError")
                    .because(*fault)
                    .detail(c"Elapsed", self.host().now() - self.began)
                    .detail(c"KeyBegin", range.begin())
                    .detail(c"KeyEnd", range.end()),
            );
            self.state().trouble.settle(Err(*fault));
        }
    }
}

#[cfg(test)]
mod tests {
    use crustacean_backup::change::{Change as Mutated, Kind};
    use crustacean_core::error::ErrorCode;
    use crustacean_read_your_writes::selector::Extremes;

    use super::*;
    use crate::storage::letters::Letter;

    fn text(text: &str) -> Bytes {
        Bytes::copy_from_slice(text.as_bytes())
    }

    fn range(begin: &str, end: &str) -> KeyRange {
        KeyRange::new(text(begin), text(end)).unwrap()
    }

    fn page(keys: &[&str], rest: Rest, through: Option<&str>) -> Page {
        let rows = keys.iter().map(|key| Row {
            key: text(key),
            value: text("value"),
        });
        Page {
            rows: rows.collect::<Vec<_>>().into(),
            rest,
            extremes: Extremes {
                begin: false,
                end: false,
            },
            through: through.map(text),
        }
    }

    #[test]
    fn a_limited_block_without_rows_goes_on_where_the_read_ended() {
        let block = Block::new(&page(&[], Rest::More, Some("m")), &range("a", "z")).unwrap();
        assert_eq!((block.next, block.more), (text("m"), Continuation::More));
    }

    #[test]
    fn a_limited_block_goes_on_behind_its_last_row_or_where_the_read_ended() {
        let missing = range("a", "z");
        let cut = Block::new(&page(&["b", "c"], Rest::More, None), &missing).unwrap();
        assert_eq!((cut.next, cut.covered), (text("c\0"), range("a", "c\0")));
        let ended = Block::new(&page(&["b"], Rest::More, Some("m")), &missing).unwrap();
        assert_eq!((ended.next, ended.covered), (text("m"), range("a", "b\0")));
    }

    #[test]
    fn a_complete_block_covers_everything_that_was_missing() {
        let missing = range("a", "z");
        let block = Block::new(&page(&["b"], Rest::Nothing, None), &missing).unwrap();
        assert_eq!((&block.covered, &block.next), (&missing, missing.end()));
        assert_eq!(block.more, Continuation::Exhausted);
    }

    #[test]
    fn a_limited_block_that_got_nowhere_is_a_fault() {
        let block = Block::new(&page(&[], Rest::More, None), &range("a", "z"));
        assert_eq!(
            block.err().map(|fault| fault.code),
            Some(ErrorCode::INTERNAL_ERROR)
        );
    }

    fn set(key: &str) -> Letter {
        Letter {
            change: Mutated {
                kind: Kind::SET,
                first: text(key),
                second: text("value"),
            },
            bytes: 1,
        }
    }

    #[test]
    fn a_split_shard_keeps_the_updates_of_its_earlier_part() {
        let whole = Arriving::<Update>::begin(range("a", "z"), |_| Eventual::ready(()));
        let withhold = |version, letters: Vec<Letter>| {
            let add = |update: &Update| update.borrow_mut().extend(letters);
            whole
                .withhold(Version(version), Update::default, add)
                .unwrap();
        };
        withhold(1, vec![set("b"), set("n")]);
        withhold(2, vec![set("p")]);
        withhold(3, vec![Letter::clearing(&range("k", "q")), set("c")]);
        let earlier = Arriving::<Update>::begin(range("a", "m"), |_| Eventual::ready(()));
        give_back(whole.take_withheld(), &earlier).unwrap();
        let kept: Vec<_> = earlier
            .take_withheld()
            .into_iter()
            .map(|update| (update.version, update.contents.into_inner()))
            .collect();
        let cleared = Letter::clearing(&range("k", "m"));
        let expected = [
            (Version(1), vec![set("b")]),
            (Version(3), vec![cleared, set("c")]),
        ];
        assert_eq!(kept, expected);
    }
}
