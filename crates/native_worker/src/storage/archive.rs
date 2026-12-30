use std::{
    cell::{OnceCell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    last_first::gathered,
    promise::Promise,
};
use crustacean_storage::table::{Limits, Order, Row, Scan};
use crustacean_storage_server::{
    feed_copy::Custody,
    recollection::{Archive, Identity, Layout, Recollection, Share, Table},
    sample_recovery::{Loaded, Page, SampleStore, Tuning, recover_sample},
    shard_assignment::{Availability, Cause, Reassignment},
};
use crustacean_tenancy::stored::stored;
use crustacean_wire::uid::Uid;
use futures::FutureExt;

use super::{
    feed_store::{Description, Origin},
    ledger::Count,
    rows::{self, Book, Format},
    state::{State, every_key},
    tenants::{StoredTenant, read_tenant},
    territory::Reeve,
    vault::{Change, Destination},
};

const EVERYTHING: Limits = Limits {
    rows: i32::MAX as usize,
    bytes: i64::MAX,
};
const SAMPLE_PAGE: Limits = Limits {
    rows: 500_000,
    bytes: 500_000,
};
const SAMPLE_PIECES: u64 = 8;
const SAMPLE_START_PAUSE: f64 = 1.0;
const FACTS: [&[u8]; 8] = [
    rows::FORMAT,
    rows::ID,
    rows::PARTNER_ID,
    rows::TESTING_ID,
    rows::QUARANTINE,
    rows::VERSION,
    rows::LOG_PROTOCOL,
    rows::PRIMARY_LOCALITY,
];
const TABLES: [Table; 8] = [
    Table::PendingCheckpoints,
    Table::Checkpoints,
    Table::Available,
    Table::Assigned,
    Table::Feeds,
    Table::Tenants,
    Table::Shards,
    Table::Moves,
];

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Facts {
    pub id: Uid,
    pub version: Version,
    pub log_protocol: Option<i64>,
    pub primary_locality: Option<i8>,
}

type Shared<T> = Rc<OnceCell<T>>;

pub struct Shelves<H: Host> {
    reeve: Reeve<H>,
    facts: Shared<Vec<Option<Bytes>>>,
    tables: Shared<Vec<Vec<Row>>>,
    found: Rc<RefCell<Facts>>,
    outlined: Promise<()>,
    admitted: Promise<()>,
}

fn keep<T>(shelf: &OnceCell<T>, found: T) -> Result<(), Fault> {
    let kept = shelf.set(found);
    kept.map_err(|_| Fault::violated("a store is read once"))
}

fn unsupported(what: &'static str) -> Event {
    Event::new(Severity::Error, c"UnsupportedStoredState").detail(c"State", what)
}

impl<H: Host> Shelves<H> {
    pub fn new(reeve: Reeve<H>, found: Rc<RefCell<Facts>>) -> Self {
        Self {
            reeve,
            facts: Rc::default(),
            tables: Rc::default(),
            found,
            outlined: Promise::default(),
            admitted: Promise::default(),
        }
    }

    fn state(&self) -> &Rc<State<H>> {
        &self.reeve.state
    }

    fn fact(&self, key: &[u8]) -> Option<Bytes> {
        let place = FACTS.iter().position(|fact| *fact == key)?;
        self.facts.get()?.get(place)?.clone()
    }

    fn refuse(&self, what: &'static str) -> Fault {
        self.state().host.report(unsupported(what));
        Fault::genuine(ErrorCode::WORKER_RECOVERY_FAILED)
    }

    fn restore_feed(&self, id: Bytes, description: &Description) {
        let state = self.state();
        state.host.report(
            Event::new(Severity::Debug, c"RestoringChangeFeed")
                .detail(c"FeedID", &id)
                .detail(c"Range", &description.range)
                .detail(c"StopVersion", description.stopped.0)
                .detail(c"PopVer", description.popped.0)
                .detail(c"MetadataVersion", description.described.0),
        );
        let feed = state.feeds.add(Origin {
            id,
            range: description.range.clone(),
            emptied: description.popped.previous(),
            stopped: description.stopped,
            created: Version::NONE,
        });
        feed.date(description.described);
        feed.store(self.found.borrow().version);
        feed.settle();
    }

    fn needed<T>(&self, found: Option<T>) -> Result<T, Fault> {
        found.ok_or_else(|| self.refuse("a store without its identity or version"))
    }
}

pub fn table_range(table: Table) -> KeyRange {
    let prefix: &'static [u8] = match table {
        Table::PendingCheckpoints => b"\xff\xffPendingCheckpoint/",
        Table::Checkpoints => b"\xff\xffCheckpoint/",
        Table::Available => b"\xff\xffShardAvailable/",
        Table::Assigned => b"\xff\xffShardAssigned/",
        Table::Feeds => b"\xff\xffCF/",
        Table::Tenants => b"\xff\xffTM/",
        Table::Shards => b"\xff\xffStorageServerShard/",
        Table::Moves => b"\xff\xffMoveInShard/",
    };
    KeyRange::starting_with(Bytes::from_static(prefix))
}

impl<H: Host> Archive for Shelves<H> {
    type Host = H;
    type Row = Row;

    fn host(&self) -> &H {
        &self.state().host
    }

    fn open(&self) {
        let state = self.state();
        let sample = SampleShelf {
            state: state.clone(),
            outlined: self.outlined.clone(),
            admitted: self.admitted.clone(),
        };
        let restored = state.clone();
        state.crew.rely_on(async move {
            recover_sample(sample).await?;
            restored.vault.gauges.finish_restoration();
            Ok(())
        });
        state.host.report(Event::info(c"ReadingDurableState"));
    }

    fn facts_read(&self) -> Operation<()> {
        let engine = self.state().vault.engine();
        let reads: Vec<_> = FACTS.iter().map(|fact| engine.read(fact)).collect();
        let facts = self.facts.clone();
        async move { keep(&facts, gathered(reads).await?) }.boxed_local()
    }

    fn tables_read(&self) -> Operation<()> {
        let engine = self.state().vault.engine();
        let read = |table: &Table| engine.scan(&table_range(*table), EVERYTHING);
        let reads: Vec<_> = TABLES.iter().map(read).collect();
        let tables = self.tables.clone();
        async move { keep(&tables, gathered(reads).await?) }.boxed_local()
    }

    fn sample_outlined(&self) -> Operation<()> {
        self.outlined.promised().boxed_local()
    }

    fn begin(&self) -> Recollection {
        self.state()
            .host
            .report(Event::info(c"RestoringDurableState"));
        match self.fact(rows::FORMAT) {
            Some(_) => Recollection::Server,
            None => Recollection::Nothing,
        }
    }

    fn abandon(&self) {
        let host = &self.state().host;
        host.report(Event::info(c"DBNeverInitialized"));
        host.report(Event::info(c"KVSRemoved").detail(c"Reason", "DBNeverInitialized"));
    }

    fn identify(&self) -> Result<Identity, Fault> {
        let format = self.fact(rows::FORMAT).unwrap_or_default();
        match Format::from(&format[..]) {
            Format::Ranges => Ok(()),
            Format::PhysicalShards => Err(self.refuse("shards with their physical place")),
            Format::Unknown => {
                self.state().host.report(
                    Event::error(c"UnsupportedDBFormat")
                        .detail(c"Format", &format)
                        .detail(c"Expected", Format::Ranges.text()),
                );
                Err(Fault::genuine(ErrorCode::WORKER_RECOVERY_FAILED))
            }
        }?;
        let alien = [rows::PARTNER_ID, rows::TESTING_ID, rows::QUARANTINE];
        match alien.iter().any(|fact| self.fact(fact).is_some()) {
            true => Err(self.refuse("a testing storage server or its partner")),
            false => Ok(()),
        }?;
        let id = self.fact(rows::ID);
        let id = self.needed(id.and_then(|id| rows::read_identity(&id)))?;
        let version = self.fact(rows::VERSION);
        let version = self.needed(version.and_then(|text| rows::read_version(&text)))?;
        self.found.replace(Facts {
            id,
            version,
            log_protocol: self
                .fact(rows::LOG_PROTOCOL)
                .and_then(|text| rows::read_number(&text)),
            primary_locality: self
                .fact(rows::PRIMARY_LOCALITY)
                .and_then(|text| text.first().map(|locality| *locality as i8)),
        });
        self.state().begin_at(version);
        Ok(Identity {
            version,
            layout: Layout::Ranges,
        })
    }

    fn rows(&self, table: Table) -> &[Row] {
        let place = TABLES.iter().position(|known| *known == table);
        let rows = self
            .tables
            .get()
            .zip(place)
            .and_then(|(tables, place)| tables.get(place));
        rows.map_or(&[], Vec::as_slice)
    }

    fn count(&self, _: Table) {}

    fn restore(&self, table: Table, row: usize) -> Result<(), Fault> {
        match table {
            Table::PendingCheckpoints | Table::Checkpoints => Err(self.refuse("a checkpoint")),
            Table::Feeds => {
                let row = &self.rows(table)[row];
                let id = row.key.slice(Book::Feeds.prefix().len()..);
                self.restore_feed(id, &Description::decode(&row.value)?);
                Ok(())
            }
            Table::Tenants => {
                let row = &self.rows(table)[row];
                let prefix = Book::Tenants.prefix().len();
                let tenant = self.needed(read_tenant(&row.key[prefix..]))?;
                let version = self.state().versions.current.get();
                let tenants = &self.state().tenants;
                let StoredTenant { latch } = stored(&row.value)?;
                tenants.insert(version, tenant, latch);
                Ok(())
            }
            Table::Available | Table::Assigned | Table::Shards | Table::Moves => {
                Err(Fault::violated("these rows are restored as ranges"))
            }
        }
    }

    fn merge_feeds(&self) {}

    fn mark(&self, range: &KeyRange, newest: Version) {
        self.state().available.set(range, newest);
    }

    fn is_marked(&self, range: &KeyRange, newest: Version) -> bool {
        let reaches = self.state().available.within(range);
        reaches.iter().all(|reached| reached.newest == newest)
    }

    fn assign(&self, range: &KeyRange, availability: Availability) -> Result<(), Fault> {
        let change = Reassignment {
            custody: match availability {
                Availability::Present => Custody::Kept,
                Availability::Absent => Custody::Leaving,
            },
            cause: Cause::Restore,
            version: self.found.borrow().version,
            founded: self.state().versions.initial.get(),
        };
        self.reeve.reassign(range, &change)
    }

    fn marked(&self, newest: Version) -> Vec<KeyRange> {
        let reaches = self.state().available.within(&every_key()).into_iter();
        let marked = reaches.filter(|reached| reached.newest == newest);
        marked.map(|reached| reached.range).collect()
    }

    fn erase(&self, range: &KeyRange) -> Result<(), Fault> {
        let vault = &self.state().vault;
        vault.ledger.add(Count::KvSystemClearRanges, 2);
        vault.put(Destination::Engine, &Change::Clear(range.clone()));
        Ok(())
    }

    fn validate(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn admit_sample(&self) {
        self.admitted.settle(Ok(()));
    }

    fn begin_shards(&self) {}

    fn share(&self, _: usize, _: &KeyRange) -> Result<Share, Fault> {
        Err(self.refuse("shards with their physical place"))
    }

    fn place_share(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn check_readable(&self, _: &KeyRange) -> Result<(), Fault> {
        Ok(())
    }

    fn renew(&self, _: &KeyRange) -> Result<(), Fault> {
        Ok(())
    }

    fn check_available(&self, _: &KeyRange, _: Availability) -> Result<(), Fault> {
        Ok(())
    }

    fn check_assigned(&self, _: &KeyRange, _: Availability) -> Result<(), Fault> {
        Ok(())
    }

    fn finish_shards(&self) -> Result<(), Fault> {
        Ok(())
    }
}

struct SampleShelf<H: Host> {
    state: Rc<State<H>>,
    outlined: Promise<()>,
    admitted: Promise<()>,
}

pub struct SamplePage(Scan);

impl Page for SamplePage {
    type Row = Row;

    fn rows(&self) -> &[Row] {
        &self.0.rows
    }

    fn bytes(&self) -> i64 {
        let rows = self.0.rows.iter();
        rows.map(|row| 24 + (row.key.len() + row.value.len()) as i64)
            .sum()
    }
}

impl<H: Host> SampleStore for SampleShelf<H> {
    type Host = H;
    type Page = SamplePage;

    fn host(&self) -> &H {
        &self.state.host
    }

    fn tuning(&self) -> Tuning {
        Tuning {
            page_bytes: SAMPLE_PAGE.bytes,
            pieces: SAMPLE_PIECES,
            page_pause: 0.0,
            start_pause: SAMPLE_START_PAUSE,
        }
    }

    fn read(&self, range: &KeyRange) -> Operation<SamplePage> {
        let engine = self.state.vault.engine();
        let page = engine.page(range, SAMPLE_PAGE, Order::Ascending);
        async move { page.await.map(SamplePage) }.boxed_local()
    }

    fn count(&self, page: &SamplePage) {
        let ledger = &self.state.vault.ledger;
        ledger.add(Count::KvScanBytes, page.bytes());
    }

    fn is_settled(&self, key: &[u8]) -> bool {
        self.state.vault.gauges.is_settled(key)
    }

    fn restore(&self, key: &[u8], amount: i64) {
        self.state.vault.gauges.restore(key, amount);
    }

    fn settle(&self, range: &KeyRange) {
        self.state.vault.gauges.settle(range);
    }

    fn report_range(&self, range: &KeyRange, loaded: Loaded) {
        self.state.host.report(
            Event::info(c"RecoveredByteSampleRange")
                .detail(c"Begin", range.begin())
                .detail(c"End", range.end())
                .detail(c"Fetches", i64::from(loaded.pages))
                .detail(c"Keys", i64::from(loaded.rows))
                .detail(c"ReadBytes", i64::from(loaded.bytes)),
        );
    }

    fn announce_outline(&self) {
        self.outlined.settle(Ok(()));
    }

    fn admitted(&self) -> Operation<()> {
        self.admitted.promised().boxed_local()
    }

    fn report_pieces(&self, pieces: usize) {
        let chunks = Event::info(c"RecoveredByteSampleChunkedRead");
        self.state.host.report(chunks.detail(c"Ranges", pieces));
    }
}
