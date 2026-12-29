use std::rc::Rc;

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Row, Rows, Transaction},
    uid::Uid,
};
use crustacean_console::{
    commands::{
        blobs::{Deed, Force},
        feeds::Change,
        metaclusters::{self, Restoration},
        tenancy::{Access, Listing, Subject},
    },
    desk::{
        AuditOrder, AuditRecord, Availability, Capacity, ClusterKind, ClusterSettings, Desk,
        Examination, Feed, Granule, HotRange, Measure, Place, Presence, Reach, Reboot,
        Registration, Restored, Sampling, Scan, Shard, Store, TenantOrder, Verdict, Versions,
    },
};
use crustacean_core::{
    address::{Address, Contact, ENCRYPTED},
    error::ErrorCode,
    key::KeyRange,
    protocol::Continuation,
    version::Version,
};
use crustacean_management::{maintenance::advance, office::Office};
use crustacean_native_client::settings::Setting;
use crustacean_native_database::{
    configuring,
    database::NativeDatabase,
    errands::{self, Restart, Workman},
    holdings, listing,
    office::{NativeOffice, letters},
    steward,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        configuration::Document, management::ConsistencyScan, proxy::Shard as Located,
        storage::StorageServerInterface,
    },
    uid::Uid as WireId,
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    audits::{self, Order},
    draft::NativeDraft,
    missing::{MISSING, availability, missing},
    terminal::Terminal,
};

const STATUS: &[u8] = b"\xff\xff/status/json";
const SAMPLE_RATE: &[u8] = b"config/fdb_client_info/client_txn_sample_rate";
const SIZE_LIMIT: &[u8] = b"config/fdb_client_info/client_txn_size_limit";
const NO_LIMIT: i64 = -1;
const SCHEMA: &str = include_str!("schema.json");
const UNREADABLE: Fault = Fault::genuine(ErrorCode::SERIALIZATION_FAILED);

const FRESH_SCAN: ConsistencyScan = ConsistencyScan {
    enabled: Flag::Off,
    restart: Flag::Off,
    ceiling: 0,
    interval: 7 * 24 * 60 * 60,
    bytes_read: 0,
    last_round_start: 0.0,
    last_round_finish: 0.0,
    round_duration: 0.0,
    finished_rounds: 0,
};

struct Room {
    office: NativeOffice,
    terminal: Terminal,
}

#[derive(Clone)]
pub struct NativeDesk(Rc<Room>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoFeed {}

impl Feed for NoFeed {
    fn next(&self) -> Operation<Bytes> {
        match *self {}
    }

    fn reaches(&self, _: Version) -> Operation<()> {
        match *self {}
    }
}

impl NativeDesk {
    pub fn new(database: &NativeDatabase, terminal: Terminal) -> Self {
        Self(Rc::new(Room {
            office: NativeOffice::new(database),
            terminal,
        }))
    }

    fn database(&self) -> &NativeDatabase {
        self.0.office.database()
    }
}

fn stable(contact: Contact) -> Address {
    let is_encrypted = |address: &Address| address.flags & ENCRYPTED != 0;
    let second = contact
        .secondary
        .filter(|_| !is_encrypted(&contact.primary));
    second.unwrap_or(contact.primary)
}

fn store(server: &StorageServerInterface) -> Store {
    Store {
        listing: listing::listing(server),
        address: listing::server_contact(server).primary.to_string(),
        locality: listing::server_locality(server),
    }
}

fn shard(located: &Located) -> Shard {
    Shard {
        range: located.range.clone(),
        stores: located.servers.iter().map(store).collect(),
    }
}

fn scan_of(stored: &[u8]) -> Result<ConsistencyScan, Fault> {
    match stored {
        [] => Ok(FRESH_SCAN),
        stored => ConsistencyScan::read(&Bytes::copy_from_slice(stored)).map_err(|_| UNREADABLE),
    }
}

fn owned(id: WireId) -> Uid {
    Uid([id.first, id.second])
}

impl Desk for NativeDesk {
    type Host = NativeOffice;
    type Transaction = NativeDraft;
    type Feed = NoFeed;

    fn host(&self) -> &NativeOffice {
        &self.0.office
    }

    fn begin(&self, place: Place) -> NativeDraft {
        match place {
            Place::Configuration => configuring::begin(self.database()).into(),
            Place::Cluster | Place::Tenant => self.database().begin(Dialect::ReadsItsWrites).into(),
        }
    }

    fn enter_tenant(&self, _: &[u8]) -> Operation<Presence> {
        missing()
    }

    fn leave_tenant(&self) {}

    fn say(&self, text: &[u8]) {
        self.0.terminal.say(text);
    }

    fn complain(&self, text: &[u8]) {
        self.0.terminal.complain(text);
    }

    fn flush(&self) {
        self.0.terminal.flush();
    }

    fn reason(&self, fault: Fault) -> String {
        fault.code.description().to_owned()
    }

    fn read_line(&self, prompt: &str) -> Operation<Option<Bytes>> {
        self.0.terminal.read_line(prompt)
    }

    fn remember(&self, _: &[u8]) {}

    fn interrupted(&self) -> Operation<()> {
        self.0.terminal.interrupted()
    }

    fn connected(&self) -> Operation<()> {
        let database = self.database().clone();
        async move { database.connected().await }.boxed_local()
    }

    fn status(&self) -> Operation<Option<Bytes>> {
        let transaction = self.database().begin(Dialect::ReadsItsWrites);
        async move { transaction.get(STATUS).await }.boxed_local()
    }

    fn versions(&self) -> Versions {
        match self.database().network().has_incompatible() {
            true => Versions::Mixed,
            false => Versions::Matching,
        }
    }

    fn unique_id(&self) -> Uid {
        Office::unique_id(&self.0.office)
    }

    fn letters(&self, count: usize) -> String {
        letters(self.0.office.host(), count)
    }

    fn reboot(&self, addresses: &[u8], reboot: Reboot) -> Operation<u64> {
        let addresses = Bytes::copy_from_slice(addresses);
        let restart = Restart {
            check: Flag::from(reboot.examination == Examination::Thorough),
            seconds: reboot.seconds as u32,
        };
        let database = self.database().clone();
        async move { errands::reboot(database, &addresses, restart).await }
            .map_ok(u64::from)
            .boxed_local()
    }

    fn snapshot(&self, id: &str, command: &[u8]) -> Operation<()> {
        let id = Uid::parse(id.as_bytes());
        let (database, command) = (self.database().clone(), Bytes::copy_from_slice(command));
        async move {
            let Uid([first, second]) =
                id.ok_or(Fault::genuine(ErrorCode::CLIENT_INVALID_OPERATION))?;
            errands::snapshot(database, WireId { first, second }, command).await
        }
        .boxed_local()
    }

    fn recover_into(&self, datacenter: &[u8]) -> Operation<()> {
        let datacenter = Bytes::copy_from_slice(datacenter);
        steward::recover_into(self.database().clone(), datacenter).boxed_local()
    }

    fn advance(&self, version: Version) -> Operation<()> {
        let office = self.0.office.clone();
        advance(office, self.database().clone(), version).boxed_local()
    }

    fn sampling(&self) -> Operation<Sampling> {
        let database = self.database().clone();
        async move {
            database.settings_known().await?;
            let settings = database.settings();
            Ok(Sampling {
                rate: match settings.find(SAMPLE_RATE) {
                    Some(Setting::Double(rate)) => rate,
                    _ => f64::INFINITY,
                },
                size: match settings.find(SIZE_LIMIT) {
                    Some(Setting::Integer(size)) => size,
                    _ => NO_LIMIT,
                },
            })
        }
        .boxed_local()
    }

    fn second_address(&self, worker: &[u8]) -> Result<Option<Bytes>, Fault> {
        let second = Workman::read(worker)?.second_address();
        Ok(second.map(|address| address.to_string().into()))
    }

    fn partner(&self, listing: &[u8]) -> Result<Option<Uid>, Fault> {
        listing::server(listing).map(|server| server.testing_pair.map(owned))
    }

    fn store_address(&self, listing: &[u8]) -> Result<Bytes, Fault> {
        let server = listing::server(listing)?;
        let contact = listing::server_contact(&server);
        Ok(contact.primary.to_string().into())
    }

    fn stable_address(&self, listing: &[u8]) -> Result<Bytes, Fault> {
        let server = listing::server(listing)?;
        Ok(stable(listing::server_contact(&server)).to_string().into())
    }

    fn hot_ranges(
        &self,
        listing: &[u8],
        measure: Measure,
        range: &KeyRange,
        count: i32,
    ) -> Operation<Vec<HotRange>> {
        let (database, range) = (self.database().clone(), range.clone());
        let server = listing::server(listing);
        async move {
            let found = holdings::hot_ranges(database, server?, range, measure as u8, count);
            let found = found.await?.into_iter();
            Ok(found
                .map(|found| HotRange {
                    begin: found.range.begin().clone(),
                    end: found.range.end().clone(),
                    bytes: found.bytes,
                    read_bytes: found.read_bandwidth,
                    read_operations: found.read_operations,
                })
                .collect())
        }
        .boxed_local()
    }

    fn registration(&self, _: &[u8]) -> Operation<Registration> {
        missing()
    }

    fn check_connection(&self, _: &[u8]) -> Result<(), Fault> {
        Err(MISSING)
    }

    fn create_metacluster(&self, _: &[u8], _: i64) -> Operation<Option<Bytes>> {
        missing()
    }

    fn decommission_metacluster(&self) -> Operation<()> {
        missing()
    }

    fn register_cluster(&self, _: &[u8], _: &ClusterSettings<'_>) -> Operation<()> {
        missing()
    }

    fn remove_cluster(&self, _: &[u8], _: ClusterKind, _: metaclusters::Force) -> Operation<Reach> {
        missing()
    }

    fn restore_cluster(&self, _: &Restoration<'_>) -> Operation<Restored> {
        missing()
    }

    fn configure_cluster(
        &self,
        _: &NativeDraft,
        _: &[u8],
        _: &ClusterSettings<'_>,
    ) -> Operation<()> {
        missing()
    }

    fn list_clusters(&self, _: &[u8], _: &[u8], _: i32) -> Operation<Vec<Bytes>> {
        missing()
    }

    fn cluster(&self, _: &[u8]) -> Operation<Bytes> {
        missing()
    }

    fn metacluster_capacity(&self, _: &NativeDraft) -> Operation<Capacity> {
        missing()
    }

    fn order_tenant(&self, _: &TenantOrder<'_>) -> Operation<()> {
        missing()
    }

    fn list_tenants(&self, _: &Listing) -> Operation<Vec<Bytes>> {
        missing()
    }

    fn tenant(&self, _: &NativeDraft, _: ClusterKind, _: Subject<'_>) -> Operation<Bytes> {
        missing()
    }

    fn lock_tenant(&self, _: &NativeDraft, _: i64, _: Access, _: Uid) -> Operation<()> {
        missing()
    }

    fn tenant_groups(&self, _: &NativeDraft, _: ClusterKind, _: &Listing) -> Operation<Vec<Bytes>> {
        missing()
    }

    fn tenant_group(&self, _: &NativeDraft, _: ClusterKind, _: &[u8]) -> Operation<Option<Bytes>> {
        missing()
    }

    fn tenant_prefix(&self) -> Result<Option<Bytes>, Fault> {
        Ok(None)
    }

    fn newest_version(&self) -> Operation<Version> {
        self.database().begin(Dialect::Native).read_version()
    }

    fn order_blobs(&self, _: Deed, _: &KeyRange, _: Option<Version>) -> Operation<Verdict> {
        missing()
    }

    fn purge(&self, _: &KeyRange, _: Version, _: Force) -> Operation<Bytes> {
        missing()
    }

    fn purged(&self, _: &[u8]) -> Operation<()> {
        missing()
    }

    fn verify_blobs(&self, _: &KeyRange, _: Option<Version>) -> Operation<Version> {
        missing()
    }

    fn granules(&self, _: &NativeDraft, _: &KeyRange, _: i32) -> Operation<Vec<KeyRange>> {
        missing()
    }

    fn granule_key(&self, _: &KeyRange, _: Version) -> Result<Bytes, Fault> {
        Err(MISSING)
    }

    fn granule(&self, _: &[u8], _: &[u8]) -> Result<Granule, Fault> {
        Err(MISSING)
    }

    fn feed_range(&self, _: &[u8]) -> Result<KeyRange, Fault> {
        Err(MISSING)
    }

    fn change_feed(&self, _: &[u8], _: Change, _: &KeyRange) -> Operation<()> {
        missing()
    }

    fn pop_feed(&self, _: &[u8], _: Version) -> Operation<()> {
        missing()
    }

    fn follow_feed(&self, _: &[u8], _: Version, _: Version) -> NoFeed {
        unreachable!("the changefeed command is not available")
    }

    fn store_id(&self, listing: &[u8]) -> Result<Uid, Fault> {
        listing::server(listing).map(|server| owned(server.id))
    }

    fn audit(&self, order: &AuditOrder) -> Operation<Uid> {
        let (database, order) = (self.database().clone(), Order::try_from(order));
        async move {
            let Order { audit, engine } = order?;
            steward::audit(database, audit, engine).await
        }
        .boxed_local()
    }

    fn audit_record(&self, stored: &[u8]) -> Result<AuditRecord, Fault> {
        audits::record(stored)
    }

    fn shards(&self, range: &KeyRange) -> Operation<Option<Vec<Shard>>> {
        holdings::shards(self.database().clone(), range.clone())
            .map_ok(|found| Some(found.iter().map(shard).collect()))
            .boxed_local()
    }

    fn holders(&self, key: &[u8], version: Version) -> Operation<Option<Vec<Store>>> {
        let key = Bytes::copy_from_slice(key);
        holdings::holders(self.database().clone(), key, version)
            .map_ok(|found| Some(found.iter().map(store).collect()))
            .boxed_local()
    }

    fn held(&self, store: &Store, key: &[u8], version: Version) -> Operation<Option<Bytes>> {
        let (database, key) = (self.database().clone(), Bytes::copy_from_slice(key));
        let server = listing::server(&store.listing);
        async move { holdings::held(database, server?, key, version).await }.boxed_local()
    }

    fn held_rows(&self, store: &Store, range: &KeyRange, version: Version) -> Operation<Rows> {
        let (database, range) = (self.database().clone(), range.clone());
        let server = listing::server(&store.listing);
        async move {
            let found = holdings::held_rows(database, server?, range, version).await?;
            found
                .error
                .map_or(Ok(()), |code| Err(Fault::genuine(code)))?;
            let rows = found.rows.0.into_iter().map(|row| Row {
                key: row.key,
                value: row.value,
            });
            let rows = rows.collect();
            Ok(match found.more {
                Continuation::More => Rows::Limited(rows),
                Continuation::Exhausted => Rows::Complete(rows),
            })
        }
        .boxed_local()
    }

    fn scan(&self, stored: &[u8]) -> Result<Scan, Fault> {
        let scan = scan_of(stored)?;
        Ok(Scan {
            enabled: scan.enabled == Flag::On,
            restart: scan.restart == Flag::On,
            ceiling: scan.ceiling,
            interval: scan.interval,
        })
    }

    fn scan_record(&self, stored: &[u8], scan: Scan) -> Result<Bytes, Fault> {
        Ok(ConsistencyScan {
            enabled: Flag::from(scan.enabled),
            restart: Flag::from(scan.restart),
            ceiling: scan.ceiling,
            interval: scan.interval,
            ..scan_of(stored)?
        }
        .document())
    }

    fn schema(&self) -> Result<Bytes, Fault> {
        Ok(Bytes::from_static(SCHEMA.as_bytes()))
    }

    fn canonical(&self, place: &[u8]) -> Result<Bytes, Fault> {
        let address: Result<Address, _> = String::from_utf8_lossy(place).parse();
        address
            .map(|address| address.to_string().into())
            .map_err(|_| Fault::genuine(ErrorCode::CONNECTION_STRING_INVALID))
    }

    fn availability(&self, command: &[u8]) -> Availability {
        availability(command)
    }
}
