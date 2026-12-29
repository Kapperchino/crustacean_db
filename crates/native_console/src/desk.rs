use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Row, Rows, Transaction},
    uid::Uid,
};
use crustacean_blob::{lineage::Record, purge};
use crustacean_console::{
    commands::{
        blobs::{Deed, Force},
        feeds::Change,
        metaclusters::{self, Restoration},
        tenancy::{Access, Listing, Subject},
    },
    desk::{
        AuditOrder, AuditRecord, Capacity, ClusterKind, ClusterSettings, Desk, Examination,
        Granule, HotRange, Measure, Place, Presence, Reach, Reboot, Registration, Restored,
        Sampling, Scan, Shard, Store, TenantOrder, Verdict, Versions,
    },
};
use crustacean_core::{
    address::{Address, Contact, ENCRYPTED},
    error::ErrorCode,
    key::KeyRange,
    protocol::Continuation,
    version::Version,
};
use crustacean_granules::records::{decoded_history, decoded_history_key, history_key};
use crustacean_management::{
    feed::{self, update_database},
    maintenance::advance,
    office::Office,
};
use crustacean_native_client::{
    blob_ranges::{self, Wish},
    settings::Setting,
};
use crustacean_native_database::{
    blob_ranges::{
        Afterwards, flushed, purge_finished, purged, restored, set_blobbified, verified,
    },
    configuring,
    database::NativeDatabase,
    errands::{self, Restart, Workman},
    feeds::popped,
    holdings, listing,
    office::{NativeOffice, letters},
    record::parsed,
    steward,
    tenant::NativeTenant,
    transaction::NativeTransaction,
};
use crustacean_native_network::cluster::Coordinator;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_tenancy::entry::TenantEntry;
use crustacean_wire::{
    domain::Flag,
    interface::{
        configuration::Document, management::ConsistencyScan, proxy::Shard as Located,
        storage::StorageServerInterface,
    },
    uid::Uid as WireId,
};
use futures::{FutureExt, TryFutureExt, future::ready};

use crate::{
    audits::{self, Order},
    draft::NativeDraft,
    estate::Estate,
    feeds::NativeFeed,
    tenancy,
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
    lodging: RefCell<Option<Lodging>>,
}

struct Lodging {
    entry: TenantEntry,
    tenant: NativeTenant,
}

#[derive(Clone)]
pub struct NativeDesk(Rc<Room>);

impl NativeDesk {
    pub fn new(database: &NativeDatabase, terminal: Terminal) -> Self {
        Self(Rc::new(Room {
            office: NativeOffice::new(database),
            terminal,
            lodging: RefCell::default(),
        }))
    }

    fn database(&self) -> &NativeDatabase {
        self.0.office.database()
    }

    fn transaction(&self) -> NativeTransaction {
        self.database().begin(Dialect::ReadsItsWrites)
    }

    fn estate(&self) -> Estate {
        self.0.office.clone().into()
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

fn described(record: Record) -> Granule {
    let parents = record.parents();
    let begin = parents.first().map(|parent| parent.range.begin().clone());
    let ends = parents.iter().map(|parent| parent.range.end().clone());
    Granule {
        id: Uid(record.id.0),
        range: record.born.range.clone(),
        version: record.born.since,
        parents: parents.iter().map(|parent| parent.since).collect(),
        boundaries: begin.into_iter().chain(ends).collect(),
    }
}

impl Desk for NativeDesk {
    type Host = NativeOffice;
    type Transaction = NativeDraft;
    type Feed = NativeFeed;

    fn host(&self) -> &NativeOffice {
        &self.0.office
    }

    fn begin(&self, place: Place) -> NativeDraft {
        match place {
            Place::Configuration => configuring::begin(self.database()).into(),
            Place::Cluster => self.transaction().into(),
            Place::Tenant => {
                let lodging = self.0.lodging.borrow();
                let tenant = lodging.as_ref().map(|lodging| lodging.tenant.clone());
                let dialect = Dialect::ReadsItsWrites;
                NativeTransaction::begin_in(self.database(), dialect, tenant).into()
            }
        }
    }

    fn enter_tenant(&self, name: &[u8]) -> Operation<Presence> {
        let (desk, name) = (self.clone(), Bytes::copy_from_slice(name));
        async move {
            let found = tenancy::find(desk.transaction(), name.clone()).await?;
            Ok(match found {
                Some(entry) => {
                    let tenant = NativeTenant::open(desk.database(), name);
                    desk.0.lodging.replace(Some(Lodging { entry, tenant }));
                    Presence::Known
                }
                None => Presence::Missing,
            })
        }
        .boxed_local()
    }

    fn leave_tenant(&self) {
        self.0.lodging.take();
    }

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

    fn registration(&self, stored: &[u8]) -> Operation<Registration> {
        ready(tenancy::registration(stored)).boxed_local()
    }

    fn check_connection(&self, connection: &[u8]) -> Result<(), Fault> {
        parsed(connection).map(drop)
    }

    fn create_metacluster(&self, name: &[u8], prefix: i64) -> Operation<Option<Bytes>> {
        let name = Bytes::copy_from_slice(name);
        tenancy::create_metacluster(self.estate(), name, prefix).boxed_local()
    }

    fn decommission_metacluster(&self) -> Operation<()> {
        tenancy::decommission(self.estate()).boxed_local()
    }

    fn register_cluster(&self, name: &[u8], settings: &ClusterSettings<'_>) -> Operation<()> {
        tenancy::register(self.estate(), name, settings)
    }

    fn remove_cluster(
        &self,
        name: &[u8],
        kind: ClusterKind,
        force: metaclusters::Force,
    ) -> Operation<Reach> {
        let name = Bytes::copy_from_slice(name);
        tenancy::remove_cluster(self.estate(), name, kind, force).boxed_local()
    }

    fn restore_cluster(&self, restoration: &Restoration<'_>) -> Operation<Restored> {
        tenancy::restore(self.estate(), restoration)
    }

    fn configure_cluster(
        &self,
        draft: &NativeDraft,
        name: &[u8],
        settings: &ClusterSettings<'_>,
    ) -> Operation<()> {
        draft.manage(|transaction| tenancy::configure_cluster(transaction, name, settings))
    }

    fn list_clusters(&self, begin: &[u8], end: &[u8], rows: i32) -> Operation<Vec<Bytes>> {
        let [begin, end] = [begin, end].map(Bytes::copy_from_slice);
        tenancy::cluster_names(self.transaction(), begin, end, rows).boxed_local()
    }

    fn cluster(&self, name: &[u8]) -> Operation<Bytes> {
        let name = Bytes::copy_from_slice(name);
        tenancy::describe_cluster(self.transaction(), name).boxed_local()
    }

    fn metacluster_capacity(&self, draft: &NativeDraft) -> Operation<Capacity> {
        draft.manage(|transaction| tenancy::capacity(transaction).boxed_local())
    }

    fn order_tenant(&self, order: &TenantOrder<'_>) -> Operation<()> {
        tenancy::order(self.estate(), order)
    }

    fn list_tenants(&self, listing: &Listing) -> Operation<Vec<Bytes>> {
        tenancy::list(self.transaction(), listing.clone()).boxed_local()
    }

    fn tenant(
        &self,
        draft: &NativeDraft,
        kind: ClusterKind,
        subject: Subject<'_>,
    ) -> Operation<Bytes> {
        let handle = tenancy::handle(subject);
        draft.manage(|transaction| tenancy::describe(transaction, kind, handle).boxed_local())
    }

    fn lock_tenant(
        &self,
        draft: &NativeDraft,
        tenant: i64,
        access: Access,
        id: Uid,
    ) -> Operation<()> {
        draft.manage(|transaction| tenancy::lock(transaction, tenant, access, id).boxed_local())
    }

    fn tenant_groups(
        &self,
        draft: &NativeDraft,
        kind: ClusterKind,
        listing: &Listing,
    ) -> Operation<Vec<Bytes>> {
        let listing = listing.clone();
        draft.manage(|transaction| tenancy::groups(transaction, kind, listing).boxed_local())
    }

    fn tenant_group(
        &self,
        draft: &NativeDraft,
        kind: ClusterKind,
        name: &[u8],
    ) -> Operation<Option<Bytes>> {
        let name = Bytes::copy_from_slice(name);
        draft.manage(|transaction| tenancy::group(transaction, kind, name).boxed_local())
    }

    fn tenant_prefix(&self) -> Result<Option<Bytes>, Fault> {
        let lodging = self.0.lodging.borrow();
        Ok(lodging.as_ref().map(|lodging| lodging.entry.prefix()))
    }

    fn newest_version(&self) -> Operation<Version> {
        self.database().begin(Dialect::Native).read_version()
    }

    fn order_blobs(
        &self,
        deed: Deed,
        range: &KeyRange,
        version: Option<Version>,
    ) -> Operation<Verdict> {
        let (database, range) = (self.database().clone(), range.clone());
        let flush = |afterwards| {
            let (database, range) = (database.clone(), range.clone());
            flushed(database, None, range, version, afterwards).boxed_local()
        };
        let ordered = match deed {
            Deed::Start => set_blobbified(database, None, range, Wish::Mark).boxed_local(),
            Deed::Stop => set_blobbified(database, None, range, Wish::Clear).boxed_local(),
            Deed::Flush => flush(Afterwards::Nothing),
            Deed::Compact => flush(Afterwards::Compact),
            Deed::Restore => restored(database, range, version).boxed_local(),
        };
        let judged = ordered.map_ok(|verdict| match verdict {
            blob_ranges::Verdict::Refused => Verdict::Failed,
            blob_ranges::Verdict::Done => Verdict::Done,
        });
        judged.boxed_local()
    }

    fn purge(&self, range: &KeyRange, version: Version, force: Force) -> Operation<Bytes> {
        let reach = match force {
            Force::Careful => purge::Reach::Expired,
            Force::Forced => purge::Reach::Everything,
        };
        purged(self.database().clone(), None, range.clone(), version, reach).boxed_local()
    }

    fn purged(&self, purge: &[u8]) -> Operation<()> {
        purge_finished(self.database().clone(), Bytes::copy_from_slice(purge)).boxed_local()
    }

    fn verify_blobs(&self, range: &KeyRange, version: Option<Version>) -> Operation<Version> {
        verified(self.database().clone(), None, range.clone(), version).boxed_local()
    }

    fn granules(
        &self,
        draft: &NativeDraft,
        range: &KeyRange,
        limit: i32,
    ) -> Operation<Vec<KeyRange>> {
        draft.manage(|transaction| transaction.attempt().granule_ranges(range, limit))
    }

    fn granule_key(&self, range: &KeyRange, version: Version) -> Result<Bytes, Fault> {
        Ok(history_key(range, version))
    }

    fn granule(&self, key: &[u8], value: &[u8]) -> Result<Granule, Fault> {
        decoded_history(decoded_history_key(key)?, value).map(described)
    }

    fn feed_range(&self, stored: &[u8]) -> Result<KeyRange, Fault> {
        feed::Registration::read(stored).map(|registration| registration.range)
    }

    fn change_feed(&self, id: &[u8], change: Change, range: &KeyRange) -> Operation<()> {
        let change = match change {
            Change::Create => feed::Change::Create,
            Change::Stop => feed::Change::Stop,
            Change::Destroy => feed::Change::Destroy,
        };
        let (office, database) = (self.0.office.clone(), self.database().clone());
        let id = Bytes::copy_from_slice(id);
        update_database(office, database, id, change, range.clone()).boxed_local()
    }

    fn pop_feed(&self, id: &[u8], version: Version) -> Operation<()> {
        popped(self.database().clone(), Bytes::copy_from_slice(id), version).boxed_local()
    }

    fn follow_feed(&self, id: &[u8], begin: Version, end: Version) -> NativeFeed {
        NativeFeed::start(self.database(), id, begin, end)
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
        let coordinator: Result<Coordinator, _> = String::from_utf8_lossy(place).parse();
        coordinator
            .map(|coordinator| coordinator.to_string().into())
            .map_err(|_| Fault::genuine(ErrorCode::CONNECTION_STRING_INVALID))
    }
}
