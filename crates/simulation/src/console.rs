use std::{ffi::c_void, ops::Deref, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    database::{Row, Rows},
    uid::Uid,
    wire::Reader,
};
use crustacean_console::{
    commands::{
        blobs::{Deed, Force},
        feeds::Change,
        metaclusters::{self, Authority, Rehearsal, Restoration},
        status::{self, Saved},
        tenancy::{Access, Listing, Stage, Subject},
    },
    completion::completions,
    desk::{
        AuditKind, AuditOrder, AuditPhase, AuditRecord, Capacity, ClusterKind, ClusterSettings,
        Desk, Examination, Feed, Granule, HotRange, Measure, Place, Presence, Reach, Reboot,
        Registration, Restored, Sampling, Scan, Shard, Store, TenantOrder, Verdict, Versions,
    },
    hints::hint,
    manual::Manual,
    settings::{Choice, Settings, Stop},
    shell::{Greeting, Shell, Source},
    switches::Catalogue,
};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    database::{FlowTransaction, RawTransaction},
    file_backup::{explained, lossy},
    flow::{Outcome, RawCompletion, RawOperation, fetched, finished, sought, started},
    management::{FlowOffice, OFFICE, text_of},
    memory::Items,
};

type RawConsole = c_void;
type RawFeed = c_void;
type Write = extern "C-unwind" fn(Items<u8>);
type Start = extern "C-unwind" fn(*mut RawConsole) -> *mut RawOperation;
type StartWith = extern "C-unwind" fn(*mut RawConsole, Items<u8>) -> *mut RawOperation;
type Decode = extern "C-unwind" fn(Items<u8>) -> Outcome;
type Receive = extern "C-unwind" fn(*mut c_void, Items<u8>);
type Equip = extern "C-unwind" fn(*mut c_void, Choice, Items<u8>, Items<u8>);

unsafe extern "C-unwind" {
    fn crustacean_unique_id() -> Uid;
}

#[repr(C)]
pub struct RawConsoleRelease {
    package: Items<u8>,
    version: Items<u8>,
    source: Items<u8>,
    build: Items<u8>,
    cluster_file: Items<u8>,
    protocol: u64,
}

#[repr(C)]
pub struct RawLimits {
    memory: u64,
    api_version: i32,
    timeout: i32,
}

#[repr(C)]
struct RawScan {
    ceiling: i64,
    interval: i64,
    enabled: i32,
    restart: i32,
}

#[repr(C)]
struct RawHeat {
    listing: Items<u8>,
    begin: Items<u8>,
    end: Items<u8>,
    measure: Measure,
    count: i32,
}

fn hot_ranges(encoded: &[u8]) -> Result<Vec<HotRange>, Fault> {
    let mut reader = Reader::new(encoded);
    let count = reader.i32()?;
    (0..count)
        .map(|_| {
            Ok(HotRange {
                begin: Bytes::copy_from_slice(reader.text()?),
                end: Bytes::copy_from_slice(reader.text()?),
                bytes: reader.u64()? as i64,
                read_bytes: f64::from_bits(reader.u64()?),
                read_operations: f64::from_bits(reader.u64()?),
            })
        })
        .collect()
}

#[repr(C)]
struct RawAudit {
    begin: Items<u8>,
    end: Items<u8>,
    cancelled: Uid,
    kind: AuditKind,
    engine: i32,
}

fn audit_record(encoded: &[u8]) -> Result<AuditRecord, Fault> {
    let mut reader = Reader::new(encoded);
    let id = Uid::read(&mut reader)?;
    Ok(AuditRecord {
        id,
        range: bounds(&mut reader)?,
        kind: AuditKind::try_from(reader.i32()?)?,
        phase: AuditPhase(reader.i32()?),
        mistake: text(&mut reader)?,
    })
}

#[repr(C)]
struct RawSetting {
    name: Items<u8>,
    value: Items<u8>,
    is_set: i32,
}

#[derive(Clone, Copy)]
#[repr(i32)]
enum RawDeed {
    Create,
    Delete,
    DeleteById,
    Configure,
    Rename,
    Lock,
}

#[repr(C)]
struct RawTenancy {
    name: Items<u8>,
    replacement: Items<u8>,
    settings: Items<RawSetting>,
    lock: Uid,
    tenant: i64,
    deed: RawDeed,
    detail: i32,
}

impl RawTenancy {
    fn about(deed: RawDeed, name: &[u8]) -> Self {
        Self {
            name: name.into(),
            replacement: b""[..].into(),
            settings: Items::NONE,
            lock: Uid::default(),
            tenant: 0,
            deed,
            detail: 0,
        }
    }
}

fn raw_settings(order: &TenantOrder<'_>) -> Vec<RawSetting> {
    let settings = match order {
        TenantOrder::Create { settings, .. } | TenantOrder::Configure { settings, .. } => {
            Some(*settings)
        }
        _ => None,
    };
    let raw = |(name, value): (&Bytes, &Option<Bytes>)| RawSetting {
        name: name.deref().into(),
        value: value.as_deref().unwrap_or_default().into(),
        is_set: i32::from(value.is_some()),
    };
    settings.into_iter().flatten().map(raw).collect()
}

#[repr(C)]
struct RawListing {
    begin: Items<u8>,
    end: Items<u8>,
    stages: Items<Stage>,
    count: i32,
    skipped: i32,
}

impl From<&Listing> for RawListing {
    fn from(listing: &Listing) -> Self {
        Self {
            begin: listing.begin.deref().into(),
            end: listing.end.deref().into(),
            stages: Items::from(&listing.stages[..]),
            count: listing.count,
            skipped: listing.skipped,
        }
    }
}

#[derive(Clone, Copy)]
#[repr(i32)]
enum ClusterDeed {
    Create,
    Decommission,
    Register,
    Remove,
    Restore,
    Configure,
}

#[repr(C)]
struct RawCluster {
    name: Items<u8>,
    connection: Items<u8>,
    prefix: i64,
    groups: i32,
    has_groups: i32,
    has_connection: i32,
    deed: ClusterDeed,
    kind: ClusterKind,
    force: metaclusters::Force,
    authority: Authority,
    rehearsal: Rehearsal,
    joining: metaclusters::Force,
    reuse: metaclusters::Force,
}

impl RawCluster {
    fn about(deed: ClusterDeed, name: &[u8]) -> Self {
        Self {
            name: name.into(),
            connection: b""[..].into(),
            prefix: 0,
            groups: 0,
            has_groups: 0,
            has_connection: 0,
            deed,
            kind: ClusterKind::Standalone,
            force: metaclusters::Force::Never,
            authority: Authority::DataCluster,
            rehearsal: Rehearsal::Real,
            joining: metaclusters::Force::Never,
            reuse: metaclusters::Force::Never,
        }
    }

    fn with(self, settings: &ClusterSettings<'_>) -> Self {
        Self {
            connection: settings.connection.unwrap_or_default().into(),
            has_connection: i32::from(settings.connection.is_some()),
            groups: settings.groups.unwrap_or_default(),
            has_groups: i32::from(settings.groups.is_some()),
            ..self
        }
    }
}

#[repr(C)]
struct RawTenant {
    name: Items<u8>,
    id: i64,
    cluster: ClusterKind,
    is_named: i32,
}

fn names(encoded: &[u8]) -> Result<Vec<Bytes>, Fault> {
    let mut reader = Reader::new(encoded);
    let count = reader.i32()?;
    let mut name = || reader.text().map(Bytes::copy_from_slice);
    (0..count).map(|_| name()).collect()
}

#[repr(C)]
struct RawBlobs<'a> {
    begin: Items<u8>,
    end: Items<u8>,
    version: Option<&'a i64>,
    deed: i32,
}

fn bounds(reader: &mut Reader<'_>) -> Result<KeyRange, Fault> {
    let [begin, end] = [reader.text()?, reader.text()?].map(Bytes::copy_from_slice);
    KeyRange::new(begin, end).map_err(Fault::genuine)
}

fn ranges(encoded: &[u8]) -> Result<Vec<KeyRange>, Fault> {
    let mut reader = Reader::new(encoded);
    let count = reader.i32()?;
    (0..count).map(|_| bounds(&mut reader)).collect()
}

fn granule(encoded: &[u8]) -> Result<Granule, Fault> {
    let mut reader = Reader::new(encoded);
    let id = Uid::read(&mut reader)?;
    let range = bounds(&mut reader)?;
    let version = Version(reader.u64()? as i64);
    let parents = reader.i32()?;
    let parents = (0..parents).map(|_| Ok(Version(reader.u64()? as i64)));
    let parents = parents.collect::<Result<_, Fault>>()?;
    let boundaries = reader.i32()?;
    let boundaries = (0..boundaries).map(|_| reader.text().map(Bytes::copy_from_slice));
    Ok(Granule {
        id,
        range,
        version,
        parents,
        boundaries: boundaries.collect::<Result<_, _>>()?,
    })
}

struct Followed {
    feed: *mut RawFeed,
    raw: RawConsoleDesk,
}

impl Drop for Followed {
    fn drop(&mut self) {
        (self.raw.leave_feed)(self.feed);
    }
}

#[derive(Clone)]
struct FlowFeed(Rc<Followed>);

impl Feed for FlowFeed {
    fn next(&self) -> Operation<Bytes> {
        fetched((self.0.raw.feed_changes)(self.0.feed))
            .map_ok(Bytes::from)
            .boxed_local()
    }

    fn reaches(&self, version: Version) -> Operation<()> {
        finished((self.0.raw.feed_reaches)(self.0.feed, version.0))
    }
}

#[repr(C)]
struct RawHeld {
    listing: Items<u8>,
    begin: Items<u8>,
    end: Items<u8>,
    version: i64,
}

fn text(reader: &mut Reader<'_>) -> Result<String, Fault> {
    let text = reader.text()?;
    Ok(String::from_utf8_lossy(text).into_owned())
}

fn stores(reader: &mut Reader<'_>) -> Result<Vec<Store>, Fault> {
    let count = reader.i32()?;
    let mut store = || {
        Ok(Store {
            listing: Bytes::copy_from_slice(reader.text()?),
            address: text(reader)?,
            locality: text(reader)?,
        })
    };
    (0..count).map(|_| store()).collect()
}

fn shards(encoded: &[u8]) -> Result<Vec<Shard>, Fault> {
    let mut reader = Reader::new(encoded);
    let count = reader.i32()?;
    let mut shard = || {
        Ok(Shard {
            range: bounds(&mut reader)?,
            stores: stores(&mut reader)?,
        })
    };
    (0..count).map(|_| shard()).collect()
}

fn held_rows(encoded: &[u8]) -> Result<Rows, Fault> {
    let mut reader = Reader::new(encoded);
    let (left, count) = (reader.i32()?, reader.i32()?);
    let mut row = || {
        let [key, value] = [reader.text()?, reader.text()?].map(Bytes::copy_from_slice);
        Ok(Row { key, value })
    };
    let rows = (0..count).map(|_| row()).collect::<Result<_, Fault>>()?;
    Ok(match left {
        0 => Rows::Complete(rows),
        _ => Rows::Limited(rows),
    })
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawConsoleDesk {
    console: *mut RawConsole,
    say: Write,
    complain: Write,
    flush: extern "C-unwind" fn(),
    begin: extern "C-unwind" fn(*mut RawConsole, Place) -> *mut RawTransaction,
    enter_tenant: StartWith,
    leave_tenant: extern "C-unwind" fn(*mut RawConsole),
    read_line: StartWith,
    remember: extern "C-unwind" fn(*mut RawConsole, Items<u8>),
    interrupted: extern "C-unwind" fn() -> *mut RawOperation,
    connected: Start,
    status: Start,
    versions: extern "C-unwind" fn() -> Versions,
    letters: extern "C-unwind" fn(i32) -> *mut c_void,
    reboot: extern "C-unwind" fn(*mut RawConsole, Items<u8>, Examination, i32) -> *mut RawOperation,
    snapshot: extern "C-unwind" fn(*mut RawConsole, Items<u8>, Items<u8>) -> *mut RawOperation,
    recover_into: StartWith,
    advance: extern "C-unwind" fn(*mut RawConsole, i64) -> *mut RawOperation,
    sampling: Start,
    second_address: Decode,
    partner: Decode,
    canonical: Decode,
    schema: extern "C-unwind" fn() -> Outcome,
    store_address: Decode,
    stable_address: Decode,
    hot_ranges: extern "C-unwind" fn(*mut RawConsole, RawHeat) -> *mut RawOperation,
    registration: extern "C-unwind" fn(Items<u8>) -> *mut RawOperation,
    check_connection: extern "C-unwind" fn(Items<u8>) -> Outcome,
    order_cluster: extern "C-unwind" fn(*mut RawConsole, RawCluster) -> *mut RawOperation,
    configure_cluster: extern "C-unwind" fn(*mut RawTransaction, RawCluster) -> *mut RawOperation,
    list_clusters: extern "C-unwind" fn(*mut RawConsole, RawListing) -> *mut RawOperation,
    cluster: extern "C-unwind" fn(*mut RawConsole, Items<u8>) -> *mut RawOperation,
    metacluster_capacity: extern "C-unwind" fn(*mut RawTransaction) -> *mut RawOperation,
    order_tenant: extern "C-unwind" fn(*mut RawConsole, RawTenancy) -> *mut RawOperation,
    list_tenants: extern "C-unwind" fn(*mut RawConsole, RawListing) -> *mut RawOperation,
    tenant: extern "C-unwind" fn(*mut RawTransaction, RawTenant) -> *mut RawOperation,
    lock_tenant: extern "C-unwind" fn(*mut RawTransaction, RawTenancy) -> *mut RawOperation,
    tenant_groups:
        extern "C-unwind" fn(*mut RawTransaction, ClusterKind, RawListing) -> *mut RawOperation,
    tenant_group:
        extern "C-unwind" fn(*mut RawTransaction, ClusterKind, Items<u8>) -> *mut RawOperation,
    tenant_prefix: extern "C-unwind" fn(*mut RawConsole) -> Outcome,
    newest_version: Start,
    order_blobs: extern "C-unwind" fn(*mut RawConsole, RawBlobs<'_>) -> *mut RawOperation,
    purge: extern "C-unwind" fn(*mut RawConsole, RawBlobs<'_>) -> *mut RawOperation,
    purged: StartWith,
    verify_blobs: extern "C-unwind" fn(*mut RawConsole, RawBlobs<'_>) -> *mut RawOperation,
    granules:
        extern "C-unwind" fn(*mut RawTransaction, Items<u8>, Items<u8>, i32) -> *mut RawOperation,
    granule_key: extern "C-unwind" fn(Items<u8>, Items<u8>, i64) -> Outcome,
    granule: extern "C-unwind" fn(Items<u8>, Items<u8>) -> Outcome,
    feed_range: Decode,
    change_feed: extern "C-unwind" fn(
        *mut RawConsole,
        Items<u8>,
        Change,
        Items<u8>,
        Items<u8>,
    ) -> *mut RawOperation,
    pop_feed: extern "C-unwind" fn(*mut RawConsole, Items<u8>, i64) -> *mut RawOperation,
    follow_feed: extern "C-unwind" fn(*mut RawConsole, Items<u8>, i64, i64) -> *mut RawFeed,
    feed_changes: extern "C-unwind" fn(*mut RawFeed) -> *mut RawOperation,
    feed_reaches: extern "C-unwind" fn(*mut RawFeed, i64) -> *mut RawOperation,
    leave_feed: extern "C-unwind" fn(*mut RawFeed),
    store_id: Decode,
    audit: extern "C-unwind" fn(*mut RawConsole, RawAudit) -> *mut RawOperation,
    audit_record: Decode,
    shards: extern "C-unwind" fn(*mut RawConsole, Items<u8>, Items<u8>) -> *mut RawOperation,
    holders: extern "C-unwind" fn(*mut RawConsole, Items<u8>, i64) -> *mut RawOperation,
    held: extern "C-unwind" fn(RawHeld) -> *mut RawOperation,
    held_rows: extern "C-unwind" fn(RawHeld) -> *mut RawOperation,
    scan: extern "C-unwind" fn(Items<u8>, *mut RawScan) -> Outcome,
    scan_record: extern "C-unwind" fn(Items<u8>, RawScan) -> Outcome,
}

#[derive(Clone)]
struct FlowDesk {
    host: FlowOffice,
    raw: RawConsoleDesk,
}

impl Desk for FlowDesk {
    type Host = FlowOffice;
    type Transaction = FlowTransaction;
    type Feed = FlowFeed;

    fn host(&self) -> &FlowOffice {
        &self.host
    }

    fn begin(&self, place: Place) -> FlowTransaction {
        FlowTransaction::received((self.raw.begin)(self.raw.console, place))
    }

    fn enter_tenant(&self, name: &[u8]) -> Operation<Presence> {
        started((self.raw.enter_tenant)(self.raw.console, name.into()))
            .map_ok(|found| match found {
                0 => Presence::Missing,
                _ => Presence::Known,
            })
            .boxed_local()
    }

    fn leave_tenant(&self) {
        (self.raw.leave_tenant)(self.raw.console);
    }

    fn say(&self, text: &[u8]) {
        (self.raw.say)(text.into());
    }

    fn complain(&self, text: &[u8]) {
        (self.raw.complain)(text.into());
    }

    fn flush(&self) {
        (self.raw.flush)();
    }

    fn reason(&self, fault: Fault) -> String {
        explained(fault)
    }

    fn read_line(&self, prompt: &str) -> Operation<Option<Bytes>> {
        sought((self.raw.read_line)(
            self.raw.console,
            prompt.as_bytes().into(),
        ))
        .map_ok(|line| line.map(Bytes::from))
        .boxed_local()
    }

    fn remember(&self, line: &[u8]) {
        (self.raw.remember)(self.raw.console, line.into());
    }

    fn interrupted(&self) -> Operation<()> {
        finished((self.raw.interrupted)())
    }

    fn connected(&self) -> Operation<()> {
        finished((self.raw.connected)(self.raw.console))
    }

    fn status(&self) -> Operation<Option<Bytes>> {
        sought((self.raw.status)(self.raw.console))
            .map_ok(|stored| stored.map(Bytes::from))
            .boxed_local()
    }

    fn versions(&self) -> Versions {
        (self.raw.versions)()
    }

    fn unique_id(&self) -> Uid {
        unsafe { crustacean_unique_id() }
    }

    fn letters(&self, count: usize) -> String {
        lossy((self.raw.letters)(count as i32))
    }

    fn reboot(&self, addresses: &[u8], reboot: Reboot) -> Operation<u64> {
        let Reboot {
            examination,
            seconds,
        } = reboot;
        let addresses = addresses.into();
        started((self.raw.reboot)(
            self.raw.console,
            addresses,
            examination,
            seconds,
        ))
    }

    fn snapshot(&self, id: &str, command: &[u8]) -> Operation<()> {
        let id = id.as_bytes().into();
        finished((self.raw.snapshot)(self.raw.console, id, command.into()))
    }

    fn recover_into(&self, datacenter: &[u8]) -> Operation<()> {
        finished((self.raw.recover_into)(self.raw.console, datacenter.into()))
    }

    fn advance(&self, version: Version) -> Operation<()> {
        finished((self.raw.advance)(self.raw.console, version.0))
    }

    fn sampling(&self) -> Operation<Sampling> {
        fetched((self.raw.sampling)(self.raw.console))
            .map(|sampling| {
                let sampling = sampling?;
                let mut reader = Reader::new(&sampling);
                Ok(Sampling {
                    rate: f64::from_bits(reader.u64()?),
                    size: reader.u64()? as i64,
                })
            })
            .boxed_local()
    }

    fn second_address(&self, worker: &[u8]) -> Result<Option<Bytes>, Fault> {
        text_of((self.raw.second_address)(worker.into()))
    }

    fn partner(&self, listing: &[u8]) -> Result<Option<Uid>, Fault> {
        let partner = text_of((self.raw.partner)(listing.into()))?;
        let read = |partner: Bytes| Uid::read(&mut Reader::new(&partner));
        partner.map(read).transpose()
    }

    fn store_address(&self, listing: &[u8]) -> Result<Bytes, Fault> {
        text_of((self.raw.store_address)(listing.into())).map(Option::unwrap_or_default)
    }

    fn stable_address(&self, listing: &[u8]) -> Result<Bytes, Fault> {
        text_of((self.raw.stable_address)(listing.into())).map(Option::unwrap_or_default)
    }

    fn hot_ranges(
        &self,
        listing: &[u8],
        measure: Measure,
        range: &KeyRange,
        count: i32,
    ) -> Operation<Vec<HotRange>> {
        let heat = RawHeat {
            listing: listing.into(),
            begin: range.begin().deref().into(),
            end: range.end().deref().into(),
            measure,
            count,
        };
        fetched((self.raw.hot_ranges)(self.raw.console, heat))
            .map(|found| hot_ranges(&found?))
            .boxed_local()
    }

    fn registration(&self, stored: &[u8]) -> Operation<Registration> {
        fetched((self.raw.registration)(stored.into()))
            .map(|encoded| {
                let encoded = encoded?;
                let mut reader = Reader::new(&encoded);
                let kind = match reader.i32()? {
                    0 => ClusterKind::Standalone,
                    1 => ClusterKind::Management,
                    _ => ClusterKind::Data,
                };
                Ok(Registration {
                    kind,
                    metacluster: Bytes::copy_from_slice(reader.text()?),
                    cluster: Bytes::copy_from_slice(reader.text()?),
                })
            })
            .boxed_local()
    }

    fn check_connection(&self, text: &[u8]) -> Result<(), Fault> {
        (self.raw.check_connection)(text.into()).finished()
    }

    fn create_metacluster(&self, name: &[u8], prefix: i64) -> Operation<Option<Bytes>> {
        let wanted = RawCluster {
            prefix,
            ..RawCluster::about(ClusterDeed::Create, name)
        };
        fetched((self.raw.order_cluster)(self.raw.console, wanted))
            .map(|encoded| {
                let encoded = encoded?;
                let mut reader = Reader::new(&encoded);
                let is_refused = reader.i32()? != 0;
                let complaint = Bytes::copy_from_slice(reader.text()?);
                Ok(is_refused.then_some(complaint))
            })
            .boxed_local()
    }

    fn decommission_metacluster(&self) -> Operation<()> {
        let wanted = RawCluster::about(ClusterDeed::Decommission, b"");
        fetched((self.raw.order_cluster)(self.raw.console, wanted))
            .map_ok(drop)
            .boxed_local()
    }

    fn register_cluster(&self, name: &[u8], settings: &ClusterSettings<'_>) -> Operation<()> {
        let wanted = RawCluster::about(ClusterDeed::Register, name).with(settings);
        fetched((self.raw.order_cluster)(self.raw.console, wanted))
            .map_ok(drop)
            .boxed_local()
    }

    fn remove_cluster(
        &self,
        name: &[u8],
        kind: ClusterKind,
        force: metaclusters::Force,
    ) -> Operation<Reach> {
        let wanted = RawCluster {
            kind,
            force,
            ..RawCluster::about(ClusterDeed::Remove, name)
        };
        fetched((self.raw.order_cluster)(self.raw.console, wanted))
            .map(|encoded| match Reader::new(&encoded?).i32()? {
                0 => Ok(Reach::ManagementOnly),
                _ => Ok(Reach::Everywhere),
            })
            .boxed_local()
    }

    fn restore_cluster(&self, restoration: &Restoration<'_>) -> Operation<Restored> {
        let settings = ClusterSettings {
            connection: Some(restoration.connection),
            groups: None,
        };
        let wanted = RawCluster {
            authority: restoration.authority,
            rehearsal: restoration.rehearsal,
            joining: restoration.joining,
            reuse: restoration.reuse,
            ..RawCluster::about(ClusterDeed::Restore, restoration.name).with(&settings)
        };
        fetched((self.raw.order_cluster)(self.raw.console, wanted))
            .map(|encoded| {
                let encoded = encoded?;
                let outcome = match Reader::new(&encoded).i32()? {
                    0 => Ok(()),
                    code => Err(Fault::genuine(ErrorCode(code))),
                };
                let messages = names(&encoded[size_of::<i32>()..])?;
                Ok(Restored { outcome, messages })
            })
            .boxed_local()
    }

    fn configure_cluster(
        &self,
        transaction: &FlowTransaction,
        name: &[u8],
        settings: &ClusterSettings<'_>,
    ) -> Operation<()> {
        let wanted = RawCluster::about(ClusterDeed::Configure, name).with(settings);
        finished((self.raw.configure_cluster)(transaction.raw(), wanted))
    }

    fn list_clusters(&self, begin: &[u8], end: &[u8], limit: i32) -> Operation<Vec<Bytes>> {
        let wanted = RawListing {
            begin: begin.into(),
            end: end.into(),
            stages: Items::NONE,
            count: limit,
            skipped: 0,
        };
        fetched((self.raw.list_clusters)(self.raw.console, wanted))
            .map(|found| names(&found?))
            .boxed_local()
    }

    fn cluster(&self, name: &[u8]) -> Operation<Bytes> {
        fetched((self.raw.cluster)(self.raw.console, name.into()))
            .map_ok(Bytes::from)
            .boxed_local()
    }

    fn metacluster_capacity(&self, transaction: &FlowTransaction) -> Operation<Capacity> {
        fetched((self.raw.metacluster_capacity)(transaction.raw()))
            .map(|encoded| {
                let encoded = encoded?;
                let mut reader = Reader::new(&encoded);
                Ok(Capacity {
                    clusters: reader.i32()?,
                    groups: reader.i32()?,
                    allocated: reader.i32()?,
                })
            })
            .boxed_local()
    }

    fn order_tenant(&self, order: &TenantOrder<'_>) -> Operation<()> {
        let settings = raw_settings(order);
        let settings = Items::from(&settings[..]);
        let raw = match *order {
            TenantOrder::Create { name, .. } => RawTenancy {
                settings,
                ..RawTenancy::about(RawDeed::Create, name)
            },
            TenantOrder::Delete { name } => RawTenancy::about(RawDeed::Delete, name),
            TenantOrder::DeleteId(tenant) => RawTenancy {
                tenant,
                ..RawTenancy::about(RawDeed::DeleteById, b"")
            },
            TenantOrder::Configure { name, room, .. } => RawTenancy {
                settings,
                detail: room as i32,
                ..RawTenancy::about(RawDeed::Configure, name)
            },
            TenantOrder::Rename { name, new } => RawTenancy {
                replacement: new.into(),
                ..RawTenancy::about(RawDeed::Rename, name)
            },
            TenantOrder::Lock { name, access, id } => RawTenancy {
                lock: id,
                detail: access as i32,
                ..RawTenancy::about(RawDeed::Lock, name)
            },
        };
        finished((self.raw.order_tenant)(self.raw.console, raw))
    }

    fn list_tenants(&self, listing: &Listing) -> Operation<Vec<Bytes>> {
        fetched((self.raw.list_tenants)(self.raw.console, listing.into()))
            .map(|found| names(&found?))
            .boxed_local()
    }

    fn tenant(
        &self,
        transaction: &FlowTransaction,
        cluster: ClusterKind,
        subject: Subject<'_>,
    ) -> Operation<Bytes> {
        let wanted = match subject {
            Subject::Name(name) => RawTenant {
                name: name.into(),
                id: 0,
                cluster,
                is_named: 1,
            },
            Subject::Id(id) => RawTenant {
                name: b""[..].into(),
                id,
                cluster,
                is_named: 0,
            },
        };
        fetched((self.raw.tenant)(transaction.raw(), wanted))
            .map_ok(Bytes::from)
            .boxed_local()
    }

    fn lock_tenant(
        &self,
        transaction: &FlowTransaction,
        tenant: i64,
        access: Access,
        id: Uid,
    ) -> Operation<()> {
        let wanted = RawTenancy {
            tenant,
            lock: id,
            detail: access as i32,
            ..RawTenancy::about(RawDeed::Lock, b"")
        };
        finished((self.raw.lock_tenant)(transaction.raw(), wanted))
    }

    fn tenant_groups(
        &self,
        transaction: &FlowTransaction,
        kind: ClusterKind,
        listing: &Listing,
    ) -> Operation<Vec<Bytes>> {
        fetched((self.raw.tenant_groups)(
            transaction.raw(),
            kind,
            listing.into(),
        ))
        .map(|found| names(&found?))
        .boxed_local()
    }

    fn tenant_group(
        &self,
        transaction: &FlowTransaction,
        kind: ClusterKind,
        name: &[u8],
    ) -> Operation<Option<Bytes>> {
        sought((self.raw.tenant_group)(
            transaction.raw(),
            kind,
            name.into(),
        ))
        .map_ok(|found| found.map(Bytes::from))
        .boxed_local()
    }

    fn tenant_prefix(&self) -> Result<Option<Bytes>, Fault> {
        text_of((self.raw.tenant_prefix)(self.raw.console))
    }

    fn newest_version(&self) -> Operation<Version> {
        started((self.raw.newest_version)(self.raw.console))
            .map_ok(|version| Version(version as i64))
            .boxed_local()
    }

    fn order_blobs(
        &self,
        deed: Deed,
        range: &KeyRange,
        version: Option<Version>,
    ) -> Operation<Verdict> {
        let wanted = RawBlobs {
            begin: range.begin().deref().into(),
            end: range.end().deref().into(),
            version: version.as_ref().map(|version| &version.0),
            deed: deed as i32,
        };
        started((self.raw.order_blobs)(self.raw.console, wanted))
            .map_ok(|done| match done {
                0 => Verdict::Failed,
                _ => Verdict::Done,
            })
            .boxed_local()
    }

    fn purge(&self, range: &KeyRange, version: Version, force: Force) -> Operation<Bytes> {
        let wanted = RawBlobs {
            begin: range.begin().deref().into(),
            end: range.end().deref().into(),
            version: Some(&version.0),
            deed: force as i32,
        };
        fetched((self.raw.purge)(self.raw.console, wanted))
            .map_ok(Bytes::from)
            .boxed_local()
    }

    fn purged(&self, purge: &[u8]) -> Operation<()> {
        finished((self.raw.purged)(self.raw.console, purge.into()))
    }

    fn verify_blobs(&self, range: &KeyRange, version: Option<Version>) -> Operation<Version> {
        let wanted = RawBlobs {
            begin: range.begin().deref().into(),
            end: range.end().deref().into(),
            version: version.as_ref().map(|version| &version.0),
            deed: 0,
        };
        started((self.raw.verify_blobs)(self.raw.console, wanted))
            .map_ok(|version| Version(version as i64))
            .boxed_local()
    }

    fn granules(
        &self,
        transaction: &FlowTransaction,
        range: &KeyRange,
        count: i32,
    ) -> Operation<Vec<KeyRange>> {
        let [begin, end] = [range.begin(), range.end()].map(|key| key.deref().into());
        fetched((self.raw.granules)(transaction.raw(), begin, end, count))
            .map(|found| ranges(&found?))
            .boxed_local()
    }

    fn granule_key(&self, range: &KeyRange, version: Version) -> Result<Bytes, Fault> {
        let [begin, end] = [range.begin(), range.end()].map(|key| key.deref().into());
        text_of((self.raw.granule_key)(begin, end, version.0)).map(Option::unwrap_or_default)
    }

    fn granule(&self, key: &[u8], value: &[u8]) -> Result<Granule, Fault> {
        let found = text_of((self.raw.granule)(key.into(), value.into()))?;
        granule(&found.unwrap_or_default())
    }

    fn feed_range(&self, stored: &[u8]) -> Result<KeyRange, Fault> {
        let range = text_of((self.raw.feed_range)(stored.into()))?;
        bounds(&mut Reader::new(&range.unwrap_or_default()))
    }

    fn change_feed(&self, id: &[u8], change: Change, range: &KeyRange) -> Operation<()> {
        let [begin, end] = [range.begin(), range.end()].map(|key| key.deref().into());
        let console = self.raw.console;
        finished((self.raw.change_feed)(
            console,
            id.into(),
            change,
            begin,
            end,
        ))
    }

    fn pop_feed(&self, id: &[u8], version: Version) -> Operation<()> {
        finished((self.raw.pop_feed)(self.raw.console, id.into(), version.0))
    }

    fn follow_feed(&self, id: &[u8], begin: Version, end: Version) -> FlowFeed {
        let feed = (self.raw.follow_feed)(self.raw.console, id.into(), begin.0, end.0);
        FlowFeed(Rc::new(Followed {
            feed,
            raw: self.raw,
        }))
    }

    fn store_id(&self, listing: &[u8]) -> Result<Uid, Fault> {
        let id = text_of((self.raw.store_id)(listing.into()))?;
        Uid::read(&mut Reader::new(&id.unwrap_or_default()))
    }

    fn audit(&self, order: &AuditOrder) -> Operation<Uid> {
        let raw = match order {
            AuditOrder::Start(kind, range, engine) => RawAudit {
                begin: range.begin().deref().into(),
                end: range.end().deref().into(),
                cancelled: Uid::default(),
                kind: *kind,
                engine: *engine,
            },
            AuditOrder::Cancel(kind, id) => RawAudit {
                begin: b""[..].into(),
                end: b""[..].into(),
                cancelled: *id,
                kind: *kind,
                engine: 0,
            },
        };
        fetched((self.raw.audit)(self.raw.console, raw))
            .map(|id| Uid::read(&mut Reader::new(&id?)))
            .boxed_local()
    }

    fn audit_record(&self, stored: &[u8]) -> Result<AuditRecord, Fault> {
        let record = text_of((self.raw.audit_record)(stored.into()))?;
        audit_record(&record.unwrap_or_default())
    }

    fn shards(&self, range: &KeyRange) -> Operation<Option<Vec<Shard>>> {
        let [begin, end] = [range.begin(), range.end()].map(|key| key.deref().into());
        sought((self.raw.shards)(self.raw.console, begin, end))
            .map(|found| found?.as_deref().map(shards).transpose())
            .boxed_local()
    }

    fn holders(&self, key: &[u8], version: Version) -> Operation<Option<Vec<Store>>> {
        sought((self.raw.holders)(self.raw.console, key.into(), version.0))
            .map(|found| {
                let found = found?;
                let read = |found: &[u8]| stores(&mut Reader::new(found));
                found.as_deref().map(read).transpose()
            })
            .boxed_local()
    }

    fn held(&self, store: &Store, key: &[u8], version: Version) -> Operation<Option<Bytes>> {
        let wanted = RawHeld {
            listing: store.listing.deref().into(),
            begin: key.into(),
            end: key.into(),
            version: version.0,
        };
        sought((self.raw.held)(wanted))
            .map_ok(|value| value.map(Bytes::from))
            .boxed_local()
    }

    fn held_rows(&self, store: &Store, range: &KeyRange, version: Version) -> Operation<Rows> {
        let wanted = RawHeld {
            listing: store.listing.deref().into(),
            begin: range.begin().deref().into(),
            end: range.end().deref().into(),
            version: version.0,
        };
        fetched((self.raw.held_rows)(wanted))
            .map(|found| held_rows(&found?))
            .boxed_local()
    }

    fn scan(&self, stored: &[u8]) -> Result<Scan, Fault> {
        let mut raw = RawScan {
            ceiling: 0,
            interval: 0,
            enabled: 0,
            restart: 0,
        };
        (self.raw.scan)(stored.into(), &raw mut raw).finished()?;
        Ok(Scan {
            enabled: raw.enabled != 0,
            restart: raw.restart != 0,
            ceiling: raw.ceiling,
            interval: raw.interval,
        })
    }

    fn scan_record(&self, stored: &[u8], scan: Scan) -> Result<Bytes, Fault> {
        let raw = RawScan {
            ceiling: scan.ceiling,
            interval: scan.interval,
            enabled: i32::from(scan.enabled),
            restart: i32::from(scan.restart),
        };
        text_of((self.raw.scan_record)(stored.into(), raw)).map(Option::unwrap_or_default)
    }

    fn schema(&self) -> Result<Bytes, Fault> {
        text_of((self.raw.schema)()).map(Option::unwrap_or_default)
    }

    fn canonical(&self, place: &[u8]) -> Result<Bytes, Fault> {
        text_of((self.raw.canonical)(place.into())).map(Option::unwrap_or_default)
    }
}

unsafe fn owned(text: &Items<u8>) -> String {
    String::from_utf8_lossy(unsafe { text.as_slice() }).into_owned()
}

impl RawConsoleRelease {
    fn title(&self) -> String {
        let (package, version) = unsafe { (owned(&self.package), owned(&self.version)) };
        format!("FoundationDB CLI {package} (v{version})\n")
    }

    fn details(&self) -> String {
        let source = unsafe { owned(&self.source) };
        let title = self.title();
        format!(
            "{title}source version {source}\nprotocol {:x}\n",
            self.protocol
        )
    }

    fn usage(&self, name: &str) -> String {
        Manual::usage(&self.title(), name, &unsafe { owned(&self.cluster_file) })
    }
}

fn show_saved(say: Write, path: &[u8]) -> i32 {
    let (text, code) = match status::saved(&OFFICE, path) {
        Saved::Shown(text) => (text, 0),
        Saved::Unreadable(mismatch) => {
            let text = format!("Exception printing status: {mismatch}\n");
            (text.into_bytes(), 1)
        }
        Saved::Missing(fault) => {
            let reason = explained(fault);
            let text = format!("Error printing status: {} {reason}\n", fault.code.0);
            (text.into_bytes(), 2)
        }
    };
    say(text[..].into());
    code
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_console_receive(
    words: Items<Items<u8>>,
    release: RawConsoleRelease,
    say: Write,
    complain: Write,
    status: *mut i32,
) -> *mut Settings {
    let words = unsafe { words.as_slice() }.iter();
    let mut words = words.map(|word| unsafe { owned(word) });
    let name = words.next().unwrap_or_default();
    let tell = |write: Write, text: &str, code: i32| {
        write(text.as_bytes().into());
        code
    };
    let refused = |stop| match stop {
        Stop::Misused => tell(say, &release.usage(&name), 1),
        Stop::Refused(complaint) => tell(complain, &complaint, 1),
        Stop::Help => tell(say, &release.usage(&name), 0),
        Stop::Version => tell(say, &release.details(), 0),
        Stop::BuildFlags => tell(say, &unsafe { owned(&release.build) }, 0),
        Stop::ShowStatus(path) => show_saved(say, path.as_bytes()),
    };
    match Settings::read(words, |warning| complain(warning.as_bytes().into())) {
        Ok(settings) => Box::into_raw(Box::new(settings)),
        Err(stop) => {
            unsafe { status.write(refused(stop)) };
            std::ptr::null_mut()
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_console_limits(settings: *const Settings) -> RawLimits {
    let settings = unsafe { &*settings };
    RawLimits {
        memory: settings.memory,
        api_version: settings.api_version,
        timeout: settings.timeout,
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_console_equip(
    settings: *const Settings,
    outfit: *mut c_void,
    equip: Equip,
) {
    let settings = unsafe { &*settings };
    let given = settings.given().iter();
    given
        .filter(|given| given.choice != Choice::Knob)
        .for_each(|given| {
            let text = given.text.as_bytes().into();
            equip(outfit, given.choice, Items::NONE, text);
        });
    settings.knobs.iter().for_each(|knob| {
        let (name, value) = (knob.name.as_bytes(), knob.value.as_bytes());
        equip(outfit, Choice::Knob, name.into(), value.into());
    });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_console_run(
    settings: *mut Settings,
    desk: RawConsoleDesk,
    completion: RawCompletion,
) -> u64 {
    let settings = unsafe { Box::from_raw(settings) };
    let commands = settings.text(Choice::Commands);
    let source = match (commands, settings.has(Choice::WithoutStatus)) {
        (Some(commands), _) => Source::Given(Bytes::copy_from_slice(commands.as_bytes())),
        (None, true) => Source::Prompt(Greeting::WithoutStatus),
        (None, false) => Source::Prompt(Greeting::WithStatus),
    };
    let desk = FlowDesk {
        host: OFFICE,
        raw: desk,
    };
    completion.run(async move {
        let verdict = Shell::new(desk).run(source).await?;
        Ok(u64::from(verdict == Verdict::Failed))
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_console_complete(
    text: Items<u8>,
    list: *mut c_void,
    add: Receive,
) {
    let text = unsafe { text.as_slice() };
    completions(&Manual::default(), &Catalogue::default(), text)
        .iter()
        .for_each(|completion| add(list, completion[..].into()));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_console_hint(
    text: Items<u8>,
    shown: *mut c_void,
    show: Receive,
) {
    hint(&Manual::default(), unsafe { text.as_slice() })
        .iter()
        .for_each(|hint| show(shown, hint.as_bytes().into()));
}
