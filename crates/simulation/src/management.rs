use std::{collections::BTreeSet, ffi::c_void, ptr::NonNull};

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Privilege, persevere},
    uid::Uid,
};
use crustacean_core::{
    address::{Address, Contact},
    version::Version,
};
use crustacean_exported::exported;
use crustacean_management::{
    automatic::Plan,
    change::{
        Blueprint, Caution, Engine, Migration, Region, Revision, Spread, Tuning, change, tune,
    },
    compatibility::{Encryption, Tenancy},
    exclusion::{
        self, Exclusion, Order, Patience, Route, Subject, Verdict, all_localities, all_servers,
        await_exclusion, exclude, exclude_everywhere,
    },
    feed::{self, Change},
    idempotency::{self, Notary, Stamp, Status},
    lock,
    maintenance::{self, Manner, Scope},
    mode::{self, Clerk, ProxyLimits, Settings},
    office::{Limits, Office},
    ranges::{self, Planner},
    replication::{Layout, Surveyor, await_replication},
    staff::{self, Class, Staff, Worker},
    steward::{Audit, Presence, Steward, force_recovery},
    survey::Usual,
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Hosted, Operation},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    database::{FlowDatabase, FlowTransaction, RawDatabase, RawTransaction},
    flow::{self, Delivery, Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::{Collector, Items, Span, decoded, flagged},
    warden::{RawAddress, RawContact},
};

pub type RawWorker = c_void;
type RawResult = c_void;
type RawSteward = c_void;

#[repr(C)]
struct RawLimits {
    rows: usize,
    versions_per_second: f64,
}

#[repr(C)]
struct RawProxyLimits {
    usual_grv: i32,
    usual_commit: i32,
    most_grv: i32,
    commit_per_grv: i32,
}

#[repr(C)]
pub struct RawSetting {
    key: Items<u8>,
    value: Items<u8>,
}

#[derive(Default)]
#[repr(C)]
struct RawSizes {
    usable_regions: i32,
    team_size: i32,
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawClass {
    kind: i16,
    source: i16,
}

#[repr(C)]
pub struct RawAssignment {
    address: RawAddress,
    class: RawClass,
}

impl RawAssignment {
    pub fn new(address: Address, Class { kind, source }: Class) -> Self {
        Self {
            address: address.into(),
            class: RawClass { kind, source },
        }
    }
}

#[repr(C)]
pub struct RawTuning {
    assignments: Items<RawAssignment>,
    replication: Items<u8>,
    logs: Plan,
    commit_proxies: Plan,
    grv_proxies: Plan,
    resolvers: Plan,
}

impl RawTuning {
    unsafe fn open(&self) -> Tuning {
        let assignments = unsafe { self.assignments.as_slice() }.iter();
        let replication = unsafe { self.replication.to_bytes() };
        Tuning {
            classes: assignments
                .map(|RawAssignment { address, class }| ((*address).into(), (*class).into()))
                .collect(),
            replication: Some(replication).filter(|replication| !replication.is_empty()),
            logs: self.logs,
            commit_proxies: self.commit_proxies,
            grv_proxies: self.grv_proxies,
            resolvers: self.resolvers,
        }
    }
}

#[repr(C)]
struct RawRegion {
    datacenter: Items<u8>,
    priority: i32,
    satellite_logs: i32,
    satellites: Items<Items<u8>>,
}

impl RawRegion {
    unsafe fn open(&self) -> Region {
        Region {
            datacenter: unsafe { self.datacenter.to_bytes() },
            priority: self.priority,
            satellite_logs: self.satellite_logs,
            satellites: unsafe { self.satellites.to_keys() },
        }
    }
}

#[repr(C)]
struct RawBlueprint {
    regions: Items<RawRegion>,
    usable_regions: i32,
    replicas: i32,
    log_spread: Spread,
    engine: i32,
    migration: i32,
    wiggle_speed: i32,
    tenancy: i32,
}

impl From<&RawBlueprint> for Blueprint {
    fn from(raw: &RawBlueprint) -> Self {
        let regions = unsafe { raw.regions.as_slice() }.iter();
        Self {
            regions: regions.map(|region| unsafe { region.open() }).collect(),
            usable_regions: raw.usable_regions,
            replicas: raw.replicas,
            log_spread: raw.log_spread,
            engine: Engine(raw.engine),
            migration: Migration(raw.migration),
            wiggle_speed: raw.wiggle_speed,
            tenancy: Tenancy::from_code(raw.tenancy),
        }
    }
}

#[repr(C)]
pub struct RawOrder {
    servers: Items<RawAddress>,
    localities: Items<Items<u8>>,
    subject: i32,
    verdict: Verdict,
}

unsafe extern "C-unwind" {
    fn crustacean_management_limits() -> RawLimits;
    fn crustacean_management_proxy_limits() -> RawProxyLimits;
    fn crustacean_management_unique_id() -> Uid;
    fn crustacean_management_announce(message: Items<u8>);
    fn crustacean_management_forget_feed(id: Items<u8>);
    fn crustacean_management_contact(listing: Items<u8>, contact: Collector<&RawContact>) -> i32;
    fn crustacean_management_logs(listing: Items<u8>, logs: Collector<RawAddress>) -> i32;
    fn crustacean_management_regions(description: Items<u8>, value: Collector<Items<u8>>) -> i32;
    fn crustacean_management_filters(filter: Items<u8>) -> i32;
    fn crustacean_management_layout(
        rows: Items<RawSetting>,
        sizes: &mut RawSizes,
        datacenters: Collector<Items<u8>>,
    ) -> i32;
    fn crustacean_management_revision(
        rows: Items<RawSetting>,
        changes: Items<RawSetting>,
        blueprints: Collector<&RawBlueprint>,
    ) -> i32;
    fn crustacean_management_usual() -> Usual;
    fn crustacean_management_expired(
        stored: Items<u8>,
        version: *mut i64,
        time: *mut i64,
    ) -> Outcome;
    fn crustacean_management_expired_record(version: i64, time: i64) -> Outcome;
    fn crustacean_management_range_settings(
        stored: Items<u8>,
        settings: *mut RawRangeSettings,
    ) -> Outcome;
    fn crustacean_management_range_settings_record(settings: RawRangeSettings) -> Outcome;
    fn crustacean_management_attribute(listing: Items<u8>, name: Items<u8>) -> Outcome;
    fn crustacean_management_restarted_wiggle(stored: Items<u8>) -> Outcome;
    fn crustacean_management_worker_stores(worker: *mut RawWorker) -> i32;
    fn crustacean_management_worker(listing: Items<u8>) -> Outcome;
    fn crustacean_management_worker_copy(worker: *mut RawWorker) -> *mut RawWorker;
    fn crustacean_management_worker_drop(worker: *mut RawWorker);
    fn crustacean_management_worker_address(worker: *mut RawWorker) -> RawAddress;
    fn crustacean_management_worker_attribute(worker: *mut RawWorker, name: Items<u8>)
    -> Items<u8>;
    fn crustacean_management_worker_class(worker: *mut RawWorker) -> RawClass;
    fn crustacean_management_worker_appoint(worker: *mut RawWorker, class: RawClass);
    fn crustacean_steward_dismiss(steward: *mut RawSteward);
    fn crustacean_steward_is_known(steward: *mut RawSteward) -> i32;
    fn crustacean_steward_changed(steward: *mut RawSteward) -> *mut RawOperation;
    fn crustacean_steward_recover(steward: *mut RawSteward) -> *mut RawOperation;
    fn crustacean_steward_audit(steward: *mut RawSteward) -> *mut RawOperation;
    fn crustacean_steward_take_audit(found: *mut RawResult) -> Uid;
    fn crustacean_steward_keep_audit(id: Uid) -> *mut RawResult;
    fn crustacean_management_keep_workers(workers: Items<*mut RawWorker>) -> *mut RawResult;
    fn crustacean_management_keep_exclusions(servers: Items<RawAddress>) -> *mut RawResult;
    fn crustacean_management_keep_addresses(servers: Items<RawAddress>) -> *mut RawResult;
    fn crustacean_management_keep_names(names: Items<Items<u8>>) -> *mut RawResult;
}

#[derive(Clone)]
pub struct FlowOffice {
    host: FlowHost,
}

pub const OFFICE: FlowOffice = FlowOffice {
    host: FlowHost { id: [0; 2] },
};

impl Hosted for FlowOffice {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }
}

impl Office for FlowOffice {
    type Transaction = FlowTransaction;

    fn limits(&self) -> Limits {
        let limits = unsafe { crustacean_management_limits() };
        Limits {
            rows: limits.rows,
            versions_per_second: limits.versions_per_second,
        }
    }
    fn unique_id(&self) -> Uid {
        unsafe { crustacean_management_unique_id() }
    }
    fn follow(&self, transaction: &FlowTransaction, id: Uid) {
        transaction.trace(id).expect("a transaction can be traced");
    }
    fn announce(&self, message: &str) {
        unsafe { crustacean_management_announce(message.as_bytes().into()) };
    }
    fn forget_feed(&self, id: &[u8]) {
        unsafe { crustacean_management_forget_feed(id.into()) };
    }
    fn contact(&self, listing: &[u8]) -> Result<Contact, Fault> {
        let read = |contact| unsafe { crustacean_management_contact(listing.into(), contact) };
        let contacts: Vec<Contact> = decoded::<&RawContact, _>(read).map_err(Fault::genuine)?;
        contacts
            .into_iter()
            .next()
            .ok_or_else(|| Fault::violated("a listing names a server"))
    }
    fn logs(&self, listing: &[u8]) -> Result<Vec<Address>, Fault> {
        let read = |logs| unsafe { crustacean_management_logs(listing.into(), logs) };
        decoded::<RawAddress, _>(read).map_err(Fault::genuine)
    }
}

pub struct FlowWorker(NonNull<RawWorker>);

impl FlowWorker {
    pub unsafe fn copied(worker: *mut RawWorker) -> Self {
        let copy = unsafe { crustacean_management_worker_copy(worker) };
        Self(NonNull::new(copy).expect("a worker can be copied"))
    }

    pub fn raw(&self) -> *mut RawWorker {
        self.0.as_ptr()
    }
}

impl Clone for FlowWorker {
    fn clone(&self) -> Self {
        unsafe { Self::copied(self.raw()) }
    }
}

impl Drop for FlowWorker {
    fn drop(&mut self) {
        unsafe { crustacean_management_worker_drop(self.0.as_ptr()) };
    }
}

impl From<RawClass> for Class {
    fn from(RawClass { kind, source }: RawClass) -> Self {
        Self { kind, source }
    }
}

impl Worker for FlowWorker {
    fn address(&self) -> Address {
        unsafe { crustacean_management_worker_address(self.0.as_ptr()) }.into()
    }
    fn process(&self) -> Option<Bytes> {
        self.attribute(b"processid")
    }
    fn attribute(&self, name: &[u8]) -> Option<Bytes> {
        let value = unsafe { crustacean_management_worker_attribute(self.0.as_ptr(), name.into()) };
        (!value.as_ptr().is_null()).then(|| unsafe { value.to_bytes() })
    }
    fn class(&self) -> Class {
        unsafe { crustacean_management_worker_class(self.0.as_ptr()) }.into()
    }
    fn appoint(self, Class { kind, source }: Class) -> Self {
        let class = RawClass { kind, source };
        unsafe { crustacean_management_worker_appoint(self.0.as_ptr(), class) };
        self
    }
    fn suits_storage(&self) -> bool {
        let stores = unsafe { crustacean_management_worker_stores(self.0.as_ptr()) };
        flagged(stores, true, false)
    }
}

impl Staff for FlowOffice {
    type Worker = FlowWorker;

    fn worker(&self, listing: &[u8]) -> Result<FlowWorker, Fault> {
        let worker = unsafe { crustacean_management_worker(listing.into()) }.result()?;
        NonNull::new(worker as *mut RawWorker)
            .map(FlowWorker)
            .ok_or_else(|| Fault::violated("a listing names a worker"))
    }
}

fn raw_settings<'a>(settings: impl Iterator<Item = (&'a Bytes, &'a Bytes)>) -> Vec<RawSetting> {
    settings
        .map(|(key, value)| RawSetting {
            key: Items::from(key.as_ref()),
            value: Items::from(value.as_ref()),
        })
        .collect()
}

impl Notary for FlowOffice {
    fn expired(&self, stored: &[u8]) -> Result<Stamp, Fault> {
        let mut stamp = Stamp::default();
        let (version, time) = (&raw mut stamp.version.0, &raw mut stamp.time);
        unsafe { crustacean_management_expired(stored.into(), version, time) }.finished()?;
        Ok(stamp)
    }

    fn record(&self, expired: Stamp) -> Result<Bytes, Fault> {
        let Stamp { version, time } = expired;
        text_of(unsafe { crustacean_management_expired_record(version.0, time) })
            .map(Option::unwrap_or_default)
    }
}

#[derive(Clone, Copy, Default)]
#[repr(C)]
struct RawNumber {
    number: i32,
    is_given: i32,
}

#[derive(Clone, Copy, Default)]
#[repr(C)]
struct RawRangeSettings {
    replication: RawNumber,
    team: RawNumber,
}

impl From<RawNumber> for Option<i32> {
    fn from(raw: RawNumber) -> Self {
        (raw.is_given != 0).then_some(raw.number)
    }
}

impl From<Option<i32>> for RawNumber {
    fn from(number: Option<i32>) -> Self {
        Self {
            number: number.unwrap_or_default(),
            is_given: i32::from(number.is_some()),
        }
    }
}

impl Planner for FlowOffice {
    fn settings(&self, stored: &[u8]) -> Result<ranges::Settings, Fault> {
        let mut raw = RawRangeSettings::default();
        unsafe { crustacean_management_range_settings(stored.into(), &raw mut raw) }.finished()?;
        Ok(ranges::Settings {
            replication: raw.replication.into(),
            team: raw.team.into(),
        })
    }

    fn settings_record(&self, settings: ranges::Settings) -> Result<Bytes, Fault> {
        let raw = RawRangeSettings {
            replication: settings.replication.into(),
            team: settings.team.into(),
        };
        text_of(unsafe { crustacean_management_range_settings_record(raw) })
            .map(Option::unwrap_or_default)
    }
}

impl Surveyor for FlowOffice {
    fn revision(
        &self,
        configuration: &[(Bytes, Bytes)],
        changes: &Settings,
    ) -> Result<Option<Revision>, Fault> {
        let rows = raw_settings(configuration.iter().map(|(key, value)| (key, value)));
        let changes = raw_settings(changes.iter());
        let read = |blueprints| unsafe {
            crustacean_management_revision(
                Items::from(&rows[..]),
                Items::from(&changes[..]),
                blueprints,
            )
        };
        let blueprints: Vec<Blueprint> =
            decoded::<&RawBlueprint, _>(read).map_err(Fault::genuine)?;
        let mut blueprints = blueprints.into_iter();
        let (old, new) = (blueprints.next(), blueprints.next());
        Ok(old.zip(new).map(|(old, new)| Revision { old, new }))
    }

    fn usual(&self) -> Usual {
        unsafe { crustacean_management_usual() }
    }

    fn attribute(&self, listing: &[u8], name: &[u8]) -> Result<Option<Bytes>, Fault> {
        text_of(unsafe { crustacean_management_attribute(listing.into(), name.into()) })
    }

    fn restarted_wiggle(&self, stored: &[u8]) -> Result<Bytes, Fault> {
        let restarted = unsafe { crustacean_management_restarted_wiggle(stored.into()) };
        text_of(restarted)?.ok_or_else(|| Fault::violated("a wiggle has metrics"))
    }

    fn layout(&self, configuration: &[(Bytes, Bytes)]) -> Result<Layout, Fault> {
        let rows = raw_settings(configuration.iter().map(|(key, value)| (key, value)));
        let mut sizes = RawSizes::default();
        let read = |datacenters| unsafe {
            crustacean_management_layout(Items::from(&rows[..]), &mut sizes, datacenters)
        };
        let datacenters: Vec<Text> = decoded(read).map_err(Fault::genuine)?;
        Ok(Layout {
            datacenters: datacenters.into_iter().map(|Text(id)| id).collect(),
            usable_regions: sizes.usable_regions,
            team_size: sizes.team_size,
        })
    }
}

impl Clerk for FlowOffice {
    fn lock(&self) -> Bytes {
        self.unique_id().to_string().into()
    }
    fn proxy_limits(&self) -> ProxyLimits {
        let limits = unsafe { crustacean_management_proxy_limits() };
        ProxyLimits {
            usual_grv: limits.usual_grv,
            usual_commit: limits.usual_commit,
            most_grv: limits.most_grv,
            commit_per_grv: limits.commit_per_grv,
        }
    }
    fn exclusion(&self, address: &[u8]) -> Option<Bytes> {
        let exclusion = Exclusion::parse(self, address);
        exclusion
            .is_valid()
            .then(|| exclusion.key(Verdict::Excluded))
    }
    fn regions(&self, description: &[u8]) -> Result<Bytes, Fault> {
        let read = |value| unsafe { crustacean_management_regions(description.into(), value) };
        let values: Vec<Text> = decoded(read).map_err(Fault::genuine)?;
        values
            .into_iter()
            .map(|Text(value)| value)
            .next()
            .ok_or_else(|| Fault::violated("regions have a value"))
    }
    fn filters_localities(&self, filter: &[u8]) -> bool {
        flagged(
            unsafe { crustacean_management_filters(filter.into()) },
            true,
            false,
        )
    }
    fn announce(&self, message: &[u8]) {
        unsafe { crustacean_management_announce(message.into()) };
    }
    fn report(&self, event: Event) {
        Host::report(self, event);
    }
}

pub fn text_of(text: Outcome) -> Result<Option<Bytes>, Fault> {
    let text = text.result()?;
    Ok((text != 0).then(|| Bytes::from(flow::Text::received(text as *mut c_void).to_vec())))
}

pub struct Text(pub Bytes);

impl From<Items<u8>> for Text {
    fn from(text: Items<u8>) -> Self {
        Self(unsafe { text.to_bytes() })
    }
}

struct Workers(Vec<FlowWorker>);

impl Delivery for Workers {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        let workers = self.0.iter().map(|worker| worker.0.as_ptr());
        let workers = workers.collect::<Vec<_>>();
        let kept = unsafe { crustacean_management_keep_workers(Items::from(&workers[..])) };
        kept as u64
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_exclusion_parsed(text: Items<u8>) -> RawAddress {
    let exclusion = Exclusion::parse(OFFICE.host(), unsafe { text.as_slice() });
    exclusion.address().into()
}

struct Exclusions(BTreeSet<Exclusion>);

impl Delivery for Exclusions {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        let servers = self.0.into_iter().map(Exclusion::address);
        let servers = servers.map(RawAddress::from).collect::<Vec<_>>();
        let kept = unsafe { crustacean_management_keep_exclusions(Items::from(&servers[..])) };
        kept as u64
    }
}

struct Addresses(BTreeSet<Address>);

impl Delivery for Addresses {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        let servers = self.0.into_iter().map(RawAddress::from);
        let servers = servers.collect::<Vec<_>>();
        let kept = unsafe { crustacean_management_keep_addresses(Items::from(&servers[..])) };
        kept as u64
    }
}

struct Names(BTreeSet<Bytes>);

impl Delivery for Names {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        let names = self.0.iter().map(|name| Items::from(name.as_ref()));
        let names = names.collect::<Vec<_>>();
        let kept = unsafe { crustacean_management_keep_names(Items::from(&names[..])) };
        kept as u64
    }
}

fn decided(verdict: maintenance::Verdict) -> u64 {
    u64::from(verdict == maintenance::Verdict::Done)
}

pub unsafe fn database(raw: *mut RawDatabase) -> FlowDatabase {
    let raw = NonNull::new(raw).expect("a database is given");
    unsafe { FlowDatabase::retained(raw) }
}

impl RawOrder {
    unsafe fn open(&self) -> Order {
        let subject = match self.subject {
            0 => {
                let servers = unsafe { self.servers.to_vec() };
                let servers = servers.into_iter().map(Address::from);
                Subject::Servers(servers.map(|server| Exclusion::of(&server)).collect())
            }
            1 => Subject::Localities(unsafe { self.localities.to_keys() }),
            _ => Subject::EveryLocality,
        };
        Order {
            subject,
            verdict: self.verdict,
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_change_lock(
    transaction: *mut RawTransaction,
    id: Uid,
    change: lock::Change,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    completion.run(async move { lock::change(&transaction, id, change).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_lock_database(
    raw: *mut RawDatabase,
    id: Uid,
    completion: RawCompletion,
) -> u64 {
    completion.run(lock::lock_database(OFFICE, unsafe { database(raw) }, id))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_unlock_database(
    raw: *mut RawDatabase,
    id: Uid,
    completion: RawCompletion,
) -> u64 {
    completion.run(lock::unlock_database(unsafe { database(raw) }, id))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_update_feed(
    transaction: *mut RawTransaction,
    id: Items<u8>,
    change: Change,
    range: Span,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let (id, range) = unsafe { (id.to_bytes(), range.to_range()) };
    completion.run(async move { feed::update(&OFFICE, &transaction, &id, change, &range).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_update_feed_everywhere(
    raw: *mut RawDatabase,
    id: Items<u8>,
    change: Change,
    range: Span,
    completion: RawCompletion,
) -> u64 {
    let (id, range) = unsafe { (id.to_bytes(), range.to_range()) };
    let database = unsafe { database(raw) };
    completion.run(feed::update_database(OFFICE, database, id, change, range))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_announce_zone(
    raw: *mut RawDatabase,
    completion: RawCompletion,
) -> u64 {
    completion.run(maintenance::announce_zone(OFFICE, unsafe { database(raw) }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_begin_zone(
    raw: *mut RawDatabase,
    zone: Items<u8>,
    seconds: f64,
    manner: Manner,
    completion: RawCompletion,
) -> u64 {
    let (database, zone) = unsafe { (database(raw), zone.to_bytes()) };
    let begun = maintenance::begin(OFFICE, database, zone, seconds, manner);
    completion.run(async move { begun.await.map(decided) })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_end_zone(
    raw: *mut RawDatabase,
    manner: Manner,
    scope: Scope,
    completion: RawCompletion,
) -> u64 {
    let ended = maintenance::end(OFFICE, unsafe { database(raw) }, manner, scope);
    completion.run(async move { ended.await.map(decided) })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_set_distribution(
    raw: *mut RawDatabase,
    mode: i32,
    completion: RawCompletion,
) -> u64 {
    let set = maintenance::set_distribution(OFFICE, unsafe { database(raw) }, mode);
    completion.run(async move { set.await.map(i64::from) })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_disable_time_keeper(
    raw: *mut RawDatabase,
    completion: RawCompletion,
) -> u64 {
    completion.run(maintenance::disable_time_keeper(unsafe { database(raw) }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_advance(
    raw: *mut RawDatabase,
    target: i64,
    completion: RawCompletion,
) -> u64 {
    let database = unsafe { database(raw) };
    completion.run(maintenance::advance(OFFICE, database, Version(target)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_reach_primary(
    raw: *mut RawDatabase,
    id: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let (database, id) = unsafe { (database(raw), id.to_bytes()) };
    completion.run(maintenance::reach_primary(database, id))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_exclude(
    transaction: *mut RawTransaction,
    order: &RawOrder,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    let order = unsafe { order.open() };
    completion.run(async move { exclude(&OFFICE, &transaction, &order).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_exclude_everywhere(
    raw: *mut RawDatabase,
    route: Route,
    order: &RawOrder,
    completion: RawCompletion,
) -> u64 {
    let (database, order) = unsafe { (database(raw), order.open()) };
    completion.run(exclude_everywhere(OFFICE, database, route, order))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_include(
    raw: *mut RawDatabase,
    route: Route,
    order: &RawOrder,
    completion: RawCompletion,
) -> u64 {
    let (database, order) = unsafe { (database(raw), order.open()) };
    completion.run(exclusion::include(OFFICE, database, route, order))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_servers(
    transaction: *mut RawTransaction,
    verdict: Verdict,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    completion.run(async move {
        let servers = exclusion::servers(&OFFICE, &transaction, verdict).await;
        servers.map(Exclusions)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_localities(
    transaction: *mut RawTransaction,
    verdict: Verdict,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    completion.run(async move {
        let localities = exclusion::localities(&OFFICE, &transaction, verdict).await;
        localities.map(Names)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_all_servers(
    transaction: *mut RawTransaction,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    completion.run(async move { all_servers(&OFFICE, &transaction).await.map(Exclusions) })
}

const READER: &[Privilege] = &[
    Privilege::ReadSystemKeys,
    Privilege::FirstInLine,
    Privilege::LockAware,
];

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_all_servers_anywhere(
    raw: *mut RawDatabase,
    completion: RawCompletion,
) -> u64 {
    let database = unsafe { database(raw) };
    completion.run(async move {
        let transaction = database.begin(Dialect::Native);
        let read = async |transaction: &FlowTransaction| all_servers(&OFFICE, transaction).await;
        persevere(&transaction, READER, read).await.map(Exclusions)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_all_localities(
    transaction: *mut RawTransaction,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    completion.run(async move { all_localities(&OFFICE, &transaction).await.map(Names) })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_all_localities_anywhere(
    raw: *mut RawDatabase,
    completion: RawCompletion,
) -> u64 {
    let database = unsafe { database(raw) };
    completion.run(async move {
        let transaction = database.begin(Dialect::Native);
        let read = async |transaction: &FlowTransaction| all_localities(&OFFICE, transaction).await;
        persevere(&transaction, READER, read).await.map(Names)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_await_exclusion(
    raw: *mut RawDatabase,
    servers: Items<RawAddress>,
    patience: Patience,
    completion: RawCompletion,
) -> u64 {
    let (database, servers) = unsafe { (database(raw), servers.to_vec()) };
    let servers = servers.into_iter().map(Address::from);
    let exclusions = servers.map(|server| Exclusion::of(&server)).collect();
    let awaited = await_exclusion(OFFICE, database, exclusions, patience);
    completion.run(async move { awaited.await.map(Addresses) })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_workers(
    transaction: *mut RawTransaction,
    completion: RawCompletion,
) -> u64 {
    let transaction = FlowTransaction::received(transaction);
    completion.run(async move { staff::workers(&OFFICE, &transaction).await.map(Workers) })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_all_workers(
    raw: *mut RawDatabase,
    completion: RawCompletion,
) -> u64 {
    let workers = staff::all_workers(OFFICE, unsafe { database(raw) });
    completion.run(async move { workers.await.map(Workers) })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_reassign(
    raw: *mut RawDatabase,
    server: RawAddress,
    class: RawClass,
    completion: RawCompletion,
) -> u64 {
    let server = Exclusion::of(&server.into());
    let database = unsafe { database(raw) };
    completion.run(staff::reassign(OFFICE, database, server, class.into()))
}

type Keep = extern "C-unwind" fn(*mut c_void, RawSetting);

fn keep_all(settings: &Settings, kept: *mut c_void, keep: Keep) {
    raw_settings(settings.iter())
        .into_iter()
        .for_each(|setting| keep(kept, setting));
}

impl RawSetting {
    unsafe fn open_all(settings: &Items<Self>) -> Settings {
        let settings = unsafe { settings.as_slice() }.iter();
        settings
            .map(|setting| unsafe { (setting.key.to_bytes(), setting.value.to_bytes()) })
            .collect()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_change(
    raw: *mut RawDatabase,
    settings: Items<RawSetting>,
    caution: Caution,
    completion: RawCompletion,
) -> u64 {
    let (database, settings) = unsafe { (database(raw), RawSetting::open_all(&settings)) };
    completion.run(async move {
        let transaction = database.begin(Dialect::ReadsItsWrites);
        let changed = change(&OFFICE, &transaction, settings, caution).await;
        changed.map(|outcome| outcome as u64)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_idempotency_status(
    raw: *mut RawDatabase,
    completion: RawCompletion,
) -> u64 {
    let database = unsafe { database(raw) };
    completion.run(async move {
        let status = idempotency::database_status(OFFICE, database).await?;
        let Status {
            bytes,
            expired,
            oldest,
        } = status;
        let numbers = [
            bytes,
            expired.version.0,
            expired.time,
            oldest.version.0,
            oldest.time,
        ];
        Ok(Bytes::from(numbers.map(i64::to_le_bytes).concat()))
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_clean_idempotency(
    raw: *mut RawDatabase,
    least_age: f64,
    completion: RawCompletion,
) -> u64 {
    completion.run(idempotency::clean_database(
        OFFICE,
        unsafe { database(raw) },
        least_age,
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_tune(
    raw: *mut RawDatabase,
    tuning: &RawTuning,
    completion: RawCompletion,
) -> u64 {
    let (database, tuning) = unsafe { (database(raw), tuning.open()) };
    completion.run(async move {
        let transaction = database.begin(Dialect::ReadsItsWrites);
        let tuned = tune(&OFFICE, &transaction, &tuning).await;
        tuned.map(|outcome| outcome as u64)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_settings(
    mode: Items<u8>,
    kept: *mut c_void,
    keep: Keep,
) -> Outcome {
    let settings = mode::settings_of(unsafe { mode.as_slice() }, &OFFICE);
    settings
        .map(|settings| keep_all(&settings, kept, keep))
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_build(
    modes: Items<Items<u8>>,
    known: Items<RawSetting>,
    kept: *mut c_void,
    keep: Keep,
) -> Outcome {
    let modes = unsafe { modes.to_keys() };
    let mut settings = unsafe { RawSetting::open_all(&known) };
    let built = mode::build(modes.iter().map(Bytes::as_ref), &mut settings, &OFFICE);
    keep_all(&settings, kept, keep);
    built
        .map(|complaint| complaint.map_or_else(|complaint| complaint as u64, |()| 0))
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_await_replication(
    raw: *mut RawDatabase,
    completion: RawCompletion,
) -> u64 {
    completion.run(await_replication(OFFICE, unsafe { database(raw) }))
}

struct FlowSteward(NonNull<RawSteward>);

impl Drop for FlowSteward {
    fn drop(&mut self) {
        unsafe { crustacean_steward_dismiss(self.0.as_ptr()) };
    }
}

impl FlowSteward {
    fn received(steward: *mut RawSteward) -> Self {
        Self(NonNull::new(steward).expect("a steward is given"))
    }
}

impl Steward for FlowSteward {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        OFFICE.host()
    }
    fn presence(&self) -> Presence {
        let is_known = unsafe { crustacean_steward_is_known(self.0.as_ptr()) };
        flagged(is_known, Presence::Known, Presence::Unknown)
    }
    fn changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_steward_changed(self.0.as_ptr()) })
    }
    fn recover(&self) -> Operation<()> {
        finished(unsafe { crustacean_steward_recover(self.0.as_ptr()) })
    }
    fn audit(&self) -> Operation<Uid> {
        started(unsafe { crustacean_steward_audit(self.0.as_ptr()) })
            .map_ok(|found| unsafe { crustacean_steward_take_audit(found as *mut RawResult) })
            .boxed_local()
    }
}

struct Audited(Uid);

impl Delivery for Audited {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        unsafe { crustacean_steward_keep_audit(self.0) as u64 }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_force_recovery(
    steward: *mut RawSteward,
    completion: RawCompletion,
) -> u64 {
    let steward = FlowSteward::received(steward);
    completion.run(async move { force_recovery(&steward).await })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_audit(
    steward: *mut RawSteward,
    kind: i32,
    range: Span,
    completion: RawCompletion,
) -> u64 {
    let steward = FlowSteward::received(steward);
    let range = unsafe { range.to_range() };
    completion.run(async move {
        let audit = Audit::Trigger { kind, range };
        audit.request(&steward).await.map(Audited)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_management_cancel_audit(
    steward: *mut RawSteward,
    kind: i32,
    id: Uid,
    completion: RawCompletion,
) -> u64 {
    let steward = FlowSteward::received(steward);
    completion.run(async move {
        let audit = Audit::Cancel { kind, id };
        audit.request(&steward).await.map(Audited)
    })
}

#[exported]
pub extern "C-unwind" fn crustacean_management_encryption_suits(
    encryption: i32,
    tenancy: i32,
) -> i32 {
    let encryption = Encryption::from_code(encryption);
    i32::from(encryption.suits(OFFICE.host(), Tenancy::from_code(tenancy)))
}

#[exported]
pub extern "C-unwind" fn crustacean_management_tenancy_may_become(old: i32, new: i32) -> i32 {
    let old = Tenancy::from_code(old);
    i32::from(old.may_become(OFFICE.host(), Tenancy::from_code(new)))
}
