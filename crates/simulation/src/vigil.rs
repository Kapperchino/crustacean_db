use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{database::Row, uid::Uid};
use crustacean_cluster_controller::{
    blob::{
        GranuleDesk, Granules, Phase, Restoration, claim_epoch, watch_granules, watch_restores,
    },
    bulletin::{
        Chapter, LatencyDesk, SettingsDesk, Storeroom, watch_latency_bands, watch_settings,
        watch_storage_servers,
    },
    enlistment::{Assignment, Enlisted, Listing, Roll, watch_classes},
    enquiries::{CensusDesk, EncryptionDesk, Federation, answer_enquiries, keep_census},
    identity::{NamingDesk, Renown, settle_identity},
    records::{Connection, Records},
    rescue::{Destination, RescueDesk, answer_appeals},
    timekeeping::{Chronicle, Chronology},
};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_status::latency_bands::LatencyBands;

use crate::{
    database::{FlowDatabase, FlowTransaction},
    flow::{Outcome, RawCompletion, RawOperation, Text, finished},
    host::FlowHost,
    memory::{Collector, Items, collected, flagged},
    rows::RawRow,
};

type RawController = c_void;
type RawStock = c_void;
type RawClientInfo = c_void;
type RawAppeals = c_void;
type RawEnquiries = c_void;

#[repr(C)]
pub struct RawCluster {
    controller: *mut RawController,
    id: [u64; 2],
    server: NonNull<c_void>,
    broadcast: NonNull<c_void>,
    protocol: u64,
    row_limit: usize,
}

#[repr(i32)]
#[allow(dead_code)]
pub enum Duty {
    Time,
    Classes,
    LatencyBands,
    StorageServers,
    Settings,
    Granules,
    Restores,
    Identity,
    Census,
}

#[repr(C)]
pub struct RawRhythm {
    interval: i64,
    moments: i64,
}

#[repr(C)]
struct RawListing {
    process: Items<u8>,
    class: i16,
    source: i16,
}

#[repr(C)]
struct RawEnlisted {
    process: Items<u8>,
    initial_class: i16,
    initial_source: i16,
    class: i16,
    source: i16,
}

#[repr(C)]
struct RawChapter {
    version: i64,
    changes: Items<u8>,
}

unsafe extern "C-unwind" {
    fn crustacean_cluster_unique_id(id: *mut u64);
    fn crustacean_cluster_list(
        cluster: *mut RawController,
        listings: *const RawListing,
        count: usize,
    );
    fn crustacean_cluster_enlisted(cluster: *mut RawController, collector: Collector<RawEnlisted>);
    fn crustacean_cluster_reassign(
        cluster: *mut RawController,
        process: Items<u8>,
        class: i16,
        source: i16,
    );
    fn crustacean_cluster_reconsider(cluster: *mut RawController) -> Outcome;
    fn crustacean_cluster_adopt_bands(
        cluster: *mut RawController,
        bands: Option<&RawBands<'_>>,
    ) -> Outcome;
    fn crustacean_cluster_take_stock(servers: *const RawRow, count: usize) -> Outcome;
    fn crustacean_cluster_label_stock(
        cluster: *mut RawController,
        stock: *mut RawStock,
        details: *const RawRow,
        count: usize,
    ) -> Outcome;
    fn crustacean_cluster_display_stock(cluster: *mut RawController, stock: *mut RawStock);
    fn crustacean_cluster_drop_stock(stock: *mut RawStock);
    fn crustacean_cluster_publish(
        cluster: *mut RawController,
        chapters: *const RawChapter,
        count: usize,
    ) -> Outcome;
    fn crustacean_cluster_drop_edition(edition: *mut RawClientInfo);
    fn crustacean_cluster_granules(cluster: *mut RawController) -> i32;
    fn crustacean_cluster_set_granules(cluster: *mut RawController, enabled: i32);
    fn crustacean_cluster_set_restoring(cluster: *mut RawController, restoring: i32);
    fn crustacean_cluster_restore_phase(command: Items<u8>) -> Outcome;
    fn crustacean_cluster_begin_migration(cluster: *mut RawController) -> *mut RawOperation;
    fn crustacean_cluster_halt_granules(cluster: *mut RawController) -> Outcome;
    fn crustacean_cluster_restore_refusal() -> *mut c_void;
    fn crustacean_cluster_durable_id(cluster: *mut RawController, id: *mut u64) -> i32;
    fn crustacean_cluster_is_named(cluster: *mut RawController) -> i32;
    fn crustacean_cluster_announce(cluster: *mut RawController, id: *const u64);
    fn crustacean_cluster_manages_others(cluster: *mut RawController) -> i32;
    fn crustacean_cluster_change(cluster: *mut RawController) -> *mut RawOperation;
    fn crustacean_cluster_count(cluster: *mut RawController) -> *mut RawOperation;
    fn crustacean_appeals_next(appeals: *mut RawAppeals) -> *mut RawOperation;
    fn crustacean_appeals_acknowledge(appeals: *mut RawAppeals);
    fn crustacean_appeals_here(appeals: *mut RawAppeals) -> i32;
    fn crustacean_appeals_relocate(appeals: *mut RawAppeals);
    fn crustacean_appeals_force(appeals: *mut RawAppeals);
    fn crustacean_appeals_conclude(appeals: *mut RawAppeals);
    fn crustacean_appeals_drop(appeals: *mut RawAppeals);
    fn crustacean_enquiries_next(enquiries: *mut RawEnquiries) -> *mut RawOperation;
    fn crustacean_enquiries_acknowledge(enquiries: *mut RawEnquiries);
    fn crustacean_enquiries_mode(enquiries: *mut RawEnquiries) -> *mut RawOperation;
    fn crustacean_enquiries_answer(enquiries: *mut RawEnquiries);
    fn crustacean_enquiries_drop(enquiries: *mut RawEnquiries);
}

#[derive(Clone)]
struct FlowCluster {
    controller: *mut RawController,
    host: FlowHost,
    server: FlowDatabase,
    broadcast: FlowDatabase,
    protocol: u64,
    row_limit: usize,
}

impl RawCluster {
    unsafe fn retained(self) -> FlowCluster {
        FlowCluster {
            controller: self.controller,
            host: FlowHost { id: self.id },
            server: unsafe { FlowDatabase::retained(self.server) },
            broadcast: unsafe { FlowDatabase::retained(self.broadcast) },
            protocol: self.protocol,
            row_limit: self.row_limit,
        }
    }
}

impl Records for FlowCluster {
    type Host = FlowHost;
    type Database = FlowDatabase;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn database(&self, connection: Connection) -> FlowDatabase {
        match connection {
            Connection::Server => self.server.clone(),
            Connection::Broadcast => self.broadcast.clone(),
        }
    }

    fn unique_id(&self) -> Uid {
        let mut id = [0; 2];
        unsafe { crustacean_cluster_unique_id(id.as_mut_ptr()) };
        Uid(id)
    }

    fn protocol(&self) -> u64 {
        self.protocol
    }

    fn row_limit(&self) -> usize {
        self.row_limit
    }
}

impl Chronicle for FlowCluster {
    fn trace(&self, transaction: &FlowTransaction, id: Uid) -> Result<(), Fault> {
        transaction.trace(id)
    }
}

impl From<RawEnlisted> for Enlisted {
    fn from(raw: RawEnlisted) -> Self {
        Self {
            process: unsafe { raw.process.as_label() }.map(Bytes::copy_from_slice),
            initial: Assignment {
                class: raw.initial_class,
                source: raw.initial_source,
            },
            current: Assignment {
                class: raw.class,
                source: raw.source,
            },
        }
    }
}

impl Roll for FlowCluster {
    fn list(&self, listings: &[Listing]) {
        let raw: Vec<RawListing> = listings
            .iter()
            .map(|listing| RawListing {
                process: Items::from(listing.process.as_ref()),
                class: listing.assignment.class,
                source: listing.assignment.source,
            })
            .collect();
        unsafe { crustacean_cluster_list(self.controller, raw.as_ptr(), raw.len()) };
    }

    fn enlisted(&self) -> Vec<Enlisted> {
        collected(|collector| unsafe { crustacean_cluster_enlisted(self.controller, collector) })
    }

    fn reassign(&self, process: Option<&Bytes>, assignment: Assignment) {
        let Assignment { class, source } = assignment;
        let process = Items::from(process.map(Bytes::as_ref));
        unsafe { crustacean_cluster_reassign(self.controller, process, class, source) };
    }

    fn reconsider(&self) -> Result<(), Fault> {
        unsafe { crustacean_cluster_reconsider(self.controller) }.finished()
    }
}

#[repr(C)]
struct RawBands<'a> {
    grv: Items<f64>,
    read: Items<f64>,
    commit: Items<f64>,
    most_read_bytes: Option<&'a i32>,
    most_selector_offset: Option<&'a i32>,
    most_commit_bytes: Option<&'a i32>,
}

impl<'a> From<&'a LatencyBands> for RawBands<'a> {
    fn from(bands: &'a LatencyBands) -> Self {
        Self {
            grv: bands.grv.as_slice().into(),
            read: bands.read.as_slice().into(),
            commit: bands.commit.as_slice().into(),
            most_read_bytes: bands.most_read_bytes.as_ref(),
            most_selector_offset: bands.most_selector_offset.as_ref(),
            most_commit_bytes: bands.most_commit_bytes.as_ref(),
        }
    }
}

impl LatencyDesk for FlowCluster {
    fn adopt_bands(&self, configuration: Option<&Bytes>) -> Result<(), Fault> {
        let configuration = configuration.map(Bytes::as_ref).unwrap_or_default();
        let bands = LatencyBands::parsed(&FlowHost { id: [0; 2] }, configuration)?;
        let raw = bands.as_ref().map(RawBands::from);
        unsafe { crustacean_cluster_adopt_bands(self.controller, raw.as_ref()) }.finished()
    }
}

struct FlowStock(*mut RawStock);

fn raw_rows(rows: &[Row]) -> Vec<RawRow> {
    rows.iter().map(RawRow::from).collect()
}

impl Drop for FlowStock {
    fn drop(&mut self) {
        unsafe { crustacean_cluster_drop_stock(self.0) };
    }
}

impl Storeroom for FlowCluster {
    type Stock = FlowStock;

    fn take_stock(&self, servers: &[Row]) -> Result<FlowStock, Fault> {
        let servers = raw_rows(servers);
        unsafe { crustacean_cluster_take_stock(servers.as_ptr(), servers.len()) }
            .result()
            .map(|stock| FlowStock(stock as *mut RawStock))
    }

    fn label(&self, stock: &mut FlowStock, details: &[Row]) -> Result<(), Fault> {
        let details = raw_rows(details);
        unsafe {
            crustacean_cluster_label_stock(
                self.controller,
                stock.0,
                details.as_ptr(),
                details.len(),
            )
        }
        .finished()
    }

    fn display(&self, stock: FlowStock) {
        unsafe { crustacean_cluster_display_stock(self.controller, stock.0) };
    }
}

pub struct FlowEdition(*mut RawClientInfo);

impl Drop for FlowEdition {
    fn drop(&mut self) {
        unsafe { crustacean_cluster_drop_edition(self.0) };
    }
}

impl SettingsDesk for FlowCluster {
    type Edition = FlowEdition;

    fn publish(&self, history: &[Chapter]) -> Result<FlowEdition, Fault> {
        let raw: Vec<RawChapter> = history
            .iter()
            .map(|chapter| RawChapter {
                version: chapter.version.0,
                changes: Items::from(chapter.changes.as_deref()),
            })
            .collect();
        unsafe { crustacean_cluster_publish(self.controller, raw.as_ptr(), raw.len()) }
            .result()
            .map(|edition| FlowEdition(edition as *mut RawClientInfo))
    }
}

impl GranuleDesk for FlowCluster {
    fn granules(&self) -> Granules {
        let enabled = unsafe { crustacean_cluster_granules(self.controller) };
        flagged(enabled, Granules::Enabled, Granules::Disabled)
    }

    fn set_granules(&self, granules: Granules) {
        let enabled = match granules {
            Granules::Disabled => 0,
            Granules::Enabled => 1,
        };
        unsafe { crustacean_cluster_set_granules(self.controller, enabled) };
    }

    fn set_restoration(&self, restoration: Restoration) {
        let restoring = match restoration {
            Restoration::Requested | Restoration::Running => 1,
            Restoration::Over => 0,
        };
        unsafe { crustacean_cluster_set_restoring(self.controller, restoring) };
    }

    fn phase(&self, command: &Bytes) -> Result<Phase, Fault> {
        unsafe { crustacean_cluster_restore_phase(Items::from(command.as_ref())) }
            .result()
            .map(|phase| Phase(phase as i32))
    }

    fn begin_migration(&self) -> Operation<()> {
        finished(unsafe { crustacean_cluster_begin_migration(self.controller) })
    }

    fn halt(&self) -> Result<(), Fault> {
        unsafe { crustacean_cluster_halt_granules(self.controller) }.finished()
    }

    fn refusal(&self) -> Bytes {
        let refusal = Text::received(unsafe { crustacean_cluster_restore_refusal() });
        Bytes::from(refusal.to_vec())
    }
}

impl NamingDesk for FlowCluster {
    fn durable(&self) -> Option<Uid> {
        let mut id = [0; 2];
        let durable = unsafe { crustacean_cluster_durable_id(self.controller, id.as_mut_ptr()) };
        flagged(durable, Some(Uid(id)), None)
    }

    fn renown(&self) -> Renown {
        let named = unsafe { crustacean_cluster_is_named(self.controller) };
        flagged(named, Renown::Named, Renown::Anonymous)
    }

    fn announce(&self, cluster: Uid) {
        unsafe { crustacean_cluster_announce(self.controller, cluster.0.as_ptr()) };
    }
}

impl CensusDesk for FlowCluster {
    fn federation(&self) -> Federation {
        let manages = unsafe { crustacean_cluster_manages_others(self.controller) };
        flagged(manages, Federation::Managing, Federation::Other)
    }

    fn change(&self) -> Operation<()> {
        finished(unsafe { crustacean_cluster_change(self.controller) })
    }

    fn count(&self) -> Operation<()> {
        finished(unsafe { crustacean_cluster_count(self.controller) })
    }
}

struct Appeals(*mut RawAppeals);

impl Drop for Appeals {
    fn drop(&mut self) {
        unsafe { crustacean_appeals_drop(self.0) };
    }
}

#[derive(Clone)]
struct FlowRescue {
    cluster: FlowCluster,
    appeals: Rc<Appeals>,
}

impl Records for FlowRescue {
    type Host = FlowHost;
    type Database = FlowDatabase;

    fn host(&self) -> &FlowHost {
        self.cluster.host()
    }

    fn database(&self, connection: Connection) -> FlowDatabase {
        self.cluster.database(connection)
    }

    fn unique_id(&self) -> Uid {
        self.cluster.unique_id()
    }

    fn protocol(&self) -> u64 {
        self.cluster.protocol()
    }

    fn row_limit(&self) -> usize {
        self.cluster.row_limit()
    }
}

impl RescueDesk for FlowRescue {
    fn appeal(&self) -> Operation<()> {
        finished(unsafe { crustacean_appeals_next(self.appeals.0) })
    }

    fn acknowledge(&self) {
        unsafe { crustacean_appeals_acknowledge(self.appeals.0) };
    }

    fn destination(&self) -> Destination {
        let here = unsafe { crustacean_appeals_here(self.appeals.0) };
        flagged(here, Destination::Here, Destination::Elsewhere)
    }

    fn relocate(&self) {
        unsafe { crustacean_appeals_relocate(self.appeals.0) };
    }

    fn force(&self) {
        unsafe { crustacean_appeals_force(self.appeals.0) };
    }

    fn conclude(&self) {
        unsafe { crustacean_appeals_conclude(self.appeals.0) };
    }
}

struct Enquiries(*mut RawEnquiries);

impl Drop for Enquiries {
    fn drop(&mut self) {
        unsafe { crustacean_enquiries_drop(self.0) };
    }
}

impl EncryptionDesk for Enquiries {
    fn enquiry(&self) -> Operation<()> {
        finished(unsafe { crustacean_enquiries_next(self.0) })
    }

    fn acknowledge(&self) {
        unsafe { crustacean_enquiries_acknowledge(self.0) };
    }

    fn mode(&self) -> Operation<()> {
        finished(unsafe { crustacean_enquiries_mode(self.0) })
    }

    fn answer(&self) {
        unsafe { crustacean_enquiries_answer(self.0) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_keep_vigil(
    cluster: RawCluster,
    duty: Duty,
    rhythm: RawRhythm,
    completion: RawCompletion,
) -> u64 {
    let cluster = unsafe { cluster.retained() };
    let chronology = Chronology {
        interval: rhythm.interval,
        moments: rhythm.moments,
    };
    match duty {
        Duty::Time => completion.run(chronology.keep(cluster)),
        Duty::Classes => completion.run(watch_classes(cluster)),
        Duty::LatencyBands => completion.run(watch_latency_bands(cluster)),
        Duty::StorageServers => completion.run(watch_storage_servers(cluster)),
        Duty::Settings => completion.run(watch_settings(cluster)),
        Duty::Granules => completion.run(watch_granules(cluster)),
        Duty::Restores => completion.run(watch_restores(cluster)),
        Duty::Identity => completion.run(settle_identity(cluster)),
        Duty::Census => completion.run(keep_census(cluster)),
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_claim_epoch(
    cluster: RawCluster,
    completion: RawCompletion,
) -> u64 {
    completion.run(claim_epoch(unsafe { cluster.retained() }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_answer_appeals(
    cluster: RawCluster,
    appeals: *mut RawAppeals,
    patience: f64,
    completion: RawCompletion,
) -> u64 {
    let desk = FlowRescue {
        cluster: unsafe { cluster.retained() },
        appeals: Rc::new(Appeals(appeals)),
    };
    completion.run(answer_appeals(desk, patience))
}

#[exported]
pub extern "C-unwind" fn crustacean_answer_enquiries(
    enquiries: *mut RawEnquiries,
    completion: RawCompletion,
) -> u64 {
    completion.run(answer_enquiries(Enquiries(enquiries)))
}
