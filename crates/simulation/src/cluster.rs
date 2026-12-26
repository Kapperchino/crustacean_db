use std::{ffi::c_void, rc::Rc};

use bytes::Bytes;
use crustacean_consistency::{
    cluster::{
        Assignment, Cluster, Contact, CustomRange, Directory, Duty, Holding, Journal,
        LargeTeamPolicy, Limits, Load, PageSize, Process, ProxyReply, Query, Retrying, Server,
        ServerId, Standing, Transaction, TwinMode, Unused,
    },
    measure::{Sample, Selection, SizeBounds, SplitRules},
    page::{Extent, Page, Row},
    record::{Restart, ScanRecord, Switch},
};
use crustacean_core::{key::KeyRange, selector::Anchor, version::Version};
use crustacean_encryption::inquiry::UniqueId;
use crustacean_runtime::{fault::Fault, host::Operation, question::Question};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawOperation, Text, finished, started},
    inquiry::RawId,
    memory::{Items, Span},
    parcel::{Parcel, delivered, unpacked},
    request::{RawRequest, questioned},
};

pub type RawCluster = c_void;
pub type RawServer = c_void;
type RawErrand = c_void;
type RawJournal = c_void;
type RawDirectory = c_void;

pub enum RawProxies {}

#[repr(C)]
pub struct RawRow {
    key: Items<u8>,
    value: Items<u8>,
}

impl RawRow {
    pub unsafe fn to_row(&self) -> Row {
        Row {
            key: unsafe { self.key.to_bytes() },
            value: unsafe { self.value.to_bytes() },
        }
    }
}

impl From<&Row> for RawRow {
    fn from(row: &Row) -> Self {
        Self {
            key: Items::from(row.key.as_ref()),
            value: Items::from(row.value.as_ref()),
        }
    }
}

#[repr(C)]
struct RawPage {
    outcome: Outcome,
    rows: Items<RawRow>,
    weight: i64,
    more: i32,
}

impl RawPage {
    unsafe fn to_page(&self) -> Result<Page, Fault> {
        self.outcome.finished()?;
        Ok(Page {
            rows: unsafe { self.to_rows() },
            extent: match self.more {
                0 => Extent::Complete,
                _ => Extent::Partial,
            },
            weight: self.weight,
        })
    }

    unsafe fn to_rows(&self) -> Vec<Row> {
        let rows: Vec<[&[u8]; 2]> = unsafe { self.rows.as_slice() }
            .iter()
            .map(|row| unsafe { [row.key.as_slice(), row.value.as_slice()] })
            .collect();
        let mut text = Bytes::from(rows.concat().concat());
        rows.iter()
            .map(|[key, value]| Row {
                key: text.split_to(key.len()),
                value: text.split_to(value.len()),
            })
            .collect()
    }
}

#[repr(C)]
struct RawLoad {
    outcome: Outcome,
    load: Load,
}

#[repr(C)]
struct RawAssignment {
    sources: Items<RawId>,
    destinations: Items<RawId>,
}

unsafe fn server_ids(ids: &Items<RawId>) -> Vec<ServerId> {
    let ids = unsafe { ids.as_slice() };
    ids.iter().copied().map(server_id).collect()
}

pub fn server_id(id: RawId) -> ServerId {
    let UniqueId(parts) = id.unique_id();
    ServerId(parts)
}

fn raw_id(id: ServerId) -> RawId {
    RawId::from(Some(UniqueId(id.0)))
}

#[repr(C)]
struct RawCustomRange {
    range: Span,
    summary: Items<u8>,
    replicas: i32,
    given: i32,
}

impl RawCustomRange {
    unsafe fn to_custom_range(&self) -> CustomRange {
        CustomRange {
            range: unsafe { self.range.to_range() },
            replicas: (self.given != 0).then_some(i64::from(self.replicas)),
            summary: unsafe { self.summary.to_bytes() },
        }
    }
}

#[repr(C)]
pub struct RawHolding {
    pub range: Span,
    pub servers: Items<*const RawServer>,
}

impl RawHolding {
    pub unsafe fn to_holding(&self) -> Holding<FlowServer> {
        let servers = unsafe { self.servers.as_slice() };
        Holding {
            range: unsafe { self.range.to_range() },
            servers: servers
                .iter()
                .filter_map(|server| unsafe { FlowServer::cloned(*server) })
                .collect(),
        }
    }
}

#[repr(C)]
struct RawProxyReply {
    proxy: RawId,
    outcome: Outcome,
    holdings: Items<RawHolding>,
}

impl RawProxyReply {
    unsafe fn to_reply(&self) -> ProxyReply<FlowServer> {
        let holdings = unsafe { self.holdings.as_slice() };
        let holdings = holdings
            .iter()
            .map(|holding| unsafe { holding.to_holding() })
            .collect();
        ProxyReply {
            proxy: server_id(self.proxy),
            holdings: self.outcome.finished().map(|()| holdings),
        }
    }
}

#[repr(C)]
struct RawServerView {
    id: RawId,
    testing: i32,
}

#[repr(C)]
struct RawStanding {
    data_center: Items<u8>,
    failed: i32,
}

#[repr(C)]
struct RawSizeBounds {
    min: i64,
    max: i64,
    tolerance: i64,
}

#[repr(C)]
struct RawSample {
    size: i64,
    probability: f64,
    weight: i64,
    chosen: i32,
}

#[repr(C)]
struct RawPageSize {
    rows: i32,
    bytes: i32,
}

impl From<PageSize> for RawPageSize {
    fn from(size: PageSize) -> Self {
        Self {
            rows: size.rows,
            bytes: size.bytes,
        }
    }
}

impl From<RawPageSize> for PageSize {
    fn from(size: RawPageSize) -> Self {
        Self {
            rows: size.rows,
            bytes: size.bytes,
        }
    }
}

#[repr(C)]
struct RawLimits {
    locations: RawPageSize,
    page: RawPageSize,
    longest_split_key: i64,
    split_unfairness: f64,
    split_write_rate: i64,
    large_teams: i64,
    large_teams_allowed: i32,
    usual_interval: i64,
}

#[repr(C)]
struct RawQuery {
    begin: Items<u8>,
    end: Items<u8>,
    or_equal: i32,
    offset: i32,
    size: RawPageSize,
    version: i64,
}

#[repr(C)]
struct RawRecord {
    enabled: i32,
    restart: i32,
    ceiling: i64,
    target_interval: i64,
    previous_bytes: i64,
    progress: Items<u8>,
    round_started: f64,
    round_finished: f64,
    round_duration: f64,
    finished_rounds: i32,
}

impl RawRecord {
    unsafe fn to_record(&self) -> ScanRecord {
        ScanRecord {
            switch: match self.enabled {
                0 => Switch::Off,
                _ => Switch::On,
            },
            restart: match self.restart {
                0 => Restart::WhereLeftOff,
                _ => Restart::FromTheStart,
            },
            ceiling: self.ceiling,
            target_interval: self.target_interval,
            previous_bytes: self.previous_bytes,
            progress: unsafe { self.progress.to_bytes() },
            round_started: self.round_started,
            round_finished: self.round_finished,
            round_duration: self.round_duration,
            finished_rounds: self.finished_rounds,
        }
    }
}

impl From<&ScanRecord> for RawRecord {
    fn from(record: &ScanRecord) -> Self {
        Self {
            enabled: match record.switch {
                Switch::Off => 0,
                Switch::On => 1,
            },
            restart: match record.restart {
                Restart::WhereLeftOff => 0,
                Restart::FromTheStart => 1,
            },
            ceiling: record.ceiling,
            target_interval: record.target_interval,
            previous_bytes: record.previous_bytes,
            progress: Items::from(record.progress.as_ref()),
            round_started: record.round_started,
            round_finished: record.round_finished,
            round_duration: record.round_duration,
            finished_rounds: record.finished_rounds,
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_scan_server_clone(server: *const RawServer) -> *mut RawServer;
    fn crustacean_scan_server_drop(server: *mut RawServer);
    fn crustacean_scan_server_view(server: *const RawServer) -> RawServerView;
    fn crustacean_scan_server_standing(server: *const RawServer) -> RawStanding;
    fn crustacean_scan_server_address(server: *const RawServer) -> *mut c_void;
    fn crustacean_scan_server_token(server: *const RawServer) -> RawId;
    fn crustacean_scan_errand_create(cluster: *const RawCluster) -> *mut RawErrand;
    fn crustacean_scan_errand_drop(errand: *mut RawErrand);
    fn crustacean_scan_errand_recover(errand: *mut RawErrand, fault: Outcome) -> *mut RawOperation;
    fn crustacean_scan_errand_read_version(errand: *mut RawErrand) -> *mut RawOperation;
    fn crustacean_scan_errand_database_size(errand: *mut RawErrand) -> *mut RawOperation;
    fn crustacean_scan_errand_assignment(
        errand: *mut RawErrand,
        location: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_scan_errand_servers(
        errand: *mut RawErrand,
        ids: Items<RawId>,
    ) -> *mut RawOperation;
    fn crustacean_scan_journal_create(cluster: *const RawCluster) -> *mut RawJournal;
    fn crustacean_scan_journal_drop(journal: *mut RawJournal);
    fn crustacean_scan_journal_begin(journal: *mut RawJournal) -> Outcome;
    fn crustacean_scan_journal_recover(
        journal: *mut RawJournal,
        fault: Outcome,
    ) -> *mut RawOperation;
    fn crustacean_scan_journal_read(journal: *mut RawJournal) -> *mut RawOperation;
    fn crustacean_scan_journal_write(journal: *mut RawJournal, record: *const RawRecord)
    -> Outcome;
    fn crustacean_scan_journal_watch(journal: *mut RawJournal) -> *mut RawOperation;
    fn crustacean_scan_journal_commit(journal: *mut RawJournal) -> *mut RawOperation;
    fn crustacean_scan_directory_create(cluster: *const RawCluster) -> *mut RawDirectory;
    fn crustacean_scan_directory_drop(directory: *mut RawDirectory);
    fn crustacean_scan_directory_proxies(directory: *const RawDirectory) -> *mut RawOperation;
    fn crustacean_scan_directory_change(directory: *const RawDirectory) -> *mut RawOperation;
    fn crustacean_scan_directory_holdings(
        directory: *mut RawDirectory,
        proxies: *const RawProxies,
        range: Span,
        limit: i32,
    ) -> *mut RawOperation;
    fn crustacean_scan_cluster_drop(cluster: *mut RawCluster);
    fn crustacean_scan_cluster_limits() -> RawLimits;
    fn crustacean_scan_cluster_epoch_seconds() -> f64;
    fn crustacean_scan_cluster_smoothed(seconds: f64) -> f64;
    fn crustacean_scan_cluster_skip_transaction();
    fn crustacean_scan_cluster_skip_query();
    fn crustacean_scan_cluster_twin_mode() -> u32;
    fn crustacean_scan_cluster_storage_servers(cluster: *const RawCluster) -> *mut RawOperation;
    fn crustacean_scan_cluster_custom_ranges(cluster: *const RawCluster) -> *mut RawOperation;
    fn crustacean_scan_cluster_twin(cluster: *const RawCluster, id: RawId) -> *const RawServer;
    fn crustacean_scan_cluster_pages(
        cluster: *const RawCluster,
        servers: Items<*const RawServer>,
        query: RawQuery,
        request: *mut *mut RawRequest,
    ) -> *mut RawOperation;
    fn crustacean_scan_cluster_loads(
        servers: Items<*const RawServer>,
        range: Span,
        request: *mut *mut RawRequest,
    ) -> *mut RawOperation;
    fn crustacean_scan_cluster_split_points(
        cluster: *const RawCluster,
        range: Span,
        limit: Load,
        estimated: Load,
    ) -> *mut RawOperation;
    fn crustacean_scan_cluster_size_bounds(range: Span, database_size: f64) -> RawSizeBounds;
    fn crustacean_scan_cluster_sample(key: Items<u8>, value: Items<u8>) -> RawSample;
    fn crustacean_scan_cluster_shuffle(seed: i64, first: *mut u64, count: usize);
}

struct ServerHandle(*mut RawServer);

impl Drop for ServerHandle {
    fn drop(&mut self) {
        unsafe { crustacean_scan_server_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowServer(Rc<ServerHandle>);

impl FlowServer {
    unsafe fn cloned(server: *const RawServer) -> Option<Self> {
        let clone = || ServerHandle(unsafe { crustacean_scan_server_clone(server) });
        (!server.is_null()).then(|| Self(Rc::new(clone())))
    }

    fn as_ptr(&self) -> *const RawServer {
        self.0.0
    }

    fn view(&self) -> RawServerView {
        unsafe { crustacean_scan_server_view(self.as_ptr()) }
    }
}

impl Server for FlowServer {
    fn id(&self) -> ServerId {
        server_id(self.view().id)
    }

    fn duty(&self) -> Duty {
        match self.view().testing {
            0 => Duty::Storing,
            _ => Duty::Testing,
        }
    }

    fn standing(&self) -> Standing {
        let standing = unsafe { crustacean_scan_server_standing(self.as_ptr()) };
        Standing {
            process: match standing.failed {
                0 => Process::Running,
                _ => Process::Failed,
            },
            data_center: unsafe { standing.data_center.to_bytes() },
        }
    }

    fn contact(&self) -> Contact {
        let address = Text::received(unsafe { crustacean_scan_server_address(self.as_ptr()) });
        Contact {
            address: address.to_vec().into(),
            token: server_id(unsafe { crustacean_scan_server_token(self.as_ptr()) }),
        }
    }
}

pub struct FlowErrand(*mut RawErrand);

impl Retrying for FlowErrand {
    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_scan_errand_recover(self.0, Outcome::from(fault)) })
    }
}

impl Transaction for FlowErrand {
    type Server = FlowServer;

    fn read_version(&self) -> Operation<Version> {
        started(unsafe { crustacean_scan_errand_read_version(self.0) })
            .map_ok(|version| Version(version as i64))
            .boxed_local()
    }

    fn database_size(&self) -> Operation<i64> {
        started(unsafe { crustacean_scan_errand_database_size(self.0) })
            .map_ok(|size| size as i64)
            .boxed_local()
    }

    fn assignment(&self, location: &Bytes) -> Operation<Assignment> {
        let location = Items::from(location.as_ref());
        unsafe {
            let operation = crustacean_scan_errand_assignment(self.0, location);
            unpacked(operation, |assignment: &RawAssignment| Assignment {
                sources: server_ids(&assignment.sources),
                destinations: server_ids(&assignment.destinations),
            })
        }
    }

    fn servers(&self, ids: &[ServerId]) -> Operation<Vec<Option<FlowServer>>> {
        let ids: Vec<RawId> = ids.iter().copied().map(raw_id).collect();
        unsafe {
            let operation = crustacean_scan_errand_servers(self.0, Items::from(ids.as_slice()));
            unpacked(operation, |servers: &Items<*const RawServer>| {
                let servers = servers.as_slice().iter();
                servers.map(|server| FlowServer::cloned(*server)).collect()
            })
        }
    }
}

impl Drop for FlowErrand {
    fn drop(&mut self) {
        unsafe { crustacean_scan_errand_drop(self.0) };
    }
}

pub struct FlowJournal(*mut RawJournal);

impl Retrying for FlowJournal {
    fn recover(&self, fault: Fault) -> Operation<()> {
        finished(unsafe { crustacean_scan_journal_recover(self.0, Outcome::from(fault)) })
    }
}

impl Journal for FlowJournal {
    fn begin(&self) -> Result<(), Fault> {
        unsafe { crustacean_scan_journal_begin(self.0) }.finished()
    }

    fn read(&self) -> Operation<Option<ScanRecord>> {
        unsafe {
            unpacked(
                crustacean_scan_journal_read(self.0),
                |records: &Items<RawRecord>| {
                    let first = records.as_slice().first();
                    first.map(|record| record.to_record())
                },
            )
        }
    }

    fn write(&self, record: &ScanRecord) -> Result<(), Fault> {
        let record = RawRecord::from(record);
        unsafe { crustacean_scan_journal_write(self.0, &record) }.finished()
    }

    fn watch(&self) -> Operation<()> {
        finished(unsafe { crustacean_scan_journal_watch(self.0) })
    }

    fn commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_scan_journal_commit(self.0) })
    }
}

impl Drop for FlowJournal {
    fn drop(&mut self) {
        unsafe { crustacean_scan_journal_drop(self.0) };
    }
}

pub struct FlowDirectory(*mut RawDirectory);

impl Directory for FlowDirectory {
    type Server = FlowServer;
    type Proxies = Parcel<RawProxies>;

    fn proxies(&self) -> Operation<Self::Proxies> {
        unsafe { delivered(crustacean_scan_directory_proxies(self.0)) }
    }

    fn holdings(
        &self,
        proxies: &Self::Proxies,
        range: &KeyRange,
        limit: i32,
    ) -> Operation<Vec<ProxyReply<FlowServer>>> {
        let (proxies, range) = (proxies.contents(), Span::from(range));
        unsafe {
            unpacked(
                crustacean_scan_directory_holdings(self.0, proxies, range, limit),
                |replies: &Items<RawProxyReply>| {
                    let replies = replies.as_slice().iter();
                    replies.map(|reply| reply.to_reply()).collect()
                },
            )
        }
    }

    fn change(&self) -> Operation<()> {
        finished(unsafe { crustacean_scan_directory_change(self.0) })
    }
}

impl Drop for FlowDirectory {
    fn drop(&mut self) {
        unsafe { crustacean_scan_directory_drop(self.0) };
    }
}

pub struct FlowCluster(*mut RawCluster);

impl FlowCluster {
    pub fn owning(cluster: *mut RawCluster) -> Self {
        Self(cluster)
    }

    pub fn pointers(servers: &[FlowServer]) -> Vec<*const RawServer> {
        servers.iter().map(FlowServer::as_ptr).collect()
    }
}

impl Cluster for FlowCluster {
    type Server = FlowServer;
    type Transaction = FlowErrand;
    type Journal = FlowJournal;
    type Directory = FlowDirectory;

    fn limits(&self) -> Limits {
        let limits = unsafe { crustacean_scan_cluster_limits() };
        Limits {
            locations: limits.locations.into(),
            page: limits.page.into(),
            split: SplitRules {
                longest_key: limits.longest_split_key as usize,
                unfairness: limits.split_unfairness,
            },
            split_write_rate: limits.split_write_rate,
            large_teams: match limits.large_teams_allowed {
                0 => LargeTeamPolicy::Forbidden,
                _ => LargeTeamPolicy::UpTo(limits.large_teams),
            },
            usual_interval: limits.usual_interval,
        }
    }

    fn epoch_seconds(&self) -> f64 {
        unsafe { crustacean_scan_cluster_epoch_seconds() }
    }

    fn smoothed(&self, seconds: f64) -> f64 {
        unsafe { crustacean_scan_cluster_smoothed(seconds) }
    }

    fn skip_draws_of(&self, unused: Unused) {
        match unused {
            Unused::Transaction => unsafe { crustacean_scan_cluster_skip_transaction() },
            Unused::Query => unsafe { crustacean_scan_cluster_skip_query() },
        }
    }

    fn twin_mode(&self) -> TwinMode {
        match unsafe { crustacean_scan_cluster_twin_mode() } {
            0 => TwinMode::Disabled,
            1 => TwinMode::Normal,
            2 => TwinMode::Delayed,
            _ => TwinMode::DroppingMutations,
        }
    }

    fn transaction(&self) -> FlowErrand {
        FlowErrand(unsafe { crustacean_scan_errand_create(self.0) })
    }

    fn journal(&self) -> FlowJournal {
        FlowJournal(unsafe { crustacean_scan_journal_create(self.0) })
    }

    fn directory(&self) -> FlowDirectory {
        FlowDirectory(unsafe { crustacean_scan_directory_create(self.0) })
    }

    fn storage_servers(&self) -> Operation<usize> {
        started(unsafe { crustacean_scan_cluster_storage_servers(self.0) })
            .map_ok(|count| count as usize)
            .boxed_local()
    }

    fn custom_ranges(&self) -> Operation<Vec<CustomRange>> {
        unsafe {
            unpacked(
                crustacean_scan_cluster_custom_ranges(self.0),
                |customs: &Items<RawCustomRange>| {
                    let customs = customs.as_slice().iter();
                    customs.map(|custom| custom.to_custom_range()).collect()
                },
            )
        }
    }

    fn twin_of(&self, id: ServerId) -> Option<FlowServer> {
        unsafe { FlowServer::cloned(crustacean_scan_cluster_twin(self.0, raw_id(id))) }
    }

    fn pages(&self, servers: &[FlowServer], query: &Query) -> Question<Vec<Result<Page, Fault>>> {
        let servers = Self::pointers(servers);
        let query = RawQuery {
            begin: Items::from(query.begin.key.as_ref()),
            end: Items::from(query.end.as_ref()),
            or_equal: match query.begin.anchor {
                Anchor::BeforeKey => 0,
                Anchor::AfterKey => 1,
            },
            offset: query.begin.offset,
            size: query.size.into(),
            version: query.version.0,
        };
        questioned(|request| unsafe {
            let servers = Items::from(servers.as_slice());
            unpacked(
                crustacean_scan_cluster_pages(self.0, servers, query, request),
                |pages: &Items<RawPage>| {
                    let pages = pages.as_slice().iter();
                    pages.map(|page| page.to_page()).collect()
                },
            )
        })
    }

    fn loads(
        &self,
        servers: &[FlowServer],
        range: &KeyRange,
    ) -> Question<Vec<Result<Load, Fault>>> {
        let servers = Self::pointers(servers);
        questioned(|request| unsafe {
            let servers = Items::from(servers.as_slice());
            unpacked(
                crustacean_scan_cluster_loads(servers, Span::from(range), request),
                |replies: &Items<RawLoad>| {
                    let replies = replies.as_slice().iter();
                    replies
                        .map(|reply| reply.outcome.finished().map(|()| reply.load))
                        .collect()
                },
            )
        })
    }

    fn split_points(&self, range: &KeyRange, limit: Load, estimated: Load) -> Operation<usize> {
        let range = Span::from(range);
        started(unsafe { crustacean_scan_cluster_split_points(self.0, range, limit, estimated) })
            .map_ok(|count| count as usize)
            .boxed_local()
    }

    fn size_bounds(&self, range: &KeyRange, database_size: f64) -> SizeBounds {
        let bounds =
            unsafe { crustacean_scan_cluster_size_bounds(Span::from(range), database_size) };
        SizeBounds {
            min: bounds.min,
            max: bounds.max,
            tolerance: bounds.tolerance,
        }
    }

    fn sample(&self, row: &Row) -> Sample {
        let RawRow { key, value } = RawRow::from(row);
        let sample = unsafe { crustacean_scan_cluster_sample(key, value) };
        Sample {
            size: sample.size,
            probability: sample.probability,
            weight: sample.weight,
            selection: match sample.chosen {
                0 => Selection::PassedOver,
                _ => Selection::Chosen,
            },
        }
    }

    fn shuffled(&self, seed: i64, count: usize) -> Vec<usize> {
        let mut order = vec![0u64; count];
        unsafe { crustacean_scan_cluster_shuffle(seed, order.as_mut_ptr(), count) };
        order.into_iter().map(|index| index as usize).collect()
    }
}

impl Drop for FlowCluster {
    fn drop(&mut self) {
        unsafe { crustacean_scan_cluster_drop(self.0) };
    }
}
