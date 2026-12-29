use std::{collections::HashSet, ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::Rows;
use crustacean_commit_proxy::{
    admission::{CommitQuery, Occupant, Standing},
    assembly::Place,
    batcher::Position,
    batching::{Batch, BatchDesk, Lever, Rules, batch_commits},
    books::Books,
    burstiness::{Census, log_burstiness},
    catalog::{Catalog, Location},
    change::Change,
    correspondence::{CostDesk, CostReports, QuotaDesk, QuotaReports, correspond},
    distribution::{MetricsDesk, MetricsQuery, relay_metrics},
    exclusions::{ExclusionQuery, Safety, check_exclusion},
    expiry::{IdempotencyDesk, IdempotencyKey, Notice, Tidings, expire_idempotency_ids},
    granules::{
        Boundaries, Extent, Granule, GranuleDesk, GranuleMap, GranuleQuery, GranuleService,
        Granules, Purpose,
    },
    locations::{LocationDesk, LocationQuery, LocationService},
    metadata::{Application, Occasion, Viewer},
    pops::{Recorded, Recruitment, RemoteDesk, RemoteLogs, follow_remote_logs},
    proxy::{Meter, Pace, Proxy, Recovery, Tuning},
    queries::{Direction, Question, Wish, serve},
    rejoin::{FormerTag, Rejoin, RejoinDesk, RejoinQuery, Residence, serve_rejoins},
    relay::{Broadcast, Receipt, Relay, broadcast},
    restoration::{DatabaseLock, Readiness, Restored, StateDesk, StatePart, receive_state},
    scope::{Breach, Scope},
    snapshots::{SnapDesk, SnapQuery, take_snapshot},
    tenant_ids::{TenantDesk, TenantIdService, TenantQuery},
    uid::Uid,
    whitelist::Whitelist,
    world::Row,
};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage::table::Limits;
use futures::{FutureExt, TryFutureExt};

use crate::{
    catalog::{FlowAttendant, FlowCatalog, RawAttendant, RawHost},
    database::scanned,
    flow::{Outcome, RawCompletion, RawOperation, Text, finished, sought, started},
    host::FlowHost,
    memory::{Items, Span, flagged},
    metadata::EncodedTag,
    mutation::{RawMutation, RawRange},
    store::Store,
    world::{FlowContact, FlowWorld},
};

type RawFront = c_void;
type RawQuestion = c_void;
type RawMap = c_void;
type RawMetrics = c_void;
type RawCrew = c_void;
type RawBroadcast = c_void;

const LATEST: i64 = -2;
const NO_TENANT: i64 = -1;

#[repr(C)]
struct RawWish {
    tenant: i64,
    since: i64,
    begin: Items<u8>,
    end: Items<u8>,
    bounded: i32,
    limit: i32,
    downwards: i32,
}

#[repr(C)]
struct RawTenantQuery {
    name: Items<u8>,
    since: i64,
}

#[repr(C)]
struct RawRejoinQuery {
    server: Uid,
    datacenter: Items<u8>,
    located: i32,
}

#[repr(C)]
struct RawTidings {
    version: i64,
    batch: u8,
    count: i32,
}

const EXPIRED: i32 = -1;

impl From<RawTidings> for Tidings {
    fn from(raw: RawTidings) -> Self {
        Self {
            key: IdempotencyKey {
                version: Version(raw.version),
                batch: raw.batch,
            },
            notice: match raw.count {
                EXPIRED => Notice::Expired,
                count => Notice::Expected(count as u32),
            },
        }
    }
}

#[repr(C)]
struct RawIdentity {
    id: Uid,
    present: i32,
}

impl From<RawIdentity> for Option<Uid> {
    fn from(raw: RawIdentity) -> Self {
        (raw.present != 0).then_some(raw.id)
    }
}

#[repr(C)]
struct RawCommit {
    bytes: i64,
    leads: i32,
    exempt: i32,
    tenant: i64,
    prefix: Items<u8>,
    mutations: Items<RawMutation>,
    reads: Items<RawRange>,
    writes: Items<RawRange>,
}

#[repr(C)]
struct RawLocation {
    begin: Items<u8>,
    end: Items<u8>,
    hosts: Items<RawHost>,
}

#[repr(C)]
struct RawGranule {
    begin: Items<u8>,
    end: Items<u8>,
    worker: Uid,
}

impl From<&Granule> for RawGranule {
    fn from(granule: &Granule) -> Self {
        Self {
            begin: Items::from(granule.begin.as_ref()),
            end: Items::from(granule.end.as_ref()),
            worker: granule.worker,
        }
    }
}

#[repr(C)]
struct RawGranules {
    found: Items<RawGranule>,
    workers: Items<Uid>,
    more: i32,
}

#[repr(C)]
struct RawFormerTag {
    until: i64,
    tag: EncodedTag,
}

impl From<&FormerTag> for RawFormerTag {
    fn from(former: &FormerTag) -> Self {
        Self {
            until: former.until.0,
            tag: former.tag.encoded(),
        }
    }
}

#[repr(C)]
struct RawRejoin {
    tag: EncodedTag,
    offered: Items<EncodedTag>,
    founding: i32,
    history: Items<RawFormerTag>,
}

unsafe extern "C-unwind" {
    fn crustacean_front_id(front: *mut RawFront) -> Uid;
    fn crustacean_front_tuning(front: *mut RawFront) -> Tuning;
    fn crustacean_front_pace(front: *mut RawFront) -> Pace;
    fn crustacean_front_store(front: *mut RawFront) -> *const c_void;
    fn crustacean_front_catalog(front: *mut RawFront) -> *const c_void;
    fn crustacean_front_ready(front: *mut RawFront) -> *mut RawOperation;
    fn crustacean_front_last_assigned(front: *mut RawFront) -> i64;
    fn crustacean_front_version(front: *mut RawFront) -> i64;
    fn crustacean_front_reached(front: *mut RawFront, version: i64) -> *mut RawOperation;
    fn crustacean_front_request_commit(front: *mut RawFront);
    fn crustacean_front_count(front: *mut RawFront, meter: Meter);
    fn crustacean_front_total(front: *mut RawFront, meter: Meter) -> i64;
    fn crustacean_front_adopt(front: *mut RawFront, work: *mut c_void);
    fn crustacean_front_next_tenant_query(front: *mut RawFront) -> *mut RawOperation;
    fn crustacean_front_next_location_query(front: *mut RawFront) -> *mut RawOperation;
    fn crustacean_front_next_granule_query(front: *mut RawFront) -> *mut RawOperation;
    fn crustacean_front_next_rejoin_query(front: *mut RawFront) -> *mut RawOperation;
    fn crustacean_front_next_metrics_query(front: *mut RawFront) -> *mut RawOperation;
    fn crustacean_granule_map_new() -> *mut RawMap;
    fn crustacean_granule_map_open(map: *mut RawMap, front: *mut RawFront);
    fn crustacean_front_knows_worker(front: *mut RawFront, id: Uid) -> i32;
    fn crustacean_front_meet_worker(front: *mut RawFront, listing: Items<u8>) -> Outcome;
    fn crustacean_front_recovery(front: *mut RawFront) -> Recovery;
    fn crustacean_front_changed(front: *mut RawFront) -> *mut RawOperation;
    fn crustacean_front_remote_logs(front: *mut RawFront) -> *mut RawCrew;
    fn crustacean_front_pop_remotely(front: *mut RawFront, through: i64);
    fn crustacean_crew_size(crew: *mut RawCrew) -> usize;
    fn crustacean_crew_is_complete(crew: *mut RawCrew) -> i32;
    fn crustacean_crew_ask(crew: *mut RawCrew, index: usize) -> *mut RawOperation;
    fn crustacean_crew_drop(crew: *mut RawCrew);
    fn crustacean_front_ratekeeper(front: *mut RawFront) -> RawIdentity;
    fn crustacean_front_report_costs(front: *mut RawFront) -> *mut RawOperation;
    fn crustacean_front_distributor(front: *mut RawFront) -> RawIdentity;
    fn crustacean_front_tenants_over_quota(front: *mut RawFront) -> *mut RawOperation;
    fn crustacean_front_count_clients_anew(front: *mut RawFront) -> i64;
    fn crustacean_front_next_expired(front: *mut RawFront) -> *mut RawOperation;
    fn crustacean_front_next_expected(front: *mut RawFront) -> *mut RawOperation;
    fn crustacean_front_clear_idempotency_ids(front: *mut RawFront, version: i64, batch: u8);
    fn crustacean_front_distribute_snapshot(
        front: *mut RawFront,
        payload: Items<u8>,
        id: Uid,
    ) -> *mut RawOperation;
    fn crustacean_snap_query_payload(query: *mut RawQuestion) -> Items<u8>;
    fn crustacean_snap_query_id(query: *mut RawQuestion) -> Uid;
    fn crustacean_snap_query_done(query: *mut RawQuestion);
    fn crustacean_front_blob_manager(front: *mut RawFront) -> RawIdentity;
    fn crustacean_exclusion_query_ask_distributor(
        query: *mut RawQuestion,
        front: *mut RawFront,
    ) -> *mut RawOperation;
    fn crustacean_exclusion_query_ask_blob_manager(
        query: *mut RawQuestion,
        front: *mut RawFront,
    ) -> *mut RawOperation;
    fn crustacean_exclusion_query_answer(query: *mut RawQuestion, safe: i32);
    fn crustacean_front_next_commit(front: *mut RawFront) -> *mut RawOperation;
    fn crustacean_front_batch_interval(front: *mut RawFront) -> f64;
    fn crustacean_front_held_bytes(front: *mut RawFront) -> i64;
    fn crustacean_front_hold(front: *mut RawFront, bytes: i64);
    fn crustacean_front_welcome(front: *mut RawFront, query: *mut RawQuestion);
    fn crustacean_front_is_commit_requested(front: *mut RawFront) -> i32;
    fn crustacean_front_commit_requested(front: *mut RawFront) -> *mut RawOperation;
    fn crustacean_front_reset_request(front: *mut RawFront);
    fn crustacean_front_commit(front: *mut RawFront, queries: Items<*mut RawQuestion>, bytes: i64);
    fn crustacean_commit_query_view(query: *mut RawQuestion) -> RawCommit;
    fn crustacean_commit_query_client(query: *mut RawQuestion) -> *mut c_void;
    fn crustacean_front_is_ready(front: *mut RawFront) -> i32;
    fn crustacean_front_keep_state(front: *mut RawFront, part: *mut RawQuestion);
    fn crustacean_front_pass_on_state(front: *mut RawFront, part: *mut RawQuestion);
    fn crustacean_front_system_ciphers(front: *mut RawFront) -> *mut RawOperation;
    fn crustacean_front_recovery_attendant(front: *mut RawFront) -> *mut RawAttendant;
    fn crustacean_front_restored(
        front: *mut RawFront,
        locked: i32,
        versioned: i32,
        metadata_version: Items<u8>,
    );
    fn crustacean_state_part_sequence(part: *mut RawQuestion) -> i64;
    fn crustacean_state_part_is_last(part: *mut RawQuestion) -> i32;
    fn crustacean_broadcast_listeners(broadcast: *mut RawBroadcast) -> usize;
    fn crustacean_broadcast_send(
        broadcast: *mut RawBroadcast,
        to: usize,
        begin: usize,
        end: usize,
    ) -> *mut RawOperation;
    fn crustacean_broadcast_acknowledge(broadcast: *mut RawBroadcast);
    fn crustacean_broadcast_drop(broadcast: *mut RawBroadcast);
    fn crustacean_question_refuse(question: *mut RawQuestion, outcome: Outcome);
    fn crustacean_question_drop(question: *mut RawQuestion);
    fn crustacean_tenant_query_view(query: *mut RawQuestion) -> RawTenantQuery;
    fn crustacean_tenant_query_answer(query: *mut RawQuestion, id: i64);
    fn crustacean_location_query_view(query: *mut RawQuestion) -> RawWish;
    fn crustacean_location_query_answer(query: *mut RawQuestion, locations: Items<RawLocation>);
    fn crustacean_granule_query_view(query: *mut RawQuestion) -> RawWish;
    fn crustacean_granule_query_outlines(query: *mut RawQuestion) -> i32;
    fn crustacean_granule_query_answer(
        query: *mut RawQuestion,
        front: *mut RawFront,
        granules: RawGranules,
    );
    fn crustacean_granule_map_boundaries(
        map: *mut RawMap,
        keys: Span,
        limit: i32,
        outlines: i32,
    ) -> *mut RawOperation;
    fn crustacean_granule_map_worker(map: *mut RawMap, key: Items<u8>) -> *mut RawOperation;
    fn crustacean_granule_map_drop(map: *mut RawMap);
    fn crustacean_rejoin_query_view(query: *mut RawQuestion) -> RawRejoinQuery;
    fn crustacean_rejoin_query_key(query: *mut RawQuestion) -> *mut c_void;
    fn crustacean_rejoin_query_answer(
        query: *mut RawQuestion,
        front: *mut RawFront,
        rejoin: RawRejoin,
    );
    fn crustacean_metrics_query_ask(
        query: *mut RawQuestion,
        front: *mut RawFront,
    ) -> *mut RawOperation;
    fn crustacean_metrics_query_answer(query: *mut RawQuestion, metrics: *mut RawMetrics);
    fn crustacean_metrics_drop(metrics: *mut RawMetrics);
}

pub struct FlowQuestion {
    question: *mut RawQuestion,
    front: *mut RawFront,
}

impl Question for FlowQuestion {
    fn refuse(self, fault: Fault) {
        unsafe { crustacean_question_refuse(self.question, Outcome::from(fault)) };
    }
}

impl Drop for FlowQuestion {
    fn drop(&mut self) {
        unsafe { crustacean_question_drop(self.question) };
    }
}

impl TenantQuery for FlowQuestion {
    fn name(&self) -> Bytes {
        unsafe { crustacean_tenant_query_view(self.question).name.to_bytes() }
    }

    fn since(&self) -> Option<Version> {
        minimum(unsafe { crustacean_tenant_query_view(self.question).since })
    }

    fn answer(self, id: i64) {
        unsafe { crustacean_tenant_query_answer(self.question, id) };
    }
}

impl RejoinQuery for FlowQuestion {
    fn server(&self) -> Uid {
        unsafe { crustacean_rejoin_query_view(self.question).server }
    }

    fn datacenter(&self) -> Option<Bytes> {
        let view = unsafe { crustacean_rejoin_query_view(self.question) };
        (view.located != 0).then(|| unsafe { view.datacenter.to_bytes() })
    }

    fn locality_key(&self) -> Bytes {
        let key = unsafe { crustacean_rejoin_query_key(self.question) };
        Text::received(key).to_vec().into()
    }

    fn answer(self, rejoin: &Rejoin) {
        let (offered, founding) = match rejoin.residence {
            Residence::Upgraded(tag) => (Some(tag), 0),
            Residence::Founding(tag) => (Some(tag), 1),
            Residence::Settled | Residence::Moved(_) | Residence::Unlisted => (None, 0),
        };
        let offered: Vec<_> = offered.iter().map(|tag| tag.encoded()).collect();
        let history: Vec<_> = rejoin.history.iter().map(RawFormerTag::from).collect();
        let rejoin = RawRejoin {
            tag: rejoin.tag.encoded(),
            offered: Items::from(offered.as_slice()),
            founding,
            history: Items::from(history.as_slice()),
        };
        unsafe { crustacean_rejoin_query_answer(self.question, self.front, rejoin) };
    }
}

impl SnapQuery for FlowQuestion {
    fn payload(&self) -> Bytes {
        unsafe { crustacean_snap_query_payload(self.question).to_bytes() }
    }

    fn id(&self) -> Uid {
        unsafe { crustacean_snap_query_id(self.question) }
    }

    fn done(self) {
        unsafe { crustacean_snap_query_done(self.question) };
    }
}

fn assessed(asked: *mut RawOperation) -> Operation<Safety> {
    started(asked)
        .map_ok(|safe| match safe {
            0 => Safety::Unsafe,
            _ => Safety::Safe,
        })
        .boxed_local()
}

pub fn unless_null(asked: *mut RawOperation) -> Option<*mut RawOperation> {
    Some(asked).filter(|asked| !asked.is_null())
}

impl ExclusionQuery for FlowQuestion {
    fn ask_distributor(&self) -> Option<Operation<Safety>> {
        let asked =
            unsafe { crustacean_exclusion_query_ask_distributor(self.question, self.front) };
        unless_null(asked).map(assessed)
    }

    fn blob_manager(&self) -> Option<Uid> {
        unsafe { crustacean_front_blob_manager(self.front) }.into()
    }

    fn ask_blob_manager(&self) -> Operation<Safety> {
        assessed(unsafe { crustacean_exclusion_query_ask_blob_manager(self.question, self.front) })
    }

    fn answer(self, safety: Safety) {
        let safe = match safety {
            Safety::Unsafe => 0,
            Safety::Safe => 1,
        };
        unsafe { crustacean_exclusion_query_answer(self.question, safe) };
    }
}

pub struct FlowMetrics(*mut RawMetrics);

impl Drop for FlowMetrics {
    fn drop(&mut self) {
        unsafe { crustacean_metrics_drop(self.0) };
    }
}

impl MetricsQuery for FlowQuestion {
    type Metrics = FlowMetrics;

    fn ask(&self) -> Option<Operation<FlowMetrics>> {
        let asked = unsafe { crustacean_metrics_query_ask(self.question, self.front) };
        unless_null(asked).map(|asked| {
            started(asked)
                .map_ok(|metrics| FlowMetrics(metrics as *mut RawMetrics))
                .boxed_local()
        })
    }

    fn answer(self, metrics: FlowMetrics) {
        unsafe { crustacean_metrics_query_answer(self.question, metrics.0) };
    }
}

pub struct FlowCommit {
    question: FlowQuestion,
    contents: RawCommit,
}

impl From<FlowQuestion> for FlowCommit {
    fn from(question: FlowQuestion) -> Self {
        let contents = unsafe { crustacean_commit_query_view(question.question) };
        Self { question, contents }
    }
}

impl Question for FlowCommit {
    fn refuse(self, fault: Fault) {
        self.question.refuse(fault);
    }
}

impl CommitQuery for FlowCommit {
    fn bytes(&self) -> i64 {
        self.contents.bytes
    }

    fn position(&self) -> Position {
        flagged(self.contents.leads, Position::First, Position::Anywhere)
    }

    fn standing(&self) -> Standing {
        flagged(self.contents.exempt, Standing::Exempt, Standing::Bound)
    }

    fn client(&self) -> Bytes {
        let client = unsafe { crustacean_commit_query_client(self.question.question) };
        Text::received(client).to_vec().into()
    }

    fn occupant(&self) -> Option<Occupant<'_>> {
        let tenant = self.contents.tenant;
        let prefix = unsafe { self.contents.prefix.as_slice() };
        (tenant != NO_TENANT).then_some(Occupant { tenant, prefix })
    }

    fn breach(&self, scope: Scope<'_>) -> Option<Breach<'_>> {
        let RawCommit {
            mutations,
            reads,
            writes,
            ..
        } = &self.contents;
        let (mutations, reads, writes) =
            unsafe { (mutations.as_slice(), reads.as_slice(), writes.as_slice()) };
        let interval = |range: &RawRange| unsafe { range.as_interval() };
        scope.breach(
            mutations
                .iter()
                .map(|mutation| unsafe { mutation.as_change() }),
            reads.iter().map(interval),
            writes.iter().map(interval),
        )
    }
}

fn minimum(since: i64) -> Option<Version> {
    Some(Version(since)).filter(|_| since != LATEST)
}

impl RawWish {
    unsafe fn wish(&self) -> Wish {
        Wish {
            tenant: Some(self.tenant).filter(|id| *id != NO_TENANT),
            since: minimum(self.since),
            begin: unsafe { self.begin.to_bytes() },
            end: (self.bounded != 0).then(|| unsafe { self.end.to_bytes() }),
            limit: self.limit,
            direction: flagged(self.downwards, Direction::Downwards, Direction::Upwards),
        }
    }
}

pub struct FlowLocationQuery {
    question: FlowQuestion,
    wish: Wish,
}

impl From<FlowQuestion> for FlowLocationQuery {
    fn from(question: FlowQuestion) -> Self {
        Self {
            wish: unsafe { crustacean_location_query_view(question.question).wish() },
            question,
        }
    }
}

impl Question for FlowLocationQuery {
    fn refuse(self, fault: Fault) {
        self.question.refuse(fault);
    }
}

impl LocationQuery<FlowContact> for FlowLocationQuery {
    fn wish(&self) -> &Wish {
        &self.wish
    }

    fn answer(self, locations: &[Location<FlowContact>]) {
        let hosts: Vec<Vec<RawHost>> = locations
            .iter()
            .map(|location| location.hosts.iter().map(RawHost::from).collect())
            .collect();
        let locations: Vec<RawLocation> = locations
            .iter()
            .zip(&hosts)
            .map(|(location, hosts)| RawLocation {
                begin: Items::from(location.begin.as_ref()),
                end: Items::from(location.end.as_ref()),
                hosts: Items::from(hosts.as_slice()),
            })
            .collect();
        let locations = Items::from(locations.as_slice());
        unsafe { crustacean_location_query_answer(self.question.question, locations) };
    }
}

pub struct FlowGranuleQuery {
    question: FlowQuestion,
    wish: Wish,
}

impl From<FlowQuestion> for FlowGranuleQuery {
    fn from(question: FlowQuestion) -> Self {
        Self {
            wish: unsafe { crustacean_granule_query_view(question.question).wish() },
            question,
        }
    }
}

impl Question for FlowGranuleQuery {
    fn refuse(self, fault: Fault) {
        self.question.refuse(fault);
    }
}

impl GranuleQuery for FlowGranuleQuery {
    fn wish(&self) -> &Wish {
        &self.wish
    }

    fn purpose(&self) -> Purpose {
        let outlines = unsafe { crustacean_granule_query_outlines(self.question.question) };
        flagged(outlines, Purpose::Outlining, Purpose::Reading)
    }

    fn answer(self, granules: Granules) {
        let found: Vec<_> = granules.found.iter().map(RawGranule::from).collect();
        let raw = RawGranules {
            found: Items::from(found.as_slice()),
            workers: Items::from(granules.workers.as_slice()),
            more: match granules.extent {
                Extent::Everything => 0,
                Extent::Part => 1,
            },
        };
        let FlowQuestion { question, front } = &self.question;
        unsafe { crustacean_granule_query_answer(*question, *front, raw) };
    }
}

pub struct FlowGranuleMap {
    map: *mut RawMap,
    front: *mut RawFront,
}

impl Drop for FlowGranuleMap {
    fn drop(&mut self) {
        unsafe { crustacean_granule_map_drop(self.map) };
    }
}

impl GranuleMap for FlowGranuleMap {
    fn open(&self) {
        unsafe { crustacean_granule_map_open(self.map, self.front) };
    }

    fn boundaries(&self, keys: &KeyRange, limit: i32, purpose: Purpose) -> Operation<Boundaries> {
        let outlines = match purpose {
            Purpose::Reading => 0,
            Purpose::Outlining => 1,
        };
        let operation =
            unsafe { crustacean_granule_map_boundaries(self.map, keys.into(), limit, outlines) };
        scanned(operation)
            .map_ok(|rows| {
                let (rows, extent) = match rows {
                    Rows::Complete(rows) => (rows, Extent::Everything),
                    Rows::Limited(rows) => (rows, Extent::Part),
                };
                let rows = rows.into_iter().map(|row| Row {
                    key: row.key,
                    value: row.value,
                });
                Boundaries {
                    rows: rows.collect(),
                    extent,
                }
            })
            .boxed_local()
    }

    fn worker(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        sought(unsafe { crustacean_granule_map_worker(self.map, key.into()) })
            .map_ok(|listing| listing.map(Bytes::from))
            .boxed_local()
    }
}

pub struct FlowCrew(*mut RawCrew);

impl Drop for FlowCrew {
    fn drop(&mut self) {
        unsafe { crustacean_crew_drop(self.0) };
    }
}

impl RemoteLogs for FlowCrew {
    fn recruitment(&self) -> Recruitment {
        let complete = unsafe { crustacean_crew_is_complete(self.0) };
        flagged(complete, Recruitment::Complete, Recruitment::Partial)
    }

    fn versions(&self) -> Vec<Operation<Version>> {
        (0..unsafe { crustacean_crew_size(self.0) })
            .map(|index| {
                started(unsafe { crustacean_crew_ask(self.0, index) })
                    .map_ok(|version| Version(version as i64))
                    .boxed_local()
            })
            .collect()
    }
}

#[derive(Clone)]
pub struct FlowProxy {
    front: NonNull<RawFront>,
    host: FlowHost,
    books: Rc<Books>,
}

impl FlowProxy {
    unsafe fn open(front: NonNull<RawFront>, whitelist: &Items<u8>) -> Self {
        let id = unsafe { crustacean_front_id(front.as_ptr()) };
        let host = FlowHost { id: id.into() };
        let whitelist = Whitelist::read(&host, unsafe { whitelist.as_slice() });
        Self {
            front,
            host,
            books: Rc::new(Books::new(whitelist)),
        }
    }

    fn question(&self, question: *mut RawQuestion) -> FlowQuestion {
        FlowQuestion {
            question,
            front: self.raw(),
        }
    }

    fn raw(&self) -> *mut RawFront {
        self.front.as_ptr()
    }

    fn asked<Q: From<FlowQuestion>>(
        &self,
        next: unsafe extern "C-unwind" fn(*mut RawFront) -> *mut RawOperation,
    ) -> Operation<Q> {
        let front = self.raw();
        started(unsafe { next(front) })
            .map_ok(move |question| {
                Q::from(FlowQuestion {
                    question: question as *mut RawQuestion,
                    front,
                })
            })
            .boxed_local()
    }
}

impl Proxy for FlowProxy {
    type Host = FlowHost;
    type World = FlowWorld;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn tuning(&self) -> Tuning {
        unsafe { crustacean_front_tuning(self.raw()) }
    }

    fn pace(&self) -> Pace {
        unsafe { crustacean_front_pace(self.raw()) }
    }

    fn store(&self) -> FlowWorld {
        let store = unsafe { crustacean_front_store(self.raw()) };
        unsafe { FlowWorld::new(store.cast::<Store>(), self.host.id) }
    }

    fn consult<T>(&self, read: impl FnOnce(&Catalog<FlowWorld>) -> T) -> T {
        let catalog = unsafe { crustacean_front_catalog(self.raw()) };
        read(unsafe { &*catalog.cast::<FlowCatalog>() })
    }

    fn books(&self) -> &Books {
        &self.books
    }

    fn recovery(&self) -> Recovery {
        unsafe { crustacean_front_recovery(self.raw()) }
    }

    fn changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_front_changed(self.raw()) })
    }

    fn ready(&self) -> Operation<()> {
        finished(unsafe { crustacean_front_ready(self.raw()) })
    }

    fn last_assigned(&self) -> Version {
        Version(unsafe { crustacean_front_last_assigned(self.raw()) })
    }

    fn version(&self) -> Version {
        Version(unsafe { crustacean_front_version(self.raw()) })
    }

    fn reached(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_front_reached(self.raw(), version.0) })
    }

    fn request_commit(&self) {
        unsafe { crustacean_front_request_commit(self.raw()) };
    }

    fn count(&self, meter: Meter) {
        unsafe { crustacean_front_count(self.raw(), meter) };
    }

    fn total(&self, meter: Meter) -> i64 {
        unsafe { crustacean_front_total(self.raw(), meter) }
    }

    fn adopt(&self, work: Operation<()>) {
        let work: *mut Operation<()> = Box::into_raw(Box::new(work));
        unsafe { crustacean_front_adopt(self.raw(), work.cast()) };
    }
}

impl TenantDesk for FlowProxy {
    type Query = FlowQuestion;

    fn next_tenant_query(&self) -> Operation<FlowQuestion> {
        self.asked(crustacean_front_next_tenant_query)
    }
}

impl LocationDesk for FlowProxy {
    type Query = FlowLocationQuery;

    fn next_location_query(&self) -> Operation<FlowLocationQuery> {
        self.asked(crustacean_front_next_location_query)
    }
}

impl GranuleDesk for FlowProxy {
    type Query = FlowGranuleQuery;
    type Map = FlowGranuleMap;

    fn next_granule_query(&self) -> Operation<FlowGranuleQuery> {
        self.asked(crustacean_front_next_granule_query)
    }

    fn closed_map(&self) -> FlowGranuleMap {
        FlowGranuleMap {
            map: unsafe { crustacean_granule_map_new() },
            front: self.raw(),
        }
    }

    fn knows_worker(&self, id: Uid) -> bool {
        unsafe { crustacean_front_knows_worker(self.raw(), id) != 0 }
    }

    fn meet_worker(&self, listing: &[u8]) -> Result<(), Fault> {
        unsafe { crustacean_front_meet_worker(self.raw(), listing.into()) }.finished()
    }
}

impl RejoinDesk for FlowProxy {
    type Query = FlowQuestion;

    fn next_rejoin_query(&self) -> Operation<FlowQuestion> {
        self.asked(crustacean_front_next_rejoin_query)
    }
}

impl MetricsDesk for FlowProxy {
    type Query = FlowQuestion;

    fn next_metrics_query(&self) -> Operation<FlowQuestion> {
        self.asked(crustacean_front_next_metrics_query)
    }
}

impl RemoteDesk for FlowProxy {
    type Logs = FlowCrew;

    fn remote_logs(&self) -> Option<FlowCrew> {
        let crew = unsafe { crustacean_front_remote_logs(self.raw()) };
        (!crew.is_null()).then(|| FlowCrew(crew))
    }

    fn pop_remotely(&self, through: Version) {
        unsafe { crustacean_front_pop_remotely(self.raw(), through.0) };
    }
}

impl CostDesk for FlowProxy {
    fn ratekeeper(&self) -> Option<Uid> {
        unsafe { crustacean_front_ratekeeper(self.raw()) }.into()
    }

    fn report_costs(&self) -> Operation<()> {
        finished(unsafe { crustacean_front_report_costs(self.raw()) })
    }
}

impl QuotaDesk for FlowProxy {
    fn distributor(&self) -> Option<Uid> {
        unsafe { crustacean_front_distributor(self.raw()) }.into()
    }

    fn tenants_over_quota(&self) -> Operation<HashSet<i64>> {
        started(unsafe { crustacean_front_tenants_over_quota(self.raw()) })
            .map_ok(|tenants| {
                let tenants = Text::received(tenants as *mut c_void);
                unsafe { tenants.unpacked() }.collect()
            })
            .boxed_local()
    }
}

impl BatchDesk for FlowProxy {
    type Query = FlowCommit;

    fn next_commit(&self) -> Operation<FlowCommit> {
        self.asked(crustacean_front_next_commit)
    }

    fn batch_interval(&self) -> f64 {
        unsafe { crustacean_front_batch_interval(self.raw()) }
    }

    fn held_bytes(&self) -> i64 {
        unsafe { crustacean_front_held_bytes(self.raw()) }
    }

    fn hold(&self, bytes: i64) {
        unsafe { crustacean_front_hold(self.raw(), bytes) };
    }

    fn welcome(&self, query: &FlowCommit) {
        unsafe { crustacean_front_welcome(self.raw(), query.question.question) };
    }

    fn lever(&self) -> Lever {
        let requested = unsafe { crustacean_front_is_commit_requested(self.raw()) };
        flagged(requested, Lever::Pulled, Lever::Resting)
    }

    fn lever_moved(&self) -> Operation<()> {
        finished(unsafe { crustacean_front_commit_requested(self.raw()) })
    }

    fn reset_lever(&self) {
        unsafe { crustacean_front_reset_request(self.raw()) };
    }

    fn commit(&self, batch: Batch<FlowCommit>) {
        let queries = batch.queries().iter();
        let queries: Vec<_> = queries.map(|query| query.question.question).collect();
        let queries = Items::from(queries.as_slice());
        unsafe { crustacean_front_commit(self.raw(), queries, batch.bytes()) };
    }
}

pub const STATE_END: Bytes = Bytes::from_static(b"\xff\xff");

impl StatePart for FlowQuestion {
    fn sequence(&self) -> i64 {
        unsafe { crustacean_state_part_sequence(self.question) }
    }

    fn place(&self) -> Place {
        let last = unsafe { crustacean_state_part_is_last(self.question) };
        flagged(last, Place::Last, Place::Within)
    }
}

impl StateDesk for FlowProxy {
    type Part = FlowQuestion;

    fn readiness(&self) -> Readiness {
        let ready = unsafe { crustacean_front_is_ready(self.raw()) };
        flagged(ready, Readiness::Ready, Readiness::Unready)
    }

    fn keep(&self, part: &FlowQuestion) {
        unsafe { crustacean_front_keep_state(self.raw(), part.question) };
    }

    fn pass_on(&self, part: FlowQuestion) {
        unsafe { crustacean_front_pass_on_state(self.raw(), part.question) };
    }

    fn system_ciphers(&self) -> Option<Operation<()>> {
        unless_null(unsafe { crustacean_front_system_ciphers(self.raw()) }).map(finished)
    }

    fn rows_from(&self, begin: &[u8]) -> Vec<Row> {
        let tuning = self.tuning();
        let limits = Limits {
            rows: tuning.restored_rows as usize,
            bytes: i64::from(tuning.restored_bytes),
        };
        let keys = KeyRange::new(Bytes::copy_from_slice(begin), STATE_END)
            .expect("the state ends after its last key");
        self.store().scan_some(&keys, limits)
    }

    fn restore(&self, rows: &[Row]) -> Result<(), Fault> {
        let sets = rows
            .iter()
            .map(|row| RawMutation::set(&row.key, &row.value));
        let mutations: Vec<_> = sets.collect();
        let mutations = Items::from(mutations.as_slice());
        let changes = rows.iter().map(|row| Change::Set {
            key: &row.key,
            value: &row.value,
        });
        let front = self.raw();
        let store = unsafe { crustacean_front_store(front) }.cast::<Store>();
        let world = unsafe { FlowWorld::applying(store, self.host.id, &mutations) };
        let catalog = unsafe { crustacean_front_catalog(front) }.cast::<FlowCatalog>();
        let viewer = Viewer::Proxy {
            catalog: unsafe { &mut *catalog.cast_mut() },
            attendant: &FlowAttendant(unsafe { crustacean_front_recovery_attendant(front) }),
            version: Version(0),
        };
        Application::new(&world, Occasion::Recovery, viewer, None)
            .apply(changes)
            .map(|_| ())
            .map_err(Fault::genuine)
    }

    fn restored(&self, restored: Restored) {
        let locked = match restored.lock {
            DatabaseLock::Open => 0,
            DatabaseLock::Locked => 1,
        };
        let versioned = i32::from(restored.metadata_version.is_some());
        let version = restored.metadata_version.unwrap_or_default();
        let version = Items::from(version.as_ref());
        unsafe { crustacean_front_restored(self.raw(), locked, versioned, version) };
    }
}

struct FlowBroadcast(*mut RawBroadcast);

impl Drop for FlowBroadcast {
    fn drop(&mut self) {
        unsafe { crustacean_broadcast_drop(self.0) };
    }
}

impl Broadcast for FlowBroadcast {
    fn listeners(&self) -> usize {
        unsafe { crustacean_broadcast_listeners(self.0) }
    }

    fn send(&self, relay: Relay) -> Operation<()> {
        let Relay { to, onwards } = relay;
        finished(unsafe { crustacean_broadcast_send(self.0, to, onwards.start, onwards.end) })
    }

    fn acknowledge(&self) {
        unsafe { crustacean_broadcast_acknowledge(self.0) };
    }
}

impl Census for FlowProxy {
    fn count_clients_anew(&self) -> i64 {
        unsafe { crustacean_front_count_clients_anew(self.raw()) }
    }
}

fn told(operation: *mut RawOperation) -> Operation<Tidings> {
    started(operation)
        .map(|told| {
            let text = Text::received(told? as *mut c_void);
            unsafe { text.unpacked::<RawTidings>() }
                .next()
                .map(Tidings::from)
                .ok_or_else(|| Fault::violated("idempotency tidings are complete"))
        })
        .boxed_local()
}

impl IdempotencyDesk for FlowProxy {
    fn next_expired(&self) -> Operation<Tidings> {
        told(unsafe { crustacean_front_next_expired(self.raw()) })
    }

    fn next_expected(&self) -> Operation<Tidings> {
        told(unsafe { crustacean_front_next_expected(self.raw()) })
    }

    fn clear_idempotency_ids(&self, key: IdempotencyKey) {
        let IdempotencyKey { version, batch } = key;
        unsafe { crustacean_front_clear_idempotency_ids(self.raw(), version.0, batch) };
    }
}

impl SnapDesk for FlowProxy {
    fn distribute_snapshot(&self, payload: &[u8], id: Uid) -> Option<Operation<()>> {
        let asked = unsafe { crustacean_front_distribute_snapshot(self.raw(), payload.into(), id) };
        unless_null(asked).map(finished)
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_proxy_open(
    front: NonNull<RawFront>,
    whitelist: Items<u8>,
) -> *mut FlowProxy {
    Box::into_raw(Box::new(unsafe { FlowProxy::open(front, &whitelist) }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_proxy_close(proxy: *mut FlowProxy) {
    drop(unsafe { Box::from_raw(proxy) });
}

#[exported]
pub extern "C-unwind" fn crustacean_proxy_last_pop(proxy: &FlowProxy) -> i64 {
    proxy.books.pops.borrow().last().0
}

const OLDEST_DISCARDED: i32 = 1;

#[exported]
pub extern "C-unwind" fn crustacean_proxy_record_pop(
    proxy: &FlowProxy,
    committed: i64,
    popped: i64,
    capacity: usize,
) -> i32 {
    let mut pops = proxy.books.pops.borrow_mut();
    match pops.record(Version(committed), Version(popped), capacity) {
        Recorded::OldestDiscarded => OLDEST_DISCARDED,
        Recorded::Nothing | Recorded::Kept => 0,
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_proxy_serve_tenant_ids(
    proxy: &FlowProxy,
    completion: RawCompletion,
) -> u64 {
    completion.run(serve::<_, TenantIdService>(proxy.clone()))
}

#[exported]
pub extern "C-unwind" fn crustacean_proxy_serve_locations(
    proxy: &FlowProxy,
    completion: RawCompletion,
) -> u64 {
    completion.run(serve::<_, LocationService>(proxy.clone()))
}

#[exported]
pub extern "C-unwind" fn crustacean_proxy_serve_granules(
    proxy: &FlowProxy,
    completion: RawCompletion,
) -> u64 {
    completion.run(serve::<_, GranuleService>(proxy.clone()))
}

#[exported]
pub extern "C-unwind" fn crustacean_proxy_serve_rejoins(
    proxy: &FlowProxy,
    completion: RawCompletion,
) -> u64 {
    completion.run(serve_rejoins(proxy.clone()))
}

#[exported]
pub extern "C-unwind" fn crustacean_proxy_relay_metrics(
    proxy: &FlowProxy,
    completion: RawCompletion,
) -> u64 {
    completion.run(relay_metrics(proxy.clone()))
}

#[exported]
pub extern "C-unwind" fn crustacean_proxy_follow_remote_logs(
    proxy: &FlowProxy,
    completion: RawCompletion,
) -> u64 {
    completion.run(follow_remote_logs(proxy.clone()))
}

#[exported]
pub extern "C-unwind" fn crustacean_proxy_report_costs(
    proxy: &FlowProxy,
    completion: RawCompletion,
) -> u64 {
    completion.run(correspond::<_, CostReports>(proxy.clone()))
}

#[exported]
pub extern "C-unwind" fn crustacean_proxy_learn_quotas(
    proxy: &FlowProxy,
    completion: RawCompletion,
) -> u64 {
    completion.run(correspond::<_, QuotaReports>(proxy.clone()))
}

#[exported]
pub extern "C-unwind" fn crustacean_proxy_log_burstiness(
    proxy: &FlowProxy,
    completion: RawCompletion,
) -> u64 {
    completion.run(log_burstiness(proxy.clone()))
}

#[exported]
pub extern "C-unwind" fn crustacean_proxy_expire_idempotency_ids(
    proxy: &FlowProxy,
    completion: RawCompletion,
) -> u64 {
    completion.run(expire_idempotency_ids(proxy.clone()))
}

#[exported]
pub extern "C-unwind" fn crustacean_proxy_batch_commits(
    proxy: &FlowProxy,
    rules: Rules,
    completion: RawCompletion,
) -> u64 {
    completion.run(batch_commits(proxy.clone(), rules))
}

#[exported]
pub extern "C-unwind" fn crustacean_proxy_receive_state(
    proxy: &FlowProxy,
    part: *mut RawQuestion,
    completion: RawCompletion,
) -> u64 {
    completion.run(receive_state(proxy.clone(), proxy.question(part)))
}

#[exported]
pub extern "C-unwind" fn crustacean_broadcast_run(
    message: *mut RawBroadcast,
    fanout: usize,
    replies: i32,
    completion: RawCompletion,
) -> u64 {
    let receipt = flagged(replies, Receipt::Expected, Receipt::Omitted);
    completion.run(broadcast(FlowBroadcast(message), fanout, receipt))
}

#[exported]
pub extern "C-unwind" fn crustacean_proxy_take_snapshot(
    proxy: &FlowProxy,
    question: *mut RawQuestion,
    completion: RawCompletion,
) -> u64 {
    completion.run(take_snapshot(proxy.clone(), proxy.question(question)))
}

#[exported]
pub extern "C-unwind" fn crustacean_proxy_check_exclusion(
    proxy: &FlowProxy,
    question: *mut RawQuestion,
    completion: RawCompletion,
) -> u64 {
    completion.run(check_exclusion(proxy.clone(), proxy.question(question)))
}
