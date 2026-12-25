use crustacean_exported::exported;
use std::{collections::BTreeSet, ffi::c_void, future::pending, rc::Rc};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
    tasks::TaskId,
};
use crustacean_shard_movement::{
    cuts::{Cut, Knowledge, Piece},
    identity::Id,
    limits::{Bounds, Limits},
    metrics::Metrics,
    ownership::Tenure,
    partition::span,
    patrol::{Average, Desk, Patrol, Tenant},
    survey::Reading,
    surveys::{HottestQuery, ListQuery, MetricsQuery, Surveyor},
    team::{Side, Team},
    territory::{Change, HotRange, Novelty, Residence, ShardTasks, Territory, TrackerTuning, Wish},
    tracker::{Relief, ShardTracker},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::{Items, Span},
    queue::shared,
    relocations::keep_range,
    shards::{RawTeam, SpanVisitor, TenureVisitor},
};

const END: &[u8] = b"\xff\xff";

#[repr(C)]
pub struct RawTracking {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct RawRequest {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawReading {
    measured: i32,
    pieces: i32,
    metrics: Metrics,
}

#[repr(C)]
struct RawTasks {
    watching: u64,
    measuring: u64,
    checking: u64,
}

#[repr(C)]
struct RawSummary {
    begin: Items<u8>,
    bytes: i64,
    bytes_written: i64,
}

#[repr(C)]
struct RawHotShard {
    keys: Span,
    metrics: Metrics,
}

#[repr(C)]
pub struct RawPiece {
    keys: Span,
    measured: i32,
}

#[repr(C)]
pub struct CutVisitor {
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, Span, Items<Items<u8>>),
}

unsafe extern "C-unwind" {
    fn crustacean_random_id() -> Id;
    fn crustacean_tracking_close(tracking: *mut RawTracking);
    fn crustacean_tracking_withdrawn(tracking: *mut RawTracking) -> i32;
    fn crustacean_tracking_opened(tracking: *mut RawTracking) -> i32;
    fn crustacean_tracking_open(tracking: *mut RawTracking);
    fn crustacean_tracking_admit(tracking: *mut RawTracking);
    fn crustacean_tracking_opening(tracking: *mut RawTracking) -> *mut RawOperation;
    fn crustacean_tracking_shard_size(tracking: *mut RawTracking) -> i64;
    fn crustacean_tracking_resize(tracking: *mut RawTracking, bytes: i64);
    fn crustacean_tracking_resizing(tracking: *mut RawTracking) -> *mut RawOperation;
    fn crustacean_tracking_unhealthy(tracking: *mut RawTracking) -> i32;
    fn crustacean_tracking_health_change(tracking: *mut RawTracking) -> *mut RawOperation;
    fn crustacean_tracking_read(
        tracking: *mut RawTracking,
        keys: Span,
        bounds: *const Bounds,
        pieces: i32,
    ) -> *mut RawOperation;
    fn crustacean_reading_take(reading: u64) -> RawReading;
    fn crustacean_tracking_split_points(
        tracking: *mut RawTracking,
        keys: Span,
        limit: *const Metrics,
        estimate: *const Metrics,
    ) -> *mut RawOperation;
    fn crustacean_split_points_take(
        points: u64,
        context: *mut c_void,
        visit: extern "C-unwind" fn(*mut c_void, Items<u8>),
    );
    fn crustacean_tracking_hot_ranges(tracking: *mut RawTracking, keys: Span) -> *mut RawOperation;
    fn crustacean_hot_ranges_take(
        ranges: u64,
        context: *mut c_void,
        visit: extern "C-unwind" fn(*mut c_void, Span, f64, f64),
    );
    fn crustacean_tracking_relocate(
        tracking: *mut RawTracking,
        keys: Span,
        motive: i32,
        cause: i32,
    );
    fn crustacean_tracking_fail(tracking: *mut RawTracking, fault: Outcome);
    fn crustacean_tracking_define(tracking: *mut RawTracking, shard: Span);
    fn crustacean_tracking_shards_of(
        tracking: *mut RawTracking,
        team: RawTeam,
        visitor: SpanVisitor,
    );
    fn crustacean_tracking_tenure(tracking: *mut RawTracking, keys: Span, visitor: TenureVisitor);
    fn crustacean_tracking_must_leave(
        tracking: *mut RawTracking,
        keys: Span,
        new: *const Metrics,
        old: *const Metrics,
        novelty: Novelty,
    ) -> i32;
    fn crustacean_tracking_share_tenant(
        tracking: *mut RawTracking,
        shard: Span,
        neighbour: Span,
    ) -> i32;
    fn crustacean_tracking_adopt(tracking: *mut RawTracking, shard: Span, tasks: RawTasks);
    fn crustacean_request_close(request: *mut RawRequest);
    fn crustacean_average_answer(request: *mut RawRequest, bytes: i64);
    fn crustacean_metrics_answer(
        request: *mut RawRequest,
        metrics: *const Metrics,
        outcome: Outcome,
    );
    fn crustacean_hottest_answer(
        request: *mut RawRequest,
        shards: Items<RawHotShard>,
        least: f64,
        most: f64,
        outcome: Outcome,
    );
    fn crustacean_list_answer(
        request: *mut RawRequest,
        shards: Items<RawSummary>,
        outcome: Outcome,
    );
    fn crustacean_tenant_answer(request: *mut RawRequest);
}

pub struct Request(pub *mut RawRequest);

impl Request {
    pub fn raw(&self) -> *mut RawRequest {
        self.0
    }
}

impl Drop for Request {
    fn drop(&mut self) {
        unsafe { crustacean_request_close(self.0) };
    }
}

struct Tracking {
    raw: *mut RawTracking,
    host: FlowHost,
    tuning: TrackerTuning,
    configured: BTreeSet<Bytes>,
}

impl Drop for Tracking {
    fn drop(&mut self) {
        unsafe { crustacean_tracking_close(self.raw) };
    }
}

#[derive(Clone)]
pub struct FlowTerritory(Rc<Tracking>);

impl Hosted for FlowTerritory {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

extern "C-unwind" fn keep_point(context: *mut c_void, point: Items<u8>) {
    let point = unsafe { point.to_bytes() };
    unsafe { &mut *context.cast::<Vec<Bytes>>() }.push(point);
}

extern "C-unwind" fn keep_tenure(
    context: *mut c_void,
    _keys: Span,
    owners: Items<RawTeam>,
    previous: Items<RawTeam>,
) {
    let [owners, previous] = [owners, previous].map(|teams| unsafe { teams.teams() });
    unsafe { *context.cast::<Tenure>() = Tenure { owners, previous } };
}

extern "C-unwind" fn keep_hot_range(
    context: *mut c_void,
    keys: Span,
    density: f64,
    bandwidth: f64,
) {
    let keys = unsafe { keys.to_range() };
    unsafe { &mut *context.cast::<Vec<HotRange>>() }.push(HotRange {
        keys,
        density,
        bandwidth,
    });
}

pub fn reading(operation: *mut RawOperation) -> Operation<Reading> {
    started(operation)
        .map_ok(|reading| {
            let reading = unsafe { crustacean_reading_take(reading) };
            match reading.measured {
                0 => Reading::Fragmented(reading.pieces),
                _ => Reading::Measured(reading.metrics),
            }
        })
        .boxed_local()
}

impl Territory for FlowTerritory {
    fn tuning(&self) -> &TrackerTuning {
        &self.0.tuning
    }

    fn random_id(&self) -> Id {
        unsafe { crustacean_random_id() }
    }

    fn is_withdrawn(&self) -> bool {
        unsafe { crustacean_tracking_withdrawn(self.0.raw) != 0 }
    }

    fn is_open(&self) -> bool {
        unsafe { crustacean_tracking_opened(self.0.raw) != 0 }
    }

    fn open(&self) {
        unsafe { crustacean_tracking_open(self.0.raw) };
    }

    fn admit_requests(&self) {
        unsafe { crustacean_tracking_admit(self.0.raw) };
    }

    fn opening(&self) -> Operation<()> {
        finished(unsafe { crustacean_tracking_opening(self.0.raw) })
    }

    fn shard_size(&self) -> Option<i64> {
        let size = unsafe { crustacean_tracking_shard_size(self.0.raw) };
        (size >= 0).then_some(size)
    }

    fn resize(&self, bytes: i64) {
        unsafe { crustacean_tracking_resize(self.0.raw, bytes) };
    }

    fn resizing(&self) -> Operation<()> {
        finished(unsafe { crustacean_tracking_resizing(self.0.raw) })
    }

    fn lacks_healthy_teams(&self) -> bool {
        unsafe { crustacean_tracking_unhealthy(self.0.raw) != 0 }
    }

    fn healthy_teams_change(&self) -> Operation<()> {
        finished(unsafe { crustacean_tracking_health_change(self.0.raw) })
    }

    fn read_metrics(&self, keys: &KeyRange, bounds: &Bounds, pieces: i32) -> Operation<Reading> {
        reading(unsafe { crustacean_tracking_read(self.0.raw, Span::from(keys), bounds, pieces) })
    }

    fn split_points(
        &self,
        keys: &KeyRange,
        limit: &Metrics,
        estimate: &Metrics,
    ) -> Operation<Vec<Bytes>> {
        started(unsafe {
            crustacean_tracking_split_points(self.0.raw, Span::from(keys), limit, estimate)
        })
        .map_ok(|reply| {
            let mut points: Vec<Bytes> = Vec::new();
            let context = (&raw mut points).cast();
            unsafe { crustacean_split_points_take(reply, context, keep_point) };
            points
        })
        .boxed_local()
    }

    fn hot_ranges(&self, keys: &KeyRange) -> Operation<Vec<HotRange>> {
        started(unsafe { crustacean_tracking_hot_ranges(self.0.raw, Span::from(keys)) })
            .map_ok(|reply| {
                let mut ranges: Vec<HotRange> = Vec::new();
                let context = (&raw mut ranges).cast();
                unsafe { crustacean_hot_ranges_take(reply, context, keep_hot_range) };
                ranges
            })
            .boxed_local()
    }

    fn relocate(&self, wish: Wish) {
        let (motive, cause) = (wish.motive as i32, wish.cause as i32);
        unsafe { crustacean_tracking_relocate(self.0.raw, Span::from(wish.keys), motive, cause) };
    }

    fn fail(&self, fault: Fault) {
        unsafe { crustacean_tracking_fail(self.0.raw, Outcome::from(fault)) };
    }

    fn define(&self, shard: &KeyRange) {
        unsafe { crustacean_tracking_define(self.0.raw, Span::from(shard)) };
    }

    fn shards_of(&self, team: &Team) -> Vec<KeyRange> {
        let mut shards: Vec<KeyRange> = Vec::new();
        let visitor = SpanVisitor::new((&raw mut shards).cast(), keep_range);
        unsafe { crustacean_tracking_shards_of(self.0.raw, RawTeam::from(team), visitor) };
        shards
    }

    fn tenure(&self, keys: &KeyRange) -> Tenure {
        let mut tenure = Tenure::default();
        let visitor = TenureVisitor::new((&raw mut tenure).cast(), keep_tenure);
        unsafe { crustacean_tracking_tenure(self.0.raw, Span::from(keys), visitor) };
        tenure
    }

    fn residence(&self, change: Change) -> Residence {
        let keys = Span::from(change.keys);
        let (new, old) = (&change.new, &change.old);
        let novelty = change.novelty;
        match unsafe { crustacean_tracking_must_leave(self.0.raw, keys, new, old, novelty) } {
            0 => Residence::Stays,
            _ => Residence::MustLeave,
        }
    }

    fn configured(&self, key: &Bytes) -> KeyRange {
        let starts = &self.0.configured;
        let begin = starts.range::<Bytes, _>(..=key).next_back();
        let mut later = starts
            .range::<Bytes, _>(key..)
            .skip_while(|start| *start == key);
        span(
            begin.expect("the first key is configured"),
            later.next().unwrap_or(&Bytes::from_static(END)),
        )
    }

    fn configured_starts(&self) -> Vec<Bytes> {
        self.0.configured.iter().cloned().collect()
    }

    fn share_tenant(&self, shard: &KeyRange, neighbour: &KeyRange) -> bool {
        let (shard, neighbour) = (Span::from(shard), Span::from(neighbour));
        unsafe { crustacean_tracking_share_tenant(self.0.raw, shard, neighbour) != 0 }
    }

    fn adopt(&self, shard: &KeyRange, tasks: ShardTasks) {
        let tasks = RawTasks {
            watching: tasks.watching.0,
            measuring: tasks.measuring.0,
            checking: tasks.checking.map_or(0, |TaskId(task)| task),
        };
        unsafe { crustacean_tracking_adopt(self.0.raw, Span::from(shard), tasks) };
    }
}

pub struct Station {
    tracker: Rc<ShardTracker<FlowTerritory>>,
    desk: Rc<Desk>,
}

struct Estate(Rc<Station>);

impl Drop for Estate {
    fn drop(&mut self) {
        self.0.tracker.dismiss();
    }
}

unsafe fn keys_of(keys: &Items<Items<u8>>) -> impl Iterator<Item = Bytes> {
    unsafe { keys.as_slice() }
        .iter()
        .map(|key| unsafe { key.to_bytes() })
}

unsafe fn hottest_query(
    shards: &Items<Span>,
    least_reads: f64,
    most_reads: f64,
    request: *mut RawRequest,
) -> HottestQuery {
    let request = Request(request);
    HottestQuery {
        shards: unsafe { shards.as_slice() }
            .iter()
            .map(|keys| unsafe { keys.to_range() })
            .collect(),
        least_reads,
        most_reads,
        answer: Box::new(move |found| {
            let outcome = Outcome::from(found.as_ref().map(|_| 0).map_err(|fault| *fault));
            let found = found.unwrap_or_default();
            let shards: Vec<RawHotShard> = found
                .shards
                .iter()
                .map(|shard| RawHotShard {
                    keys: Span::from(&shard.keys),
                    metrics: shard.metrics,
                })
                .collect();
            let shards = Items::from(shards.as_slice());
            let (least, most) = (found.least_reads, found.most_reads);
            unsafe { crustacean_hottest_answer(request.raw(), shards, least, most, outcome) };
        }),
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_station_open(
    tracking: *mut RawTracking,
    tuning: *const TrackerTuning,
    id: Id,
    configured: Items<Items<u8>>,
) -> *const Station {
    let territory = FlowTerritory(Rc::new(Tracking {
        raw: tracking,
        host: FlowHost { id: id.0 },
        tuning: unsafe { *tuning },
        configured: unsafe { keys_of(&configured) }.collect(),
    }));
    Rc::into_raw(Rc::new(Station {
        tracker: ShardTracker::new(territory),
        desk: Rc::default(),
    }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_station_guard(
    station: *const Station,
    completion: RawCompletion,
) -> u64 {
    let estate = Estate(unsafe { Rc::from_raw(station) });
    completion.run(async move {
        let outcome: Result<(), Fault> = pending().await;
        drop(estate);
        outcome
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_station_run(
    station: *const Station,
    supply: *mut RawOperation,
    starts: Items<Items<u8>>,
    completion: RawCompletion,
) -> u64 {
    let station = unsafe { shared(station) };
    let starts = unsafe { keys_of(&starts) }.collect();
    let patrol = Patrol::new(
        station.tracker.clone(),
        station.desk.clone(),
        finished(supply),
    );
    completion.run(patrol.run(starts))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_station_average(
    station: *const Station,
    request: *mut RawRequest,
) {
    let request = Request(request);
    unsafe { shared(station) }.desk.averages.send(Average {
        answer: Box::new(move |bytes| unsafe { crustacean_average_answer(request.raw(), bytes) }),
    });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_station_measure(
    station: *const Station,
    keys: Span,
    request: *mut RawRequest,
) {
    let request = Request(request);
    unsafe { shared(station) }.desk.metrics.send(MetricsQuery {
        keys: unsafe { keys.to_range() },
        answer: Box::new(move |total| {
            let outcome = Outcome::from(total.map(|_| 0));
            let total = total.unwrap_or_default();
            unsafe { crustacean_metrics_answer(request.raw(), &total, outcome) };
        }),
    });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_station_rank(
    station: *const Station,
    shards: Items<Span>,
    least: f64,
    most: f64,
    request: *mut RawRequest,
) {
    let query = unsafe { hottest_query(&shards, least, most, request) };
    unsafe { shared(station) }.desk.hottest.send(query);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_station_rank_now(
    station: *const Station,
    shards: Items<Span>,
    least: f64,
    most: f64,
    request: *mut RawRequest,
    completion: RawCompletion,
) -> u64 {
    let query = unsafe { hottest_query(&shards, least, most, request) };
    let station = unsafe { Rc::from_raw(station) };
    completion.run(Surveyor(station.tracker.clone()).rank(query))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_station_list(
    station: *const Station,
    keys: Span,
    limit: i32,
    request: *mut RawRequest,
) {
    let request = Request(request);
    unsafe { shared(station) }.desk.lists.send(ListQuery {
        keys: unsafe { keys.to_range() },
        limit: limit.max(1) as usize,
        answer: Box::new(move |found| {
            let outcome = Outcome::from(found.as_ref().map(|_| 0).map_err(|fault| *fault));
            let shards: Vec<RawSummary> = found
                .iter()
                .flatten()
                .map(|shard| RawSummary {
                    begin: Items::from(shard.keys.begin().as_ref()),
                    bytes: shard.metrics.bytes,
                    bytes_written: shard.metrics.bytes_written,
                })
                .collect();
            let shards = Items::from(shards.as_slice());
            unsafe { crustacean_list_answer(request.raw(), shards, outcome) };
        }),
    });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_station_relieve(
    station: *const Station,
    server: Id,
    teams: Items<RawTeam>,
    primary: i32,
) {
    let relief = Relief {
        server,
        teams: unsafe { teams.teams() },
        side: match primary {
            0 => Side::Remote,
            _ => Side::Primary,
        },
    };
    unsafe { shared(station) }.desk.reliefs.send(relief);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_station_welcome(
    station: *const Station,
    tenant: Span,
    request: *mut RawRequest,
) {
    let request = Request(request);
    unsafe { shared(station) }.desk.tenants.send(Tenant {
        keys: unsafe { tenant.to_range() },
        answer: Box::new(move || unsafe { crustacean_tenant_answer(request.raw()) }),
    });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_station_restart(station: *const Station, keys: Span) {
    let keys = unsafe { keys.to_range() };
    unsafe { shared(station) }.desk.restarts.send(keys);
}

#[exported]
pub extern "C-unwind" fn crustacean_limits_shard_size(limits: &Limits, database_bytes: f64) -> i64 {
    limits.shard_size(database_bytes)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_limits_shard_bounds(
    limits: &Limits,
    shard: Span,
    shard_size: i64,
) -> Bounds {
    limits.shard_bounds(&unsafe { shard.to_range() }, shard_size)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cuts(
    tenant: Span,
    first: RawPiece,
    last: RawPiece,
    visitor: CutVisitor,
) {
    let tenant = unsafe { tenant.to_range() };
    let [first, last] = [first, last].map(|piece| Piece {
        keys: unsafe { piece.keys.to_range() },
        knowledge: match piece.measured {
            0 => Knowledge::Unmeasured,
            _ => Knowledge::Measured,
        },
    });
    Cut::isolating(&tenant, &first, &last)
        .iter()
        .for_each(|cut| {
            let lines: Vec<Items<u8>> = cut
                .lines
                .iter()
                .map(|line| Items::from(line.as_ref()))
                .collect();
            (visitor.visit)(
                visitor.context,
                Span::from(&cut.shard),
                Items::from(lines.as_slice()),
            );
        });
}
