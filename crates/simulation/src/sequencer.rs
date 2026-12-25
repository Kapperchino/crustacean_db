use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use crustacean_core::{key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_resolver::split::{Edge, Split, SplitRequest};
use crustacean_runtime::{
    call::{Answer, Call},
    host::Operation,
};
use crustacean_sequencer::{
    assignment::{Assignment, AssignmentRequest, ProxyId, RequestNumber},
    balancer::{Balance, Resolver},
    committed::{Lock, Report, Snapshot},
    layout::Move,
    pace::{Drift, Pace, Reading},
    sequencer::{Meter, Metric, Recovery, ReportAnswer, Sequencer, Settings},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    calls::{Caller, RawCall, arrivals},
    flow::{RawCompletion, RawOperation, started},
    host::FlowHost,
    memory::{Items, Span},
    queue::shared,
};

type Server = Sequencer<FlowHost, Master, FlowResolver>;
type RawResolver = c_void;
type RawSplitReply = c_void;

#[repr(C)]
struct RawAssignmentRequest {
    proxy: [u64; 2],
    number: u64,
    processed: u64,
}

#[repr(C)]
struct RawMove {
    range: Span,
    to: i32,
}

impl From<&Move> for RawMove {
    fn from(change: &Move) -> Self {
        Self {
            range: Span::from(&change.range),
            to: change.to.0 as i32,
        }
    }
}

#[repr(C)]
struct RawAssignment {
    number: u64,
    previous: i64,
    version: i64,
    changed_since: i64,
    moves: Items<RawMove>,
}

#[repr(C)]
struct RawLive {
    version: i64,
    known_committed: i64,
    locked: i32,
    has_metadata_version: i32,
    metadata_version: Items<u8>,
}

#[repr(C)]
struct RawReport {
    live: RawLive,
    ordered: i32,
    previous: i64,
}

#[repr(C)]
struct RawRecovery {
    first_version: i64,
    last_epoch_end: i64,
    epoch: i64,
    has_epoch: i32,
    primary_locality: i32,
    proxies: usize,
    resolvers: usize,
}

#[repr(C)]
struct RawSplitRequest {
    range: Span,
    amount: i64,
    front: i32,
}

#[repr(C)]
struct RawSplit {
    key: Items<u8>,
    used: i64,
}

unsafe extern "C-unwind" {
    fn crustacean_master_count(master: *mut c_void, metric: u32, seconds: f64);
    fn crustacean_version_request(call: *mut RawCall) -> RawAssignmentRequest;
    fn crustacean_version_reply(call: *mut RawCall, assignment: RawAssignment);
    fn crustacean_live_reply(call: *mut RawCall, live: RawLive);
    fn crustacean_report_view(call: *mut RawCall) -> RawReport;
    fn crustacean_report_supersede(call: *mut RawCall, superseded: i64);
    fn crustacean_report_reply(call: *mut RawCall);
    fn crustacean_recovery_view(call: *mut RawCall) -> RawRecovery;
    fn crustacean_recovery_proxy(call: *mut RawCall, index: usize, id: *mut u64);
    fn crustacean_recovery_resolver(call: *mut RawCall, index: usize) -> *mut RawResolver;
    fn crustacean_recovery_reply(call: *mut RawCall);
    fn crustacean_resolver_drop(resolver: *mut RawResolver);
    fn crustacean_resolver_load(resolver: *mut RawResolver) -> *mut RawOperation;
    fn crustacean_resolver_split(
        resolver: *mut RawResolver,
        request: RawSplitRequest,
    ) -> *mut RawOperation;
    fn crustacean_split_view(split: *const RawSplitReply) -> RawSplit;
    fn crustacean_split_drop(split: *mut RawSplitReply);
}

pub struct Master(*mut c_void);

impl Meter for Master {
    fn count(&self, metric: Metric) {
        let (code, seconds) = match metric {
            Metric::AssignmentRequest => (0, 0.0),
            Metric::SnapshotRequest => (1, 0.0),
            Metric::Report => (2, 0.0),
            Metric::PromptReport => (3, 0.0),
            Metric::DelayedReport { seconds } => (4, seconds),
        };
        unsafe { crustacean_master_count(self.0, code, seconds) };
    }
}

struct AssignmentCaller(Caller);

impl AssignmentCaller {
    fn open(caller: Caller) -> Call<AssignmentRequest, Self> {
        let request = unsafe { crustacean_version_request(caller.raw()) };
        Call {
            question: AssignmentRequest {
                proxy: ProxyId(request.proxy),
                number: RequestNumber(request.number),
                processed: RequestNumber(request.processed),
            },
            answer: Self(caller),
        }
    }
}

impl Answer<Assignment> for AssignmentCaller {
    fn send(self, assignment: Assignment) {
        let moves: Vec<RawMove> = assignment.changes.moves.iter().map(RawMove::from).collect();
        let raw = RawAssignment {
            number: assignment.number.0,
            previous: assignment.previous.0,
            version: assignment.version.0,
            changed_since: assignment.changes.since.0,
            moves: Items::from(moves.as_slice()),
        };
        unsafe { crustacean_version_reply(self.0.raw(), raw) };
    }

    fn withhold(self) {
        self.0.withhold();
    }
}

struct SnapshotCaller(Caller);

impl SnapshotCaller {
    fn open(caller: Caller) -> Call<(), Self> {
        Call {
            question: (),
            answer: Self(caller),
        }
    }
}

impl Answer<Snapshot> for SnapshotCaller {
    fn send(self, snapshot: Snapshot) {
        let live = RawLive {
            version: snapshot.version.0,
            known_committed: snapshot.known_committed.0,
            locked: i32::from(snapshot.lock == Lock::Locked),
            has_metadata_version: i32::from(snapshot.metadata_version.is_some()),
            metadata_version: Items::from(snapshot.metadata_version.as_deref().unwrap_or_default()),
        };
        unsafe { crustacean_live_reply(self.0.raw(), live) };
    }

    fn withhold(self) {
        self.0.withhold();
    }
}

struct ReportCaller(Caller);

impl ReportCaller {
    fn open(caller: Caller) -> Call<Report, Self> {
        let RawReport {
            live,
            ordered,
            previous,
        } = unsafe { crustacean_report_view(caller.raw()) };
        Call {
            question: Report {
                version: Version(live.version),
                lock: match live.locked {
                    0 => Lock::Unlocked,
                    _ => Lock::Locked,
                },
                metadata_version: (live.has_metadata_version != 0)
                    .then(|| unsafe { live.metadata_version.to_bytes() }),
                known_committed: Version(live.known_committed),
                after: (ordered != 0).then_some(Version(previous)),
            },
            answer: Self(caller),
        }
    }
}

impl Answer<()> for ReportCaller {
    fn send(self, (): ()) {
        unsafe { crustacean_report_reply(self.0.raw()) };
    }

    fn withhold(self) {
        self.0.withhold();
    }
}

impl ReportAnswer for ReportCaller {
    fn supersede(&self, version: Version) {
        unsafe { crustacean_report_supersede(self.0.raw(), version.0) };
    }
}

struct RecoveryCaller(Caller);

impl RecoveryCaller {
    fn open(caller: Caller) -> Call<Recovery<FlowResolver>, Self> {
        let raw = unsafe { crustacean_recovery_view(caller.raw()) };
        let proxy = |index| {
            let mut id = [0; 2];
            unsafe { crustacean_recovery_proxy(caller.raw(), index, id.as_mut_ptr()) };
            ProxyId(id)
        };
        let resolver = |index| {
            let resolver = unsafe { crustacean_recovery_resolver(caller.raw(), index) };
            FlowResolver(NonNull::new(resolver).expect("the resolver was copied"))
        };
        Call {
            question: Recovery {
                first_version: Version(raw.first_version),
                last_epoch_end: Version(raw.last_epoch_end),
                epoch: (raw.has_epoch != 0).then_some(Version(raw.epoch)),
                primary_locality: raw.primary_locality as i8,
                proxies: (0..raw.proxies).map(proxy).collect(),
                resolvers: (0..raw.resolvers).map(resolver).collect(),
            },
            answer: Self(caller),
        }
    }
}

impl Answer<()> for RecoveryCaller {
    fn send(self, (): ()) {
        unsafe { crustacean_recovery_reply(self.0.raw()) };
    }

    fn withhold(self) {
        self.0.withhold();
    }
}

pub struct FlowResolver(NonNull<RawResolver>);

impl Drop for FlowResolver {
    fn drop(&mut self) {
        unsafe { crustacean_resolver_drop(self.0.as_ptr()) };
    }
}

impl Resolver for FlowResolver {
    fn load(&self) -> Operation<i64> {
        started(unsafe { crustacean_resolver_load(self.0.as_ptr()) })
            .map_ok(|load| load as i64)
            .boxed_local()
    }

    fn split(&self, request: &SplitRequest) -> Operation<Split> {
        let raw = RawSplitRequest {
            range: Span::from(&request.range),
            amount: request.amount,
            front: i32::from(request.edge == Edge::Front),
        };
        started(unsafe { crustacean_resolver_split(self.0.as_ptr(), raw) })
            .map_ok(|reply| SplitReply(reply as *mut RawSplitReply).read())
            .boxed_local()
    }
}

struct SplitReply(*mut RawSplitReply);

impl SplitReply {
    fn read(&self) -> Split {
        let split = unsafe { crustacean_split_view(self.0) };
        Split {
            key: unsafe { split.key.to_bytes() },
            used: split.used,
        }
    }
}

impl Drop for SplitReply {
    fn drop(&mut self) {
        unsafe { crustacean_split_drop(self.0) };
    }
}

#[repr(C)]
pub struct RawPace {
    per_second: i64,
    longest_step: i64,
    drift_fraction: f64,
    drift_limit: i64,
}

impl From<RawPace> for Pace {
    fn from(raw: RawPace) -> Self {
        Self {
            per_second: raw.per_second,
            longest_step: raw.longest_step,
            drift: Drift {
                fraction: raw.drift_fraction,
                limit: raw.drift_limit,
            },
        }
    }
}

#[repr(C)]
pub struct Options {
    id: [u64; 2],
    pace: RawPace,
    balance_interval: f64,
    balance_tolerance: i64,
    keys_end: Items<u8>,
}

#[exported]
pub extern "C-unwind" fn crustacean_figure_version(
    pace: RawPace,
    current: i64,
    time: f64,
    epoch: i64,
    step: i64,
) -> i64 {
    let reading = Reading {
        time,
        epoch: Version(epoch),
    };
    Pace::from(pace).steer(Version(current), step, reading).0
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_sequencer_create(
    master: *mut c_void,
    options: Options,
) -> *const Server {
    let settings = Settings {
        pace: options.pace.into(),
        balance: Balance {
            interval: options.balance_interval,
            tolerance: options.balance_tolerance,
            keys: KeyRange::until_key(unsafe { options.keys_end.to_bytes() }),
        },
    };
    let host = FlowHost { id: options.id };
    Rc::into_raw(Sequencer::new(host, Master(master), settings))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_sequencer_destroy(sequencer: *const Server) {
    drop(unsafe { Rc::from_raw(sequencer) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_sequencer_assign(
    sequencer: *const Server,
    calls: *mut RawOperation,
    completion: RawCompletion,
) -> u64 {
    let calls = unsafe { arrivals(calls, AssignmentCaller::open) };
    completion.run(unsafe { shared(sequencer) }.assign_versions(calls))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_sequencer_track(
    sequencer: *const Server,
    reads: *mut RawOperation,
    reports: *mut RawOperation,
    completion: RawCompletion,
) -> u64 {
    let reads = unsafe { arrivals(reads, SnapshotCaller::open) };
    let reports = unsafe { arrivals(reports, ReportCaller::open) };
    completion.run(unsafe { shared(sequencer) }.track_committed(reads, reports))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_sequencer_recover(
    sequencer: *const Server,
    calls: *mut RawOperation,
    completion: RawCompletion,
) -> u64 {
    let calls = unsafe { arrivals(calls, RecoveryCaller::open) };
    completion.run(unsafe { shared(sequencer) }.recover(calls))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_sequencer_balance(
    sequencer: *const Server,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { shared(sequencer) }.balance())
}
