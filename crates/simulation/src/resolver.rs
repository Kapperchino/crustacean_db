use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use crustacean_core::{
    conflict::{Claims, Verdict},
    interval::Interval,
    key::KeyRange,
    version::Version,
};
use crustacean_exported::exported;
use crustacean_resolver::{
    batch::{Batch, Draft, Drafted, Order, Reporting, Ruling, Size, Stage, Transaction},
    history::{Shards, StateRecord},
    logs::{LogId, LogLink},
    resolver::{Balancing, Meter, Metric, Resolver, Sabotage, Saboteur, Settings, Timing},
    sample::Sampling,
    senders::{Address, SenderId},
    split::{Edge, Split, SplitRequest},
};
use crustacean_runtime::{
    call::{Answer, Call},
    host::Operation,
};

use crate::{
    calls::{Caller, RawCall, arrivals},
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Items, Span},
    queue::shared,
};

type Server = Resolver<FlowHost, FlowMeter, FlowSaboteur, BatchCaller>;
type RawResolver = c_void;
type RawState = c_void;
type RawDraft = c_void;
type RawReply = c_void;

#[repr(C)]
struct RawOrder {
    previous: i64,
    version: i64,
    received: i64,
    host: [u8; 16],
    port: u16,
    flags: u16,
}

impl From<RawOrder> for Order {
    fn from(raw: RawOrder) -> Self {
        Self {
            sender: match raw.previous < 0 {
                true => SenderId::Recovery,
                false => SenderId::Proxy(Address {
                    host: raw.host,
                    port: raw.port,
                    flags: raw.flags,
                }),
            },
            previous: Version(raw.previous),
            version: Version(raw.version),
            received: Version(raw.received),
        }
    }
}

#[repr(C)]
struct RawSize {
    transactions: usize,
    bytes: i64,
}

#[repr(C, packed(4))]
struct FlowKey {
    first: *const u8,
    count: i32,
}

impl FlowKey {
    unsafe fn as_slice(&self) -> &[u8] {
        match self.count {
            0 => &[],
            count => unsafe { std::slice::from_raw_parts(self.first, count as usize) },
        }
    }
}

#[repr(C)]
struct FlowRange {
    begin: FlowKey,
    end: FlowKey,
}

impl FlowRange {
    unsafe fn as_interval(&self) -> Interval<'_> {
        let (begin, end) = unsafe { (self.begin.as_slice(), self.end.as_slice()) };
        Interval::new(begin, end).expect("conflict ranges are ordered")
    }
}

#[repr(C)]
struct RawTransaction {
    read_version: i64,
    reads: Items<FlowRange>,
    writes: Items<FlowRange>,
    reports_conflicts: i32,
}

#[repr(C)]
struct RawRuling {
    verdict: u32,
    reports_conflicts: i32,
    conflicts: Items<usize>,
}

impl From<&Ruling> for RawRuling {
    fn from(ruling: &Ruling) -> Self {
        let (verdict, conflicts) = match &ruling.verdict {
            Verdict::Commit => (0, [].as_slice()),
            Verdict::TooOld => (1, [].as_slice()),
            Verdict::Conflict(reads) => (2, reads.as_slice()),
        };
        Self {
            verdict,
            reports_conflicts: i32::from(ruling.reporting == Reporting::ConflictingReads),
            conflicts: Items::from(conflicts),
        }
    }
}

#[repr(C)]
struct RawDrafted {
    draft: *mut RawDraft,
    state: *mut RawState,
    shards_changed: i32,
    transactions: usize,
    bytes: i64,
    mutations: i64,
}

#[repr(C)]
struct RawSplitRequest {
    range: Span,
    amount: i64,
    front: i32,
}

unsafe extern "C-unwind" {
    fn crustacean_resolving_count(resolver: *mut RawResolver, metric: u32, amount: i64);
    fn crustacean_resolving_time(resolver: *mut RawResolver, timing: u32, seconds: f64);
    fn crustacean_resolving_depth(resolver: *mut RawResolver, waiters: usize);
    fn crustacean_resolving_is_sabotaged(resolver: *mut RawResolver) -> i32;
    fn crustacean_resolving_sabotage(resolver: *mut RawResolver, sabotage: u32) -> i32;
    fn crustacean_batch_order(call: *mut RawCall) -> RawOrder;
    fn crustacean_batch_size(call: *mut RawCall) -> RawSize;
    fn crustacean_batch_asked_at(call: *mut RawCall) -> f64;
    fn crustacean_batch_transaction(call: *mut RawCall, index: usize) -> RawTransaction;
    fn crustacean_batch_unlock(call: *mut RawCall) -> *mut RawOperation;
    fn crustacean_batch_mark(call: *mut RawCall, stage: u32);
    fn crustacean_batch_draft(call: *mut RawCall, rulings: Items<RawRuling>) -> RawDrafted;
    fn crustacean_batch_send(call: *mut RawCall, reply: *const RawReply);
    fn crustacean_state_drop(state: *mut RawState);
    fn crustacean_draft_include(draft: *mut RawDraft, state: *const RawState);
    fn crustacean_draft_logs(draft: *mut RawDraft, context: *mut c_void, visit: LogVisitor);
    fn crustacean_draft_link(draft: *mut RawDraft, log: u16, previous: i64);
    fn crustacean_draft_finish(draft: *mut RawDraft) -> *mut RawReply;
    fn crustacean_draft_drop(draft: *mut RawDraft);
    fn crustacean_resolving_reply_drop(reply: *mut RawReply);
    fn crustacean_load_reply(call: *mut RawCall, load: i64);
    fn crustacean_split_request(call: *mut RawCall) -> RawSplitRequest;
    fn crustacean_split_reply(call: *mut RawCall, key: Items<u8>, used: i64);
}

type LogVisitor = unsafe extern "C-unwind" fn(*mut c_void, u16);

pub struct FlowMeter(*mut RawResolver);

impl Meter for FlowMeter {
    fn count(&self, metric: Metric, amount: i64) {
        unsafe { crustacean_resolving_count(self.0, metric as u32, amount) };
    }

    fn time(&self, timing: Timing, seconds: f64) {
        unsafe { crustacean_resolving_time(self.0, timing as u32, seconds) };
    }

    fn depth(&self, waiters: usize) {
        unsafe { crustacean_resolving_depth(self.0, waiters) };
    }
}

pub struct FlowSaboteur(*mut RawResolver);

impl Saboteur for FlowSaboteur {
    fn is_active(&self) -> bool {
        unsafe { crustacean_resolving_is_sabotaged(self.0) != 0 }
    }

    fn strikes(&self, sabotage: Sabotage) -> bool {
        unsafe { crustacean_resolving_sabotage(self.0, sabotage as u32) != 0 }
    }
}

pub struct FlowState(NonNull<RawState>);

impl Drop for FlowState {
    fn drop(&mut self) {
        unsafe { crustacean_state_drop(self.0.as_ptr()) };
    }
}

pub struct FlowReply(NonNull<RawReply>);

impl Drop for FlowReply {
    fn drop(&mut self) {
        unsafe { crustacean_resolving_reply_drop(self.0.as_ptr()) };
    }
}

pub struct FlowDraft(NonNull<RawDraft>);

impl Drop for FlowDraft {
    fn drop(&mut self) {
        unsafe { crustacean_draft_drop(self.0.as_ptr()) };
    }
}

impl Draft<FlowState> for FlowDraft {
    type Reply = FlowReply;

    fn include(&mut self, record: &StateRecord<FlowState>) {
        unsafe { crustacean_draft_include(self.0.as_ptr(), record.state.0.as_ptr()) };
    }

    fn logs(&self) -> Vec<LogId> {
        unsafe extern "C-unwind" fn visit(logs: *mut c_void, log: u16) {
            unsafe { &mut *logs.cast::<Vec<LogId>>() }.push(LogId(log));
        }
        let mut logs: Vec<LogId> = Vec::new();
        let context: *mut Vec<LogId> = &mut logs;
        unsafe { crustacean_draft_logs(self.0.as_ptr(), context.cast(), visit) };
        logs
    }

    fn link(&mut self, link: LogLink) {
        unsafe { crustacean_draft_link(self.0.as_ptr(), link.log.0, link.previous.0) };
    }

    fn finish(self) -> FlowReply {
        let reply = unsafe { crustacean_draft_finish(self.0.as_ptr()) };
        FlowReply(NonNull::new(reply).expect("a finished draft is a reply"))
    }
}

pub struct BatchCaller(Caller);

impl Answer<Rc<FlowReply>> for BatchCaller {
    fn send(self, reply: Rc<FlowReply>) {
        unsafe { crustacean_batch_send(self.0.raw(), reply.0.as_ptr()) };
    }

    fn withhold(self) {
        self.0.withhold();
    }
}

impl Batch for BatchCaller {
    type State = FlowState;
    type Draft = FlowDraft;

    fn order(&self) -> Order {
        unsafe { crustacean_batch_order(self.0.raw()) }.into()
    }

    fn size(&self) -> Size {
        let RawSize {
            transactions,
            bytes,
        } = unsafe { crustacean_batch_size(self.0.raw()) };
        Size {
            transactions,
            bytes,
        }
    }

    fn asked_at(&self) -> f64 {
        unsafe { crustacean_batch_asked_at(self.0.raw()) }
    }

    fn transaction(&self, index: usize) -> Transaction<'_> {
        let raw = unsafe { crustacean_batch_transaction(self.0.raw(), index) };
        Transaction {
            claims: Claims {
                read_version: Version(raw.read_version),
                reads: unsafe { intervals(raw.reads) },
                writes: unsafe { intervals(raw.writes) },
            },
            reporting: match raw.reports_conflicts {
                0 => Reporting::Silent,
                _ => Reporting::ConflictingReads,
            },
        }
    }

    fn unlock(&self) -> Option<Operation<()>> {
        NonNull::new(unsafe { crustacean_batch_unlock(self.0.raw()) })
            .map(|operation| finished(operation.as_ptr()))
    }

    fn mark(&self, stage: Stage) {
        unsafe { crustacean_batch_mark(self.0.raw(), stage as u32) };
    }

    fn draft(&self, rulings: &[Ruling]) -> Drafted<FlowState, FlowDraft> {
        let rulings: Vec<RawRuling> = rulings.iter().map(RawRuling::from).collect();
        let raw = unsafe { crustacean_batch_draft(self.0.raw(), Items::from(rulings.as_slice())) };
        Drafted {
            record: StateRecord {
                shards: match raw.shards_changed {
                    0 => Shards::Unchanged,
                    _ => Shards::Changed,
                },
                transactions: raw.transactions,
                bytes: raw.bytes,
                state: FlowState(NonNull::new(raw.state).expect("a batch has a state")),
            },
            mutations: raw.mutations,
            draft: FlowDraft(NonNull::new(raw.draft).expect("a batch has a draft")),
        }
    }
}

unsafe fn intervals<'a>(ranges: Items<FlowRange>) -> Vec<Interval<'a>> {
    unsafe { ranges.detached() }
        .iter()
        .map(|range| unsafe { range.as_interval() })
        .collect()
}

struct LoadCaller(Caller);

impl LoadCaller {
    fn open(caller: Caller) -> Call<(), Self> {
        Call {
            question: (),
            answer: Self(caller),
        }
    }
}

impl Answer<i64> for LoadCaller {
    fn send(self, load: i64) {
        unsafe { crustacean_load_reply(self.0.raw(), load) };
    }

    fn withhold(self) {
        self.0.withhold();
    }
}

struct SplitCaller(Caller);

impl SplitCaller {
    fn open(caller: Caller) -> Call<SplitRequest, Self> {
        let raw = unsafe { crustacean_split_request(caller.raw()) };
        Call {
            question: SplitRequest {
                range: unsafe { raw.range.to_range() },
                amount: raw.amount,
                edge: match raw.front {
                    0 => Edge::Back,
                    _ => Edge::Front,
                },
            },
            answer: Self(caller),
        }
    }
}

impl Answer<Split> for SplitCaller {
    fn send(self, split: Split) {
        let key = Items::from(split.key.as_ref());
        unsafe { crustacean_split_reply(self.0.raw(), key, split.used) };
    }

    fn withhold(self) {
        self.0.withhold();
    }
}

#[repr(C)]
pub struct Options {
    id: [u64; 2],
    proxies: usize,
    resolvers: usize,
    window: i64,
    state_limit: i64,
    rest: f64,
    keys_end: Items<u8>,
    sample_unit: i64,
    longest_split_key: usize,
    cost_per_key: i64,
    sample_memory: f64,
    sample_interval: f64,
}

impl Options {
    unsafe fn settings(&self) -> Settings {
        Settings {
            proxies: self.proxies,
            window: self.window,
            state_limit: self.state_limit,
            rest: self.rest,
            keys: KeyRange::until_key(unsafe { self.keys_end.to_bytes() }),
            sampling: Sampling {
                unit: self.sample_unit,
                longest_key: self.longest_split_key,
            },
            balancing: (self.resolvers > 1).then_some(Balancing {
                cost_per_key: self.cost_per_key,
                memory: self.sample_memory,
                interval: self.sample_interval,
            }),
        }
    }
}

#[repr(C)]
pub struct RawProgress {
    version: i64,
    needed: i64,
    state_bytes: i64,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_resolving_create(
    resolver: *mut RawResolver,
    options: Options,
) -> *const Server {
    let host = FlowHost { id: options.id };
    let settings = unsafe { options.settings() };
    Rc::into_raw(Resolver::new(
        host,
        FlowMeter(resolver),
        FlowSaboteur(resolver),
        settings,
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_resolving_destroy(resolver: *const Server) {
    drop(unsafe { Rc::from_raw(resolver) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_resolving_chain_logs(
    resolver: *const Server,
    count: usize,
) {
    unsafe { shared(resolver) }.chain_logs(count);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_resolving_progress(
    resolver: *const Server,
) -> RawProgress {
    let progress = unsafe { shared(resolver) }.progress();
    RawProgress {
        version: progress.version.0,
        needed: progress.needed.0,
        state_bytes: progress.state_bytes,
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_resolving_serve(
    resolver: *const Server,
    batches: *mut RawOperation,
    loads: *mut RawOperation,
    splits: *mut RawOperation,
    completion: RawCompletion,
) -> u64 {
    let batches = unsafe { arrivals(batches, BatchCaller) };
    let loads = unsafe { arrivals(loads, LoadCaller::open) };
    let splits = unsafe { arrivals(splits, SplitCaller::open) };
    completion.run(unsafe { shared(resolver) }.serve(batches, loads, splits))
}
