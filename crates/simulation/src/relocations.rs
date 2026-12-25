use crustacean_exported::exported;
use std::{
    ffi::{CStr, c_void},
    future::pending,
    ptr::{NonNull, null},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::{Detail, Value},
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_shard_movement::{
    dispatch::Dispatcher,
    identity::Id,
    metrics::Metrics,
    queue::RelocationQueue,
    relocation::{Order, Restored, Task},
    team::Team,
    tuning::{Switch, Tuning},
    urgency::{Cause, Condition, Motive, Urgency},
    world::{
        Candidate, Counterpart, Hosting, HotQuery, HotShard, HotShards, InFlight, Note, Party,
        Proposal, Search, ServerCpu, Sources, TeamRequest, Transfer, Transferring, World,
    },
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{RawCompletion, RawOperation, Text, finished, started},
    host::{FlowHost, FlowNote},
    memory::{Items, Span},
    queue::shared,
    shards::{RawTeam, SpanVisitor},
};

type Relocations = RelocationQueue<FlowWorld>;

#[repr(C)]
pub struct RawDispatch {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct RawParty {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawSearch {
    selection: i32,
    least_filled: Switch,
    least_read: Switch,
    holding_shards: Switch,
    within_shard_limit: Switch,
    balancing_reads: Switch,
    storage_queue_aware: Switch,
    best_if_moved_out: Switch,
    penalty: f64,
    keys: *const Span,
    sources: Items<Id>,
    complete_sources: Items<Id>,
}

#[repr(C)]
struct RawTransfer {
    mover: Id,
    trace: Id,
    keys: Span,
    destinations: Items<Id>,
    healthy: Items<Id>,
}

#[repr(C)]
struct RawTransferring {
    moved: *mut RawOperation,
    copied: *mut RawOperation,
}

#[repr(C)]
struct RawExtremes {
    least: f64,
    most: f64,
}

#[repr(C)]
pub struct RawCounterpart {
    available: i32,
    paired: i32,
}

impl From<&Counterpart> for RawCounterpart {
    fn from(counterpart: &Counterpart) -> Self {
        let (available, paired) = match counterpart {
            Counterpart::Unavailable => (0, 0),
            Counterpart::Unpaired => (1, 0),
            Counterpart::Paired(_) => (1, 1),
        };
        Self { available, paired }
    }
}

#[repr(C)]
pub struct RawRestored {
    mover: Id,
    sources: Items<Id>,
    primary: Items<Id>,
    remote: Items<Id>,
    description: Items<u8>,
}

#[repr(C)]
pub struct RawOrder {
    keys: Span,
    urgency: Urgency,
    abandoned: i32,
    restored: *const RawRestored,
    mover: Id,
    trace: Id,
    cause: i32,
    motive: i32,
}

#[repr(C)]
pub struct RawInquiry {
    opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_dispatch_close(dispatch: *mut RawDispatch);
    fn crustacean_dispatch_suspicious() -> i32;
    fn crustacean_dispatch_hurried() -> i32;
    fn crustacean_random_bits() -> u64;
    fn crustacean_random_id() -> Id;
    fn crustacean_dispatch_publish(dispatch: *mut RawDispatch, wiggling: i32, active: Switch);
    fn crustacean_dispatch_propose(
        dispatch: *mut RawDispatch,
        keys: Span,
        motive: i32,
        cause: i32,
        trace: Id,
    );
    fn crustacean_dispatch_watch_duration(seconds: f64);
    fn crustacean_dispatch_sources(dispatch: *mut RawDispatch, keys: Span) -> *mut RawOperation;
    fn crustacean_sources_take(
        sources: u64,
        context: *mut c_void,
        visit: extern "C-unwind" fn(*mut c_void, Items<Id>, Items<Id>),
    );
    fn crustacean_dispatch_search_team(
        dispatch: *mut RawDispatch,
        collection: usize,
        search: *const RawSearch,
    ) -> *mut RawOperation;
    fn crustacean_dispatch_name_team(
        dispatch: *mut RawDispatch,
        collection: usize,
        servers: Items<Id>,
        keys: Span,
    ) -> *mut RawOperation;
    fn crustacean_dispatch_metrics(dispatch: *mut RawDispatch, keys: Span) -> *mut RawOperation;
    fn crustacean_metrics_take(metrics: u64) -> Metrics;
    fn crustacean_dispatch_average_bytes(dispatch: *mut RawDispatch) -> *mut RawOperation;
    fn crustacean_dispatch_hottest(
        dispatch: *mut RawDispatch,
        shards: Items<Span>,
        count: i32,
        most: f64,
        least: f64,
    ) -> *mut RawOperation;
    fn crustacean_hottest_take(
        reply: u64,
        context: *mut c_void,
        visit: extern "C-unwind" fn(*mut c_void, Span, Metrics),
    ) -> RawExtremes;
    fn crustacean_dispatch_processors(dispatch: *mut RawDispatch) -> *mut RawOperation;
    fn crustacean_processors_take(
        metrics: u64,
        context: *mut c_void,
        visit: extern "C-unwind" fn(*mut c_void, Id, f64),
    );
    fn crustacean_dispatch_suspended_balancing(dispatch: *mut RawDispatch) -> *mut RawOperation;
    fn crustacean_dispatch_move_keys(
        dispatch: *mut RawDispatch,
        transfer: *const RawTransfer,
    ) -> RawTransferring;
    fn crustacean_dispatch_clean_up(
        dispatch: *mut RawDispatch,
        mover: Id,
        keys: Span,
    ) -> *mut RawOperation;
    fn crustacean_dispatch_cleaning(dispatch: *mut RawDispatch) -> *mut RawOperation;
    fn crustacean_dispatch_shards_of(
        dispatch: *mut RawDispatch,
        team: RawTeam,
        visitor: SpanVisitor,
    );
    fn crustacean_dispatch_reassign(dispatch: *mut RawDispatch, keys: Span, teams: Items<RawTeam>);
    fn crustacean_dispatch_settle(dispatch: *mut RawDispatch, keys: Span);
    fn crustacean_dispatch_new_physical_shard(dispatch: *mut RawDispatch, debug: u64) -> u64;
    fn crustacean_dispatch_has_physical_shard(dispatch: *mut RawDispatch, shard: u64) -> i32;
    fn crustacean_dispatch_reusable_physical_shard(
        dispatch: *mut RawDispatch,
        team: RawTeam,
        metrics: *const Metrics,
        excluded: Items<u64>,
        debug: u64,
    ) -> u64;
    fn crustacean_dispatch_counterpart(
        dispatch: *mut RawDispatch,
        shard: u64,
        metrics: *const Metrics,
        debug: u64,
        context: *mut c_void,
        visit: extern "C-unwind" fn(*mut c_void, Items<Id>),
    ) -> RawCounterpart;
    fn crustacean_dispatch_place_in_physical_shard(
        dispatch: *mut RawDispatch,
        keys: Span,
        restored: Switch,
        teams: Items<RawTeam>,
        shard: u64,
        metrics: *const Metrics,
        debug: u64,
    );
    fn crustacean_party_retain(party: *mut RawParty);
    fn crustacean_party_release(party: *mut RawParty);
    fn crustacean_party_servers(party: *mut RawParty) -> Items<Id>;
    fn crustacean_party_healthy(party: *mut RawParty) -> i32;
    fn crustacean_party_space_ratio(party: *mut RawParty) -> f64;
    fn crustacean_party_add_data(party: *mut RawParty, bytes: i64);
    fn crustacean_party_add_reads(party: *mut RawParty, load: i64);
    fn crustacean_party_load_bytes(party: *mut RawParty, in_flight: InFlight) -> i64;
    fn crustacean_party_read_load(party: *mut RawParty, in_flight: InFlight) -> f64;
    fn crustacean_party_refresh(party: *mut RawParty) -> *mut RawOperation;
    fn crustacean_party_description(party: *mut RawParty) -> *mut c_void;
    fn crustacean_inquiry_answer(inquiry: *mut RawInquiry, count: i64);
    fn crustacean_inquiry_close(inquiry: *mut RawInquiry);
}

pub struct FlowParty(NonNull<RawParty>);

impl Clone for FlowParty {
    fn clone(&self) -> Self {
        unsafe { crustacean_party_retain(self.0.as_ptr()) };
        Self(self.0)
    }
}

impl Drop for FlowParty {
    fn drop(&mut self) {
        unsafe { crustacean_party_release(self.0.as_ptr()) };
    }
}

impl Party for FlowParty {
    fn servers(&self) -> Rc<[Id]> {
        let servers = unsafe { crustacean_party_servers(self.0.as_ptr()) };
        unsafe { servers.as_slice() }.into()
    }

    fn is_healthy(&self) -> bool {
        unsafe { crustacean_party_healthy(self.0.as_ptr()) != 0 }
    }

    fn space_ratio(&self) -> f64 {
        unsafe { crustacean_party_space_ratio(self.0.as_ptr()) }
    }

    fn add_data_in_flight(&self, bytes: i64) {
        unsafe { crustacean_party_add_data(self.0.as_ptr(), bytes) };
    }

    fn add_reads_in_flight(&self, load: i64) {
        unsafe { crustacean_party_add_reads(self.0.as_ptr(), load) };
    }

    fn load_bytes(&self, in_flight: InFlight) -> i64 {
        unsafe { crustacean_party_load_bytes(self.0.as_ptr(), in_flight) }
    }

    fn read_load(&self, in_flight: InFlight) -> f64 {
        unsafe { crustacean_party_read_load(self.0.as_ptr(), in_flight) }
    }

    fn refresh(&self) -> Operation<()> {
        finished(unsafe { crustacean_party_refresh(self.0.as_ptr()) })
    }

    fn description(&self) -> String {
        let text = Text::received(unsafe { crustacean_party_description(self.0.as_ptr()) });
        String::from_utf8_lossy(&text.to_vec()).into_owned()
    }
}

impl Note for FlowNote {
    fn add(&mut self, name: &'static CStr, value: Value) {
        self.write(Detail {
            name: name.into(),
            value,
        });
    }
}

struct Dispatch {
    raw: *mut RawDispatch,
    host: FlowHost,
    tuning: Tuning,
    collections: usize,
}

impl Drop for Dispatch {
    fn drop(&mut self) {
        unsafe { crustacean_dispatch_close(self.raw) };
    }
}

#[derive(Clone)]
pub struct FlowWorld(Rc<Dispatch>);

fn candidate(reply: u64) -> Option<Candidate<FlowParty>> {
    NonNull::new((reply & !1) as *mut RawParty).map(|party| Candidate {
        party: FlowParty(party),
        hosting: match reply & 1 {
            0 => Hosting::Lacks,
            _ => Hosting::Holds,
        },
    })
}

extern "C-unwind" fn keep_sources(context: *mut c_void, holding: Items<Id>, complete: Items<Id>) {
    let sources = unsafe { &mut *context.cast::<Sources>() };
    *sources = Sources {
        holding: unsafe { holding.as_slice() }.into(),
        complete: unsafe { complete.as_slice() }.into(),
    };
}

extern "C-unwind" fn keep_shard(context: *mut c_void, keys: Span, metrics: Metrics) {
    let keys = unsafe { keys.to_range() };
    unsafe { &mut *context.cast::<Vec<HotShard>>() }.push(HotShard { keys, metrics });
}

extern "C-unwind" fn keep_processor(context: *mut c_void, server: Id, usage: f64) {
    unsafe { &mut *context.cast::<Vec<ServerCpu>>() }.push(ServerCpu { server, usage });
}

extern "C-unwind" fn keep_servers(context: *mut c_void, servers: Items<Id>) {
    unsafe { *context.cast::<Rc<[Id]>>() = servers.as_slice().into() };
}

pub extern "C-unwind" fn keep_range(context: *mut c_void, keys: Span) {
    let keys = unsafe { keys.to_range() };
    unsafe { &mut *context.cast::<Vec<KeyRange>>() }.push(keys);
}

impl Hosted for FlowWorld {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl World for FlowWorld {
    type Party = FlowParty;
    type Note = FlowNote;

    fn tuning(&self) -> &Tuning {
        &self.0.tuning
    }

    fn collections(&self) -> usize {
        self.0.collections
    }

    fn is_suspicious(&self) -> bool {
        unsafe { crustacean_dispatch_suspicious() != 0 }
    }

    fn is_hurried(&self) -> bool {
        unsafe { crustacean_dispatch_hurried() != 0 }
    }

    fn random_bits(&self) -> u64 {
        unsafe { crustacean_random_bits() }
    }

    fn random_id(&self) -> Id {
        unsafe { crustacean_random_id() }
    }

    fn note(&self, kind: &'static CStr, quiet: f64) -> FlowNote {
        self.0.host.note(kind, quiet)
    }

    fn publish(&self, condition: Condition, state: Switch) {
        let wiggling = match condition {
            Condition::Wiggling => 1,
            Condition::Unhealthy | Condition::Steady => 0,
        };
        unsafe { crustacean_dispatch_publish(self.0.raw, wiggling, state) };
    }

    fn propose(&self, proposal: Proposal) {
        unsafe {
            crustacean_dispatch_propose(
                self.0.raw,
                Span::from(proposal.keys),
                proposal.motive as i32,
                proposal.cause as i32,
                proposal.trace,
            )
        };
    }

    fn watch_duration(&self, seconds: f64) {
        unsafe { crustacean_dispatch_watch_duration(seconds) };
    }

    fn sources(&self, keys: &KeyRange) -> Operation<Sources> {
        started(unsafe { crustacean_dispatch_sources(self.0.raw, Span::from(keys)) })
            .map_ok(|reply| {
                let mut sources = Sources::default();
                let context = (&raw mut sources).cast();
                unsafe { crustacean_sources_take(reply, context, keep_sources) };
                sources
            })
            .boxed_local()
    }

    fn find_team(
        &self,
        collection: usize,
        request: &TeamRequest,
    ) -> Operation<Option<Candidate<FlowParty>>> {
        let operation = match request {
            TeamRequest::Search(search) => {
                let keys = search.keys.as_ref().map(Span::from);
                let raw = RawSearch::new(search, keys.as_ref().map_or(null(), |keys| keys));
                unsafe { crustacean_dispatch_search_team(self.0.raw, collection, &raw) }
            }
            TeamRequest::Named { servers, keys } => unsafe {
                crustacean_dispatch_name_team(
                    self.0.raw,
                    collection,
                    Items::from(&**servers),
                    Span::from(keys),
                )
            },
        };
        started(operation).map_ok(candidate).boxed_local()
    }

    fn metrics(&self, keys: &KeyRange) -> Operation<Metrics> {
        started(unsafe { crustacean_dispatch_metrics(self.0.raw, Span::from(keys)) })
            .map_ok(|reply| unsafe { crustacean_metrics_take(reply) })
            .boxed_local()
    }

    fn average_shard_bytes(&self) -> Operation<i64> {
        started(unsafe { crustacean_dispatch_average_bytes(self.0.raw) })
            .map_ok(|bytes| bytes as i64)
            .boxed_local()
    }

    fn hottest(&self, query: &HotQuery) -> Operation<HotShards> {
        let shards: Vec<Span> = query.shards.iter().map(Span::from).collect();
        started(unsafe {
            crustacean_dispatch_hottest(
                self.0.raw,
                Items::from(shards.as_slice()),
                query.count,
                query.most_reads,
                query.least_reads,
            )
        })
        .map_ok(|reply| {
            let mut shards: Vec<HotShard> = Vec::new();
            let context = (&raw mut shards).cast();
            let extremes = unsafe { crustacean_hottest_take(reply, context, keep_shard) };
            HotShards {
                shards,
                least_reads: extremes.least,
                most_reads: extremes.most,
            }
        })
        .boxed_local()
    }

    fn processors(&self) -> Operation<Vec<ServerCpu>> {
        started(unsafe { crustacean_dispatch_processors(self.0.raw) })
            .map_ok(|reply| {
                let mut processors: Vec<ServerCpu> = Vec::new();
                let context = (&raw mut processors).cast();
                unsafe { crustacean_processors_take(reply, context, keep_processor) };
                processors
            })
            .boxed_local()
    }

    fn suspended_balancing(&self) -> Operation<Option<Bytes>> {
        started(unsafe { crustacean_dispatch_suspended_balancing(self.0.raw) })
            .map_ok(|text| (text != 0).then(|| Text::received(text as *mut c_void).to_vec().into()))
            .boxed_local()
    }

    fn move_keys(&self, transfer: Transfer) -> Transferring {
        let raw = RawTransfer {
            mover: transfer.mover,
            trace: transfer.trace,
            keys: Span::from(transfer.keys),
            destinations: Items::from(transfer.destinations),
            healthy: Items::from(transfer.healthy),
        };
        let RawTransferring { moved, copied } =
            unsafe { crustacean_dispatch_move_keys(self.0.raw, &raw) };
        Transferring {
            moved: finished(moved),
            copied: finished(copied),
        }
    }

    fn clean_up(&self, mover: Id, keys: &KeyRange) -> Operation<()> {
        finished(unsafe { crustacean_dispatch_clean_up(self.0.raw, mover, Span::from(keys)) })
    }

    fn cleaning(&self) -> Operation<()> {
        finished(unsafe { crustacean_dispatch_cleaning(self.0.raw) })
    }

    fn shards_of(&self, team: &Team) -> Vec<KeyRange> {
        let mut shards: Vec<KeyRange> = Vec::new();
        let visitor = SpanVisitor::new((&raw mut shards).cast(), keep_range);
        unsafe { crustacean_dispatch_shards_of(self.0.raw, RawTeam::from(team), visitor) };
        shards
    }

    fn reassign(&self, keys: &KeyRange, teams: &[Team]) {
        let teams: Vec<RawTeam> = teams.iter().map(RawTeam::from).collect();
        unsafe {
            crustacean_dispatch_reassign(
                self.0.raw,
                Span::from(keys),
                Items::from(teams.as_slice()),
            )
        };
    }

    fn settle(&self, keys: &KeyRange) {
        unsafe { crustacean_dispatch_settle(self.0.raw, Span::from(keys)) };
    }

    fn new_physical_shard(&self, debug: u64) -> u64 {
        unsafe { crustacean_dispatch_new_physical_shard(self.0.raw, debug) }
    }

    fn has_physical_shard(&self, shard: u64) -> bool {
        unsafe { crustacean_dispatch_has_physical_shard(self.0.raw, shard) != 0 }
    }

    fn reusable_physical_shard(
        &self,
        team: &Team,
        metrics: &Metrics,
        excluded: &[u64],
        debug: u64,
    ) -> Option<u64> {
        let shard = unsafe {
            crustacean_dispatch_reusable_physical_shard(
                self.0.raw,
                RawTeam::from(team),
                metrics,
                Items::from(excluded),
                debug,
            )
        };
        (shard != 0).then_some(shard)
    }

    fn counterpart(&self, shard: u64, metrics: &Metrics, debug: u64) -> Counterpart {
        let mut servers: Rc<[Id]> = Rc::from([]);
        let context = (&raw mut servers).cast();
        let found = unsafe {
            crustacean_dispatch_counterpart(
                self.0.raw,
                shard,
                metrics,
                debug,
                context,
                keep_servers,
            )
        };
        match (found.available, found.paired) {
            (0, _) => Counterpart::Unavailable,
            (_, 0) => Counterpart::Unpaired,
            _ => Counterpart::Paired(servers),
        }
    }

    fn place_in_physical_shard(
        &self,
        keys: &KeyRange,
        restored: Switch,
        teams: &[Team],
        shard: u64,
        metrics: &Metrics,
        debug: u64,
    ) {
        let teams: Vec<RawTeam> = teams.iter().map(RawTeam::from).collect();
        unsafe {
            crustacean_dispatch_place_in_physical_shard(
                self.0.raw,
                Span::from(keys),
                restored,
                Items::from(teams.as_slice()),
                shard,
                metrics,
                debug,
            )
        };
    }
}

impl RawSearch {
    fn new(search: &Search, keys: *const Span) -> Self {
        Self {
            selection: search.selection as i32,
            least_filled: search.least_filled,
            least_read: search.least_read,
            holding_shards: search.holding_shards,
            within_shard_limit: search.within_shard_limit,
            balancing_reads: search.balancing_reads,
            storage_queue_aware: search.storage_queue_aware,
            best_if_moved_out: search.best_if_moved_out,
            penalty: search.penalty,
            keys,
            sources: Items::from(&*search.sources),
            complete_sources: Items::from(&*search.complete_sources),
        }
    }
}

impl RawOrder {
    unsafe fn to_order(&self) -> Order {
        let restored = unsafe { self.restored.as_ref() }.map(|restored| unsafe {
            Rc::new(Restored {
                mover: restored.mover,
                sources: restored.sources.as_slice().into(),
                primary: restored.primary.as_slice().into(),
                remote: restored.remote.as_slice().into(),
                description: String::from_utf8_lossy(restored.description.as_slice()).into_owned(),
            })
        });
        Order {
            keys: unsafe { self.keys.to_range() },
            urgency: self.urgency,
            task: match (restored, self.abandoned) {
                (Some(restored), _) => Task::Resume(restored),
                (None, 0) => Task::Relocate,
                (None, _) => Task::Abandon,
            },
            mover: self.mover,
            cause: Cause::ALL[self.cause as usize],
            motive: Motive::ALL[self.motive as usize],
            trace: self.trace,
        }
    }
}

struct Inquiry(*mut RawInquiry);

impl Inquiry {
    fn answer(self, count: i64) {
        unsafe { crustacean_inquiry_answer(self.0, count) };
    }
}

impl Drop for Inquiry {
    fn drop(&mut self) {
        unsafe { crustacean_inquiry_close(self.0) };
    }
}

struct Estate(Rc<Relocations>);

impl Drop for Estate {
    fn drop(&mut self) {
        self.0.dismiss();
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_relocations_open(
    dispatch: *mut RawDispatch,
    tuning: *const Tuning,
    collections: usize,
    id: Id,
) -> *const Relocations {
    let world = FlowWorld(Rc::new(Dispatch {
        raw: dispatch,
        host: FlowHost { id: id.0 },
        tuning: unsafe { &*tuning }.clone(),
        collections,
    }));
    Rc::into_raw(RelocationQueue::new(world))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_relocations_guard(
    relocations: *const Relocations,
    completion: RawCompletion,
) -> u64 {
    let estate = Estate(unsafe { Rc::from_raw(relocations) });
    completion.run(async move {
        let outcome: Result<(), Fault> = pending().await;
        drop(estate);
        outcome
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_relocations_run(
    relocations: *const Relocations,
    supply: *mut RawOperation,
    completion: RawCompletion,
) -> u64 {
    let relocations = unsafe { shared(relocations) };
    completion.run(Dispatcher::new(relocations, finished(supply)).run())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_relocations_order(
    relocations: *const Relocations,
    order: *const RawOrder,
) {
    let order = unsafe { (*order).to_order() };
    unsafe { shared(relocations) }.mailbox.orders.send(order);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_relocations_inquire(
    relocations: *const Relocations,
    inquiry: *mut RawInquiry,
) {
    let inquiry = Inquiry(inquiry);
    unsafe { shared(relocations) }
        .mailbox
        .inquiries
        .send(Box::new(move |count| inquiry.answer(count)));
}
