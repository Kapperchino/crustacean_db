use crustacean_exported::exported;
use std::{
    ffi::c_void,
    rc::{Rc, Weak},
};

use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log_cursor::{
    cursor::Shared,
    ledger::{Popped, Shape},
    network::Identity,
    post::{
        Appointment, Listing, Office, PeekCall, PopCall, Post, Receipt, Reign, Stage, StreamCall,
    },
    reader::Reply,
    router::{Answer, Batching, Epoch, Fetching, Limits, Outlet, Router, Source, Status, Upstream},
};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    cursor::{FlowAddress, FlowPage, FlowSignal, Handle, RawReply, RawRequest, RawTag},
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::Items,
};

type RawRealm = c_void;
type RawAnswer = c_void;
type RawOutlet = c_void;
type RawReceipt = c_void;
type Relay = Router<FlowHost, FlowUpstream>;

unsafe extern "C-unwind" {
    fn crustacean_realm_watch(realm: *mut RawRealm, watch: *mut c_void);
    fn crustacean_realm_drop(realm: *mut RawRealm);
    fn crustacean_router_realm_reign(realm: *mut RawRealm) -> RawReign;
    fn crustacean_realm_next_reign(realm: *mut RawRealm) -> *mut RawOperation;
    fn crustacean_realm_reconnect(realm: *mut RawRealm) -> Outcome;
    fn crustacean_realm_next_peek(realm: *mut RawRealm) -> *mut RawOperation;
    fn crustacean_realm_take_peek(realm: *mut RawRealm) -> RawPeekCall;
    fn crustacean_realm_next_stream(realm: *mut RawRealm) -> *mut RawOperation;
    fn crustacean_realm_take_stream(realm: *mut RawRealm) -> RawStreamCall;
    fn crustacean_realm_next_pop(realm: *mut RawRealm) -> *mut RawOperation;
    fn crustacean_realm_take_pop(realm: *mut RawRealm) -> RawPopCall;
    fn crustacean_upstream_change(upstream: *mut RawRealm) -> *mut c_void;
    fn crustacean_upstream_peek(upstream: *mut RawRealm, begin: i64, satellite: i32) -> Outcome;
    fn crustacean_upstream_pop(upstream: *mut RawRealm, to: i64) -> Outcome;
    fn crustacean_upstream_destinations(
        upstream: *mut RawRealm,
        tags: Items<[u8; Tag::ENCODED_SIZE]>,
        destinations: *mut c_void,
        visit: extern "C-unwind" fn(*mut c_void, Items<i32>),
    ) -> Outcome;
    fn crustacean_upstream_note_location(upstream: *mut RawRealm, location: *const [u64; 2]);
    fn crustacean_upstream_note_fetch(upstream: *mut RawRealm, blocked: i32);
    fn crustacean_upstream_note_fetched(upstream: *mut RawRealm, seconds: f64);
    fn crustacean_upstream_note_held_back(upstream: *mut RawRealm, seconds: f64);
    fn crustacean_answer_send(answer: *mut RawAnswer, reply: RawReply);
    fn crustacean_answer_fail(answer: *mut RawAnswer, code: i32);
    fn crustacean_answer_drop(answer: *mut RawAnswer);
    fn crustacean_outlet_ready(outlet: *mut RawOutlet) -> *mut RawOperation;
    fn crustacean_outlet_peer(outlet: *mut RawOutlet) -> *mut c_void;
    fn crustacean_outlet_send(outlet: *mut RawOutlet, reply: RawReply) -> Outcome;
    fn crustacean_outlet_fail(outlet: *mut RawOutlet, code: i32);
    fn crustacean_outlet_drop(outlet: *mut RawOutlet);
    fn crustacean_receipt_acknowledge(receipt: *mut RawReceipt);
    fn crustacean_receipt_drop(receipt: *mut RawReceipt);
}

struct Realm(*mut RawRealm);

impl Realm {
    fn watch(&self, router: &Rc<Relay>) {
        let watch = Box::into_raw(Box::new(Rc::downgrade(router)));
        unsafe { crustacean_realm_watch(self.0, watch.cast()) };
    }
}

impl Drop for Realm {
    fn drop(&mut self) {
        unsafe { crustacean_realm_drop(self.0) };
    }
}

pub struct FlowUpstream(Rc<Realm>);

extern "C-unwind" fn collect_destinations(destinations: *mut c_void, found: Items<i32>) {
    let destinations = unsafe { &mut *destinations.cast::<Vec<u16>>() };
    destinations.extend(unsafe { found.as_slice() }.iter().map(|id| *id as u16));
}

impl Upstream for FlowUpstream {
    type Page = FlowPage;
    type Signal = FlowSignal;

    fn next_change(&self) -> FlowSignal {
        FlowSignal::on(unsafe { crustacean_upstream_change(self.0.0) })
    }

    fn peek(&self, begin: Version, source: Source) -> Result<Option<Shared<FlowPage>>, Fault> {
        let satellite = i32::from(source == Source::Satellite);
        let peeked = unsafe { crustacean_upstream_peek(self.0.0, begin.0, satellite) };
        let cursor = peeked.result()? as *mut Handle;
        Ok((!cursor.is_null()).then(|| *unsafe { Box::from_raw(cursor) }))
    }

    fn pop(&self, to: Version) -> Result<(), Fault> {
        unsafe { crustacean_upstream_pop(self.0.0, to.0) }.finished()
    }

    fn destinations(&self, tags: &[[u8; Tag::ENCODED_SIZE]]) -> Result<Vec<u16>, Fault> {
        let mut destinations: Vec<u16> = Vec::new();
        unsafe {
            crustacean_upstream_destinations(
                self.0.0,
                Items::from(tags),
                (&raw mut destinations).cast(),
                collect_destinations,
            )
        }
        .finished()?;
        Ok(destinations)
    }

    fn note_location(&self, location: Option<Identity>) {
        let raw = location
            .as_ref()
            .map_or(std::ptr::null(), |location| &raw const location.0);
        unsafe { crustacean_upstream_note_location(self.0.0, raw) };
    }

    fn note_fetch(&self, fetching: Fetching) {
        let blocked = i32::from(fetching == Fetching::Blocked);
        unsafe { crustacean_upstream_note_fetch(self.0.0, blocked) };
    }

    fn note_fetched(&self, seconds: f64) {
        unsafe { crustacean_upstream_note_fetched(self.0.0, seconds) };
    }

    fn note_held_back(&self, seconds: f64) {
        unsafe { crustacean_upstream_note_held_back(self.0.0, seconds) };
    }
}

struct FlowAnswer(*mut RawAnswer);

impl Answer for FlowAnswer {
    fn send(&self, reply: Reply<Vec<u8>>) -> Result<(), Fault> {
        unsafe { crustacean_answer_send(self.0, RawReply::from(&reply)) };
        Ok(())
    }

    fn fail(&self, fault: Fault) {
        unsafe { crustacean_answer_fail(self.0, fault.code.0) };
    }
}

impl Drop for FlowAnswer {
    fn drop(&mut self) {
        unsafe { crustacean_answer_drop(self.0) };
    }
}

struct FlowOutlet(*mut RawOutlet);

impl Answer for FlowOutlet {
    fn send(&self, reply: Reply<Vec<u8>>) -> Result<(), Fault> {
        unsafe { crustacean_outlet_send(self.0, RawReply::from(&reply)) }.finished()
    }

    fn fail(&self, fault: Fault) {
        unsafe { crustacean_outlet_fail(self.0, fault.code.0) };
    }
}

impl Outlet for FlowOutlet {
    fn ready(&self) -> Operation<()> {
        finished(unsafe { crustacean_outlet_ready(self.0) })
    }

    fn peer(&self) -> String {
        unsafe { FlowAddress::owning(crustacean_outlet_peer(self.0)) }.to_string()
    }
}

impl Drop for FlowOutlet {
    fn drop(&mut self) {
        unsafe { crustacean_outlet_drop(self.0) };
    }
}

struct FlowReceipt(*mut RawReceipt);

impl Receipt for FlowReceipt {
    fn acknowledge(&self) {
        unsafe { crustacean_receipt_acknowledge(self.0) };
    }
}

impl Drop for FlowReceipt {
    fn drop(&mut self) {
        unsafe { crustacean_receipt_drop(self.0) };
    }
}

const UNINITIALIZED: i32 = 0;
const FULLY_RECOVERED: i32 = 9;

#[repr(C)]
struct RawReign {
    recovery_count: u64,
    state: i32,
    listed: i32,
}

impl RawReign {
    fn decoded(&self) -> Reign {
        Reign {
            recovery_count: self.recovery_count,
            stage: match self.state {
                UNINITIALIZED => Stage::Uninitialized,
                FULLY_RECOVERED => Stage::FullyRecovered,
                _ => Stage::Recovering,
            },
            listing: match self.listed {
                0 => Listing::Unlisted,
                _ => Listing::Listed,
            },
        }
    }
}

#[repr(C)]
struct RawPeekCall {
    request: RawRequest,
    answer: *mut RawAnswer,
}

#[repr(C)]
struct RawStreamCall {
    request: RawRequest,
    token: [u64; 2],
    outlet: *mut RawOutlet,
}

#[repr(C)]
struct RawPopCall {
    tag: RawTag,
    to: i64,
    durable: i64,
    receipt: *mut RawReceipt,
}

struct FlowOffice(Rc<Realm>);

impl FlowOffice {
    fn received<T: 'static>(
        &self,
        next: *mut RawOperation,
        take: impl FnOnce(*mut RawRealm) -> T + 'static,
    ) -> Operation<T> {
        let realm = self.0.clone();
        finished(next).map_ok(move |()| take(realm.0)).boxed_local()
    }
}

impl Office for FlowOffice {
    type Answer = FlowAnswer;
    type Outlet = FlowOutlet;
    type Receipt = FlowReceipt;

    fn reign(&self) -> Reign {
        unsafe { crustacean_router_realm_reign(self.0.0) }.decoded()
    }

    fn next_reign(&self) -> Operation<()> {
        finished(unsafe { crustacean_realm_next_reign(self.0.0) })
    }

    fn reconnect(&self) -> Result<(), Fault> {
        unsafe { crustacean_realm_reconnect(self.0.0) }.finished()
    }

    fn next_peek(&self) -> Operation<PeekCall<FlowAnswer>> {
        let next = unsafe { crustacean_realm_next_peek(self.0.0) };
        self.received(next, |realm| {
            let call = unsafe { crustacean_realm_take_peek(realm) };
            PeekCall {
                request: call.request.decoded(),
                answer: FlowAnswer(call.answer),
            }
        })
    }

    fn next_stream(&self) -> Operation<StreamCall<FlowOutlet>> {
        let next = unsafe { crustacean_realm_next_stream(self.0.0) };
        self.received(next, |realm| {
            let call = unsafe { crustacean_realm_take_stream(realm) };
            StreamCall {
                request: call.request.decoded(),
                token: Identity(call.token),
                outlet: FlowOutlet(call.outlet),
            }
        })
    }

    fn next_pop(&self) -> Operation<PopCall<FlowReceipt>> {
        let next = unsafe { crustacean_realm_next_pop(self.0.0) };
        self.received(next, |realm| {
            let call = unsafe { crustacean_realm_take_pop(realm) };
            PopCall {
                tag: call.tag.decoded(),
                popped: Popped {
                    version: Version(call.to),
                    durable: Version(call.durable),
                },
                receipt: FlowReceipt(call.receipt),
            }
        })
    }
}

#[repr(C)]
pub struct RawRouterOptions {
    realm: *mut RawRealm,
    id: [u64; 2],
    recovery_count: u64,
    start: i64,
    readable_versions: i64,
    versions_in_flight: i64,
    tracker_expiration: f64,
    peek_delay: f64,
    switch_patience: f64,
    batching_interval: f64,
    refresh_interval: f64,
    block_bytes: i32,
    largest_message: i32,
    full_reply_bytes: i32,
    parallel_requests: i32,
    batches_empty_replies: i32,
    prefers_satellites: i32,
    remote_logs: i32,
    locality: i32,
    tag: RawTag,
}

impl RawRouterOptions {
    fn appointment(&self) -> Appointment {
        Appointment {
            tag: self.tag.decoded(),
            localities: self.remote_logs as usize,
            locality: Locality(self.locality as i8),
            start: Version(self.start),
            recovery_count: self.recovery_count,
            refresh_interval: self.refresh_interval,
        }
    }

    fn limits(&self) -> Limits {
        Limits {
            shape: Shape {
                block_bytes: self.block_bytes as usize,
                largest_message: self.largest_message as usize,
                full_reply_bytes: self.full_reply_bytes as usize,
            },
            readable_versions: self.readable_versions,
            versions_in_flight: self.versions_in_flight,
            parallel_requests: self.parallel_requests,
            tracker_expiration: self.tracker_expiration,
            peek_delay: self.peek_delay,
            switch_patience: self.switch_patience,
            batching: match self.batches_empty_replies {
                0 => Batching::Disabled,
                _ => Batching::Within(self.batching_interval),
            },
            source: match self.prefers_satellites {
                0 => Source::Primary,
                _ => Source::Satellite,
            },
        }
    }
}

#[derive(Default)]
#[repr(C)]
pub struct RawRouterStatus {
    version: i64,
    min_popped: i64,
    known_committed: i64,
    popped: i64,
    epoch_ended: i32,
    streams: i32,
}

impl From<Status> for RawRouterStatus {
    fn from(status: Status) -> Self {
        Self {
            version: status.version.0,
            min_popped: status.min_popped.0,
            known_committed: status.known_committed.0,
            popped: status.popped.0,
            epoch_ended: i32::from(status.epoch == Epoch::Ended),
            streams: status.streams as i32,
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_router_hold(
    options: &RawRouterOptions,
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost { id: options.id };
    let realm = Rc::new(Realm(options.realm));
    let router = Router::new(
        host.clone(),
        FlowUpstream(realm.clone()),
        options.limits(),
        Version(options.start),
        options.remote_logs as u16,
    );
    realm.watch(&router);
    let post = Post::new(host, router, FlowOffice(realm), options.appointment());
    completion.run(post.hold())
}

#[exported]
pub extern "C-unwind" fn crustacean_router_status(watch: &Weak<Relay>) -> RawRouterStatus {
    watch
        .upgrade()
        .map(|router| RawRouterStatus::from(router.status()))
        .unwrap_or_default()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_router_unwatch(watch: *mut Weak<Relay>) {
    drop(unsafe { Box::from_raw(watch) });
}
