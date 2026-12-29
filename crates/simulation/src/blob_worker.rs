use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{uid::Uid, wire::Reader};
use crustacean_blob::{
    amplification::Tuning,
    boundary::{Change, Mutation},
    container::{Filter, Zstd},
    evaluation::Stamp,
    lineage::GranuleId,
    updater::Cargo,
};
use crustacean_cipher::key::Details;
use crustacean_core::{error::ErrorCode, interval::Interval, key::KeyRange, version::Version};
use crustacean_encryption::{key::DomainId, metadata::Metadata};
use crustacean_exported::exported;
use crustacean_granules::{
    cipher::{CipherKey, CipherKeys, VECTOR_BYTES},
    depot::Upload,
    records::{Sizing, feed_key},
    rows::RowPage,
    tenants::{Directory, Source},
    worker::{
        service::{Offer, Start, serve},
        world::{
            After, Answer, Assigning, Assignment, Batch, Beginning, Budget, Buffered, Call, Chunk,
            Counter, Course, Detail, Disk, DiskFate, EarlyStop, Encryption, Feed, FlushRequest,
            Gauge, Held, Knobs, Latency, Load, Manager, Notice, Pace, Parentage, Pointer,
            ReadRequest, Revocation, RowStream, Status, Summary, Switch, World,
        },
    },
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    cipher::RawSeal,
    database::{FlowDatabase, FlowTransaction, RawTransaction},
    depot::{FlowKeys, FlowOpener, forged, random_bytes, sought},
    flow::{Outcome, RawCompletion, RawOperation, Text, finished, sought as perhaps, started},
    granule::{FlowCipher, FlowZstd, RawRow},
    host::FlowHost,
    inquiry::described,
    management::{FlowOffice, OFFICE},
    memory::{Items, Span, flagged},
};

type RawWorker = c_void;
type RawCall = c_void;
type RawManager = c_void;
type RawFeed = c_void;
type RawBatch = c_void;
type RawRowStream = c_void;
type RawRowPage = c_void;
type RawLoad = c_void;
type RawDisk = c_void;

const LAST_EPOCH_END: &[u8] = b"\xff\xff/globals/lastEpochEnd";
const DISK_ID: &[u8] = b"\xff\xffID";
const SET: u32 = 0;
const CLEAR_RANGE: u32 = 1;

#[repr(C)]
struct RawCallView {
    kind: u32,
    range: Span,
    first: i64,
    second: i64,
    tenant: i64,
    option: i32,
    other: i32,
    requester: [u64; 2],
    asked: f64,
}

#[repr(C)]
struct RawPointer {
    name: Items<u8>,
    offset: i64,
    length: i64,
    whole_length: i64,
    version: i64,
    keys: FlowCipher,
}

#[repr(C)]
struct RawRecent {
    batch: *const RawBatch,
    place: usize,
}

#[repr(C)]
struct RawServed {
    range: Span,
    prefix: *const Items<u8>,
    included: i64,
    snapshot_version: i64,
    snapshot: *const RawPointer,
    deltas: Items<RawPointer>,
    recent: Items<RawRecent>,
}

#[repr(C)]
struct RawHeld {
    range: Span,
    epoch: i64,
    seqno: i64,
}

#[repr(C)]
struct RawCourse {
    feed: Items<u8>,
    since: i64,
    until: i64,
    range: Span,
    of_parent: i32,
}

#[repr(C)]
struct RawNotice {
    range: Span,
    granule: GranuleId,
    split: i32,
    write_hot: i32,
    too_big: i32,
    mergeable: i32,
    continued: Stamp,
    original: Stamp,
    since: i64,
    blocked: i64,
    proposed: *const Items<u8>,
}

#[derive(Clone, Copy)]
#[repr(C)]
struct RawMutation {
    kind: u32,
    bytes: i32,
    first: *const u8,
    first_length: usize,
    second: *const u8,
    second_length: usize,
}

#[derive(Clone, Copy)]
#[repr(C)]
struct RawDelta {
    version: i64,
    bytes: usize,
    first: usize,
    count: usize,
}

unsafe extern "C-unwind" {
    fn crustacean_blob_worker_drop(worker: *mut RawWorker);
    fn crustacean_blob_worker_granule_call(worker: *mut RawWorker) -> *mut RawOperation;
    fn crustacean_blob_worker_upkeep_call(worker: *mut RawWorker) -> *mut RawOperation;
    fn crustacean_blob_call_view(call: *mut RawCall) -> RawCallView;
    fn crustacean_blob_call_settle(call: *mut RawCall, outcome: Outcome);
    fn crustacean_blob_call_serve(call: *mut RawCall, chunks: Items<RawServed>);
    fn crustacean_blob_call_list(call: *mut RawCall, held: Items<RawHeld>);
    fn crustacean_blob_call_version(call: *mut RawCall, version: i64);
    fn crustacean_blob_call_manager(call: *mut RawCall) -> *mut RawManager;
    fn crustacean_blob_call_drop(call: *mut RawCall);
    fn crustacean_blob_manager_none() -> *mut RawManager;
    fn crustacean_blob_manager_drop(manager: *mut RawManager);
    fn crustacean_blob_manager_same(one: *mut RawManager, other: *mut RawManager) -> i32;
    fn crustacean_blob_manager_ready(manager: *mut RawManager) -> *mut RawOperation;
    fn crustacean_blob_manager_send(manager: *mut RawManager, notice: *const RawNotice) -> Outcome;
    fn crustacean_blob_manager_refuse(manager: *mut RawManager, outcome: Outcome);
    fn crustacean_blob_manager_limit(manager: *mut RawManager);
    fn crustacean_blob_feed_new(worker: *mut RawWorker) -> *mut RawFeed;
    fn crustacean_blob_feed_drop(feed: *mut RawFeed);
    fn crustacean_blob_feed_follow(
        worker: *mut RawWorker,
        feed: *mut RawFeed,
        course: *const RawCourse,
        prefix: *mut c_void,
    ) -> *mut RawOperation;
    fn crustacean_blob_feed_next(feed: *mut RawFeed) -> *mut RawOperation;
    fn crustacean_blob_feed_version(feed: *mut RawFeed) -> i64;
    fn crustacean_blob_feed_popped(feed: *mut RawFeed) -> i64;
    fn crustacean_blob_feed_at_least(feed: *mut RawFeed, version: i64) -> *mut RawOperation;
    fn crustacean_blob_batch_deltas(batch: *const RawBatch) -> Items<RawDelta>;
    fn crustacean_blob_batch_mutations(batch: *const RawBatch) -> Items<RawMutation>;
    fn crustacean_blob_batch_drop(batch: *mut RawBatch);
    fn crustacean_blob_worker_pop_feed(
        worker: *mut RawWorker,
        feed: Items<u8>,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_blob_worker_minimum_version(
        worker: *mut RawWorker,
        latest: i64,
        desired: i64,
    ) -> i64;
    fn crustacean_blob_worker_health(worker: *mut RawWorker) -> *mut RawOperation;
    fn crustacean_blob_worker_count(worker: *mut RawWorker, counter: u32, amount: i64);
    fn crustacean_blob_worker_shift(worker: *mut RawWorker, gauge: u32, amount: i64) -> i64;
    fn crustacean_blob_worker_measure(worker: *mut RawWorker, latency: u32, seconds: f64);
    fn crustacean_blob_worker_take(
        worker: *mut RawWorker,
        budget: u32,
        amount: i64,
    ) -> *mut RawOperation;
    fn crustacean_blob_worker_give_back(worker: *mut RawWorker, budget: u32, amount: i64);
    fn crustacean_blob_worker_available(worker: *mut RawWorker, budget: u32) -> i64;
    fn crustacean_blob_worker_memory(worker: *mut RawWorker) -> i64;
    fn crustacean_blob_worker_note_memory(worker: *mut RawWorker, estimated: i64);
    fn crustacean_random_filter() -> i32;
    fn crustacean_blob_worker_latest_key(worker: *mut RawWorker, domain: i64) -> *mut RawOperation;
    fn crustacean_blob_worker_header_key(worker: *mut RawWorker) -> *mut RawOperation;
    fn crustacean_blob_worker_known_key(
        worker: *mut RawWorker,
        sought: RawSeal,
    ) -> *mut RawOperation;
    fn crustacean_blob_worker_locations(
        worker: *mut RawWorker,
        domains: *const DomainId,
        count: usize,
    ) -> *mut RawOperation;
    fn crustacean_blob_worker_cluster_changed(worker: *mut RawWorker) -> *mut RawOperation;
    fn crustacean_blob_time_locations(seconds: f64);
    fn crustacean_blob_worker_load(worker: *mut RawWorker, range: Span) -> *mut RawOperation;
    fn crustacean_blob_load_take(load: *mut RawLoad) -> Load;
    fn crustacean_blob_rows_new() -> *mut RawRowStream;
    fn crustacean_blob_rows_drop(rows: *mut RawRowStream);
    fn crustacean_blob_rows_next(rows: *mut RawRowStream) -> *mut RawOperation;
    fn crustacean_blob_rows_view(page: *const RawRowPage) -> Items<RawRow>;
    fn crustacean_blob_rows_release(page: *mut RawRowPage);
    fn crustacean_blob_rows_stream(
        transaction: *mut RawTransaction,
        range: Span,
        rows: *mut RawRowStream,
    ) -> *mut RawOperation;
    fn crustacean_transaction_beneath(transaction: *mut RawTransaction) -> *mut RawTransaction;
    fn crustacean_blob_hurried() -> i32;
    fn crustacean_blob_restart_due() -> i32;
    fn crustacean_blob_cancel_restart();
    fn crustacean_blob_worker_registration(worker: *mut RawWorker) -> *mut c_void;
    fn crustacean_blob_worker_affinity(previous: Uid) -> *mut c_void;
    fn crustacean_blob_worker_encryption(worker: *mut RawWorker) -> *mut RawOperation;
    fn crustacean_blob_worker_announced(worker: *mut RawWorker) -> i32;
    fn crustacean_blob_worker_announce(worker: *mut RawWorker, outcome: Outcome);
    fn crustacean_blob_worker_disk(worker: *mut RawWorker) -> *mut RawDisk;
    fn crustacean_blob_disk_open(disk: *mut RawDisk) -> *mut RawOperation;
    fn crustacean_blob_disk_set(disk: *mut RawDisk, key: Items<u8>, value: Items<u8>);
    fn crustacean_blob_disk_commit(disk: *mut RawDisk) -> *mut RawOperation;
    fn crustacean_blob_disk_get(disk: *mut RawDisk, key: Items<u8>) -> *mut RawOperation;
    fn crustacean_blob_disk_serve_client(worker: *mut RawWorker);
    fn crustacean_blob_disk_close(disk: *mut RawDisk, discarded: i32);
}

struct OwnedWorker(*mut RawWorker);

impl Drop for OwnedWorker {
    fn drop(&mut self) {
        unsafe { crustacean_blob_worker_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowBlobWorker {
    host: FlowHost,
    id: Uid,
    database: FlowDatabase,
    worker: Rc<OwnedWorker>,
}

impl FlowBlobWorker {
    fn raw(&self) -> *mut RawWorker {
        self.worker.0
    }
}

impl Hosted for FlowBlobWorker {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }
}

impl Zstd for FlowBlobWorker {
    fn compress(&self, plain: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        FlowZstd.compress(plain)
    }

    fn expand(&self, packed: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        FlowZstd.expand(packed)
    }
}

impl Directory for FlowBlobWorker {
    type Opener = FlowOpener;

    fn opener(&self) -> FlowOpener {
        FlowOpener
    }

    fn metadata(&self, domains: &[DomainId]) -> Operation<Vec<Metadata>> {
        described(unsafe {
            crustacean_blob_worker_locations(self.raw(), domains.as_ptr(), domains.len())
        })
    }

    fn cluster_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_worker_cluster_changed(self.raw()) })
    }

    fn time_metadata(&self, seconds: f64) {
        unsafe { crustacean_blob_time_locations(seconds) };
    }
}

pub struct FlowCall(*mut RawCall);

impl Drop for FlowCall {
    fn drop(&mut self) {
        unsafe { crustacean_blob_call_drop(self.0) };
    }
}

impl Answer<()> for FlowCall {
    fn send(self, outcome: Result<(), Fault>) {
        unsafe { crustacean_blob_call_settle(self.0, Outcome::from(outcome)) };
    }
}

impl FlowCall {
    fn answer<T>(self, outcome: Result<T, Fault>, give: impl FnOnce(*mut RawCall, T)) {
        match outcome {
            Ok(contents) => give(self.0, contents),
            Err(fault) => unsafe { crustacean_blob_call_settle(self.0, Outcome::from(fault)) },
        }
    }
}

struct Shown {
    pointer: Pointer,
    keys: Option<FlowKeys>,
}

impl From<Pointer> for Shown {
    fn from(pointer: Pointer) -> Self {
        Self {
            keys: pointer.keys.as_ref().map(FlowKeys::from),
            pointer,
        }
    }
}

impl From<&Shown> for RawPointer {
    fn from(shown: &Shown) -> Self {
        let file = &shown.pointer.file;
        Self {
            name: file.name.as_ref().into(),
            offset: file.offset,
            length: file.length,
            whole_length: file.whole_length,
            version: file.version.0,
            keys: shown
                .keys
                .as_ref()
                .map_or(FlowCipher::of(std::ptr::null()), FlowKeys::cipher),
        }
    }
}

struct Portion {
    range: KeyRange,
    prefix: Option<Bytes>,
    included: Version,
    snapshot_version: Version,
    snapshot: Option<Shown>,
    deltas: Vec<Shown>,
    recent: Vec<Buffered<FlowBatch>>,
}

impl From<Chunk<FlowBatch>> for Portion {
    fn from(chunk: Chunk<FlowBatch>) -> Self {
        Self {
            range: chunk.range,
            prefix: chunk.prefix,
            included: chunk.included,
            snapshot_version: chunk.snapshot_version,
            snapshot: chunk.snapshot.map(Shown::from),
            deltas: chunk.deltas.into_iter().map(Shown::from).collect(),
            recent: chunk.recent,
        }
    }
}

struct Laid {
    prefix: Option<Items<u8>>,
    snapshot: Option<RawPointer>,
    deltas: Vec<RawPointer>,
    recent: Vec<RawRecent>,
}

impl From<&Portion> for Laid {
    fn from(portion: &Portion) -> Self {
        Self {
            prefix: portion.prefix.as_ref().map(|prefix| prefix.as_ref().into()),
            snapshot: portion.snapshot.as_ref().map(RawPointer::from),
            deltas: portion.deltas.iter().map(RawPointer::from).collect(),
            recent: portion
                .recent
                .iter()
                .map(|recent| RawRecent {
                    batch: recent.batch.raw(),
                    place: recent.place,
                })
                .collect(),
        }
    }
}

fn pointed<T>(item: Option<&T>) -> *const T {
    item.map_or(std::ptr::null(), std::ptr::from_ref)
}

impl Answer<Vec<Chunk<FlowBatch>>> for FlowCall {
    fn send(self, outcome: Result<Vec<Chunk<FlowBatch>>, Fault>) {
        self.answer(outcome, |call, chunks| {
            let portions: Vec<Portion> = chunks.into_iter().map(Portion::from).collect();
            let laid: Vec<Laid> = portions.iter().map(Laid::from).collect();
            let served: Vec<RawServed> = portions
                .iter()
                .zip(&laid)
                .map(|(portion, laid)| RawServed {
                    range: Span::from(&portion.range),
                    prefix: pointed(laid.prefix.as_ref()),
                    included: portion.included.0,
                    snapshot_version: portion.snapshot_version.0,
                    snapshot: pointed(laid.snapshot.as_ref()),
                    deltas: Items::from(&laid.deltas[..]),
                    recent: Items::from(&laid.recent[..]),
                })
                .collect();
            unsafe { crustacean_blob_call_serve(call, Items::from(&served[..])) };
        });
    }
}

impl Answer<Vec<Held>> for FlowCall {
    fn send(self, outcome: Result<Vec<Held>, Fault>) {
        self.answer(outcome, |call, held| {
            let held: Vec<RawHeld> = held
                .iter()
                .map(|held| RawHeld {
                    range: Span::from(&held.range),
                    epoch: held.stamp.epoch,
                    seqno: held.stamp.seqno,
                })
                .collect();
            unsafe { crustacean_blob_call_list(call, Items::from(&held[..])) };
        });
    }
}

impl Answer<Version> for FlowCall {
    fn send(self, outcome: Result<Version, Fault>) {
        self.answer(outcome, |call, version| unsafe {
            crustacean_blob_call_version(call, version.0);
        });
    }
}

const NO_TENANT: i64 = -1;

fn opened(call: u64) -> Call<FlowBlobWorker> {
    let call = FlowCall(call as *mut RawCall);
    let view = unsafe { crustacean_blob_call_view(call.0) };
    let range = || unsafe { view.range.to_range() };
    let stamp = Stamp {
        epoch: view.first,
        seqno: view.second,
    };
    match view.kind {
        0 => {
            let request = ReadRequest {
                range: range(),
                since: Version(view.first),
                until: Version(view.second),
                tenant: Some(view.tenant).filter(|tenant| *tenant != NO_TENANT),
                beginning: flagged(view.option, Beginning::Collapsible, Beginning::Fixed),
                detail: flagged(view.other, Detail::Summary, Detail::Files),
                asked: view.asked,
            };
            Call::Read(request, call)
        }
        1 => {
            let manager = unsafe { crustacean_blob_call_manager(call.0) };
            Call::Follow(view.first, FlowManager::received(manager))
        }
        2 => {
            let assignment = Assignment {
                range: range(),
                stamp,
                assigning: flagged(view.option, Assigning::Continue, Assigning::Normal),
            };
            Call::Assign(assignment, call)
        }
        3 => {
            let revocation = Revocation {
                range: range(),
                stamp,
            };
            Call::Revoke(revocation, call)
        }
        4 => Call::List(view.first, call),
        5 => Call::Halt {
            epoch: view.first,
            by: Uid(view.requester),
            answer: call,
        },
        6 => Call::MinimumVersion(Version(view.first), call),
        _ => {
            let request = FlushRequest {
                epoch: view.first,
                range: range(),
                version: Version(view.second),
                after: flagged(view.option, After::Compaction, After::Nothing),
            };
            Call::Flush(request, call)
        }
    }
}

struct OwnedManager(*mut RawManager);

impl Drop for OwnedManager {
    fn drop(&mut self) {
        unsafe { crustacean_blob_manager_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowManager(Rc<OwnedManager>);

impl FlowManager {
    fn received(manager: *mut RawManager) -> Self {
        Self(Rc::new(OwnedManager(manager)))
    }

    fn raw(&self) -> *mut RawManager {
        self.0.0
    }
}

impl PartialEq for FlowManager {
    fn eq(&self, other: &Self) -> bool {
        unsafe { crustacean_blob_manager_same(self.raw(), other.raw()) != 0 }
    }
}

impl Manager for FlowManager {
    fn ready(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_manager_ready(self.raw()) })
    }

    fn send(&self, status: &Status) -> Result<(), Fault> {
        let proposed: Option<Items<u8>> = status
            .proposed_split
            .as_ref()
            .map(|key| key.as_ref().into());
        let merging = status.notice == Notice::Mergeable;
        let hot = status.notice == Notice::Split(Pace::WriteHot);
        let notice = RawNotice {
            range: Span::from(&status.range),
            granule: status.granule,
            split: i32::from(!merging),
            write_hot: i32::from(hot),
            too_big: i32::from(status.notice == Notice::TooBig),
            mergeable: i32::from(merging),
            continued: status.continued,
            original: status.original,
            since: status.since.0,
            blocked: status.blocked.0,
            proposed: pointed(proposed.as_ref()),
        };
        unsafe { crustacean_blob_manager_send(self.raw(), &notice) }.finished()
    }

    fn refuse(&self, fault: Fault) {
        unsafe { crustacean_blob_manager_refuse(self.raw(), Outcome::from(fault)) };
    }

    fn limit(&self) {
        unsafe { crustacean_blob_manager_limit(self.raw()) };
    }
}

struct OwnedBatch(*mut RawBatch);

impl Drop for OwnedBatch {
    fn drop(&mut self) {
        unsafe { crustacean_blob_batch_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowBatch(Rc<OwnedBatch>);

unsafe fn text<'a>(first: *const u8, length: usize) -> &'a [u8] {
    match length {
        0 => &[],
        length => unsafe { std::slice::from_raw_parts(first, length) },
    }
}

impl RawMutation {
    unsafe fn key<'a>(self) -> &'a [u8] {
        unsafe { text(self.first, self.first_length) }
    }

    unsafe fn value<'a>(self) -> &'a [u8] {
        unsafe { text(self.second, self.second_length) }
    }

    unsafe fn change<'a>(self) -> Result<Change<'a>, Fault> {
        let (first, second) = unsafe { (self.key(), self.value()) };
        match self.kind {
            SET => Ok(Change::Set {
                key: first,
                value: second,
            }),
            CLEAR_RANGE => Interval::new(first, second)
                .map(Change::clear)
                .map_err(Fault::genuine),
            _ => Err(Fault::violated("a change feed holds sets and clears")),
        }
    }
}

impl FlowBatch {
    fn raw(&self) -> *const RawBatch {
        self.0.0
    }

    fn deltas(&self) -> &[RawDelta] {
        unsafe { crustacean_blob_batch_deltas(self.raw()).detached() }
    }

    fn within(&self, delta: &RawDelta) -> &[RawMutation] {
        let mutations = unsafe { crustacean_blob_batch_mutations(self.raw()).detached() };
        &mutations[delta.first..delta.first + delta.count]
    }

    fn cargo(&self, delta: &RawDelta) -> Cargo {
        match self.within(delta) {
            [] => Cargo::Nothing,
            [only] if unsafe { only.key() } == LAST_EPOCH_END => {
                let version = unsafe { only.value() }.first_chunk();
                let version = version.expect("a rollback names its version");
                Cargo::Rollback(Version(i64::from_le_bytes(*version)))
            }
            mutations => {
                let bytes = mutations.iter().map(|mutation| i64::from(mutation.bytes));
                Cargo::Changes(bytes.sum::<i64>() as u64)
            }
        }
    }
}

impl Batch for FlowBatch {
    fn summaries(&self) -> Vec<Summary> {
        self.deltas()
            .iter()
            .map(|delta| Summary {
                version: Version(delta.version),
                cargo: self.cargo(delta),
                logical_bytes: delta.bytes,
            })
            .collect()
    }

    fn mutations(&self, place: usize) -> Result<Vec<Mutation<'_>>, Fault> {
        let delta = &self.deltas()[place];
        self.within(delta)
            .iter()
            .map(|mutation| {
                Ok(Mutation {
                    version: Version(delta.version),
                    change: unsafe { mutation.change() }?,
                })
            })
            .collect()
    }
}

struct OwnedFeed(*mut RawFeed);

impl Drop for OwnedFeed {
    fn drop(&mut self) {
        unsafe { crustacean_blob_feed_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowWorkerFeed {
    feed: Rc<OwnedFeed>,
    worker: Rc<OwnedWorker>,
}

impl PartialEq for FlowWorkerFeed {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.feed, &other.feed)
    }
}

type Prefix = Operation<Bytes>;

#[exported]
pub unsafe extern "C-unwind" fn crustacean_blob_prefix_fetch(
    prefix: *mut c_void,
    completion: RawCompletion,
) -> u64 {
    let prefix = *unsafe { Box::from_raw(prefix.cast::<Prefix>()) };
    completion.run(prefix)
}

impl Feed for FlowWorkerFeed {
    type Batch = FlowBatch;

    fn follow(&self, course: &Course, prefix: Prefix) -> Operation<()> {
        let feed = feed_key(course.granule);
        let raw = RawCourse {
            feed: feed.as_ref().into(),
            since: course.since.0,
            until: course.until.0,
            range: Span::from(&course.range),
            of_parent: i32::from(course.parentage == Parentage::Parent),
        };
        let prefix = Box::into_raw(Box::new(prefix)).cast();
        finished(unsafe { crustacean_blob_feed_follow(self.worker.0, self.feed.0, &raw, prefix) })
    }

    fn next(&self) -> Operation<FlowBatch> {
        started(unsafe { crustacean_blob_feed_next(self.feed.0) })
            .map_ok(|batch| FlowBatch(Rc::new(OwnedBatch(batch as *mut RawBatch))))
            .boxed_local()
    }

    fn version(&self) -> Version {
        Version(unsafe { crustacean_blob_feed_version(self.feed.0) })
    }

    fn popped(&self) -> Version {
        Version(unsafe { crustacean_blob_feed_popped(self.feed.0) })
    }

    fn at_least(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_blob_feed_at_least(self.feed.0, version.0) })
    }
}

struct OwnedRows(*mut RawRowStream);

impl Drop for OwnedRows {
    fn drop(&mut self) {
        unsafe { crustacean_blob_rows_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowRows(Rc<OwnedRows>);

fn gathered(page: *mut RawRowPage) -> RowPage {
    let view = unsafe { crustacean_blob_rows_view(page) };
    let rows = unsafe { view.unaligned() }.map(|row| unsafe { row.as_row() });
    let gathered = rows.collect::<RowPage>();
    unsafe { crustacean_blob_rows_release(page) };
    gathered
}

impl RowStream for FlowRows {
    fn next(&self) -> Operation<RowPage> {
        started(unsafe { crustacean_blob_rows_next(self.0.0) })
            .map_ok(|page| gathered(page as *mut RawRowPage))
            .boxed_local()
    }
}

#[derive(Clone)]
pub struct FlowDisk {
    disk: NonNull<RawDisk>,
    worker: Rc<OwnedWorker>,
}

impl Disk for FlowDisk {
    fn open(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_disk_open(self.disk.as_ptr()) })
    }

    fn remember(&self, worker: Uid) {
        let id = worker.bytes();
        let (key, value) = (DISK_ID.into(), id.as_ref().into());
        unsafe { crustacean_blob_disk_set(self.disk.as_ptr(), key, value) };
    }

    fn commit(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_disk_commit(self.disk.as_ptr()) })
    }

    fn recall(&self) -> Operation<Option<Uid>> {
        perhaps(unsafe { crustacean_blob_disk_get(self.disk.as_ptr(), DISK_ID.into()) })
            .map(|id| {
                id?.map(|id| {
                    let id = Bytes::from(id);
                    Uid::read(&mut Reader::new(&id))
                })
                .transpose()
            })
            .boxed_local()
    }

    fn serve_client(&self) {
        unsafe { crustacean_blob_disk_serve_client(self.worker.0) };
    }

    fn close(&self, fate: DiskFate) {
        let discarded = i32::from(fate == DiskFate::Discarded);
        unsafe { crustacean_blob_disk_close(self.disk.as_ptr(), discarded) };
    }
}

impl World for FlowBlobWorker {
    type Office = FlowOffice;
    type Database = FlowDatabase;
    type Cipher = FlowKeys;
    type Feed = FlowWorkerFeed;
    type Manager = FlowManager;
    type Rows = FlowRows;
    type Disk = FlowDisk;
    type Done = FlowCall;
    type ReadAnswer = FlowCall;
    type ListAnswer = FlowCall;
    type VersionAnswer = FlowCall;

    fn id(&self) -> Uid {
        self.id
    }

    fn office(&self) -> &FlowOffice {
        &OFFICE
    }

    fn database(&self) -> &FlowDatabase {
        &self.database
    }

    fn beneath(&self, transaction: &FlowTransaction) -> FlowTransaction {
        let beneath = unsafe { crustacean_transaction_beneath(transaction.raw()) };
        FlowTransaction::received(beneath)
    }

    fn next_granule_call(&self) -> Operation<Call<Self>> {
        started(unsafe { crustacean_blob_worker_granule_call(self.raw()) })
            .map_ok(opened)
            .boxed_local()
    }

    fn next_upkeep_call(&self) -> Operation<Call<Self>> {
        started(unsafe { crustacean_blob_worker_upkeep_call(self.raw()) })
            .map_ok(opened)
            .boxed_local()
    }

    fn answer_health_checks(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_worker_health(self.raw()) })
    }

    fn count(&self, counter: Counter, amount: i64) {
        unsafe { crustacean_blob_worker_count(self.raw(), counter as u32, amount) };
    }

    fn shift(&self, gauge: Gauge, amount: i64) {
        unsafe { crustacean_blob_worker_shift(self.raw(), gauge as u32, amount) };
    }

    fn gauge(&self, gauge: Gauge) -> i64 {
        unsafe { crustacean_blob_worker_shift(self.raw(), gauge as u32, 0) }
    }

    fn measure(&self, latency: Latency, seconds: f64) {
        unsafe { crustacean_blob_worker_measure(self.raw(), latency as u32, seconds) };
    }

    fn take(&self, budget: Budget, amount: i64) -> Operation<()> {
        finished(unsafe { crustacean_blob_worker_take(self.raw(), budget as u32, amount) })
    }

    fn give_back(&self, budget: Budget, amount: i64) {
        unsafe { crustacean_blob_worker_give_back(self.raw(), budget as u32, amount) };
    }

    fn available(&self, budget: Budget) -> i64 {
        unsafe { crustacean_blob_worker_available(self.raw(), budget as u32) }
    }

    fn resident_memory(&self) -> i64 {
        unsafe { crustacean_blob_worker_memory(self.raw()) }
    }

    fn note_memory(&self, estimated: i64) {
        unsafe { crustacean_blob_worker_note_memory(self.raw(), estimated) };
    }

    fn random_filter(&self) -> Filter {
        let filter = unsafe { crustacean_random_filter() };
        Filter::from_tag(filter).expect("a known filter was drawn")
    }

    fn random_vector(&self) -> Bytes {
        random_bytes(VECTOR_BYTES)
    }

    fn latest_key(&self, domain: DomainId) -> Operation<CipherKey> {
        forged(unsafe { crustacean_blob_worker_latest_key(self.raw(), domain.0) })
    }

    fn latest_header_key(&self) -> Operation<CipherKey> {
        forged(unsafe { crustacean_blob_worker_header_key(self.raw()) })
    }

    fn known_key(&self, details: Details) -> Operation<CipherKey> {
        forged(unsafe { crustacean_blob_worker_known_key(self.raw(), sought(details)) })
    }

    fn cipher(&self, keys: &CipherKeys) -> FlowKeys {
        FlowKeys::from(keys)
    }

    fn new_feed(&self) -> FlowWorkerFeed {
        FlowWorkerFeed {
            feed: Rc::new(OwnedFeed(unsafe { crustacean_blob_feed_new(self.raw()) })),
            worker: self.worker.clone(),
        }
    }

    fn pop_feed(&self, granule: GranuleId, version: Version) -> Operation<()> {
        let feed = feed_key(granule);
        finished(unsafe {
            crustacean_blob_worker_pop_feed(self.raw(), feed.as_ref().into(), version.0)
        })
    }

    fn load(&self, range: &KeyRange) -> Operation<Load> {
        started(unsafe { crustacean_blob_worker_load(self.raw(), range.into()) })
            .map_ok(|load| unsafe { crustacean_blob_load_take(load as *mut RawLoad) })
            .boxed_local()
    }

    fn new_rows(&self) -> FlowRows {
        FlowRows(Rc::new(OwnedRows(unsafe { crustacean_blob_rows_new() })))
    }

    fn stream(
        &self,
        transaction: &FlowTransaction,
        range: &KeyRange,
        rows: &FlowRows,
    ) -> Operation<()> {
        finished(unsafe { crustacean_blob_rows_stream(transaction.raw(), range.into(), rows.0.0) })
    }

    fn minimum_version(&self, latest: Version, desired: Version) -> Version {
        Version(unsafe { crustacean_blob_worker_minimum_version(self.raw(), latest.0, desired.0) })
    }

    fn no_manager(&self) -> FlowManager {
        FlowManager::received(unsafe { crustacean_blob_manager_none() })
    }

    fn is_hurried(&self) -> bool {
        unsafe { crustacean_blob_hurried() != 0 }
    }

    fn restart_due(&self) -> bool {
        unsafe { crustacean_blob_restart_due() != 0 }
    }

    fn cancel_restart(&self) {
        unsafe { crustacean_blob_cancel_restart() };
    }

    fn registration(&self) -> Bytes {
        Text::received(unsafe { crustacean_blob_worker_registration(self.raw()) })
            .to_vec()
            .into()
    }

    fn affinity(&self, previous: Uid) -> Bytes {
        Text::received(unsafe { crustacean_blob_worker_affinity(previous) })
            .to_vec()
            .into()
    }

    fn encryption(&self) -> Operation<Encryption> {
        started(unsafe { crustacean_blob_worker_encryption(self.raw()) })
            .map_ok(|mode| match mode {
                1 => Encryption::DomainAware,
                2 => Encryption::ClusterAware,
                _ => Encryption::Disabled,
            })
            .boxed_local()
    }

    fn disk(&self) -> Option<FlowDisk> {
        NonNull::new(unsafe { crustacean_blob_worker_disk(self.raw()) }).map(|disk| FlowDisk {
            disk,
            worker: self.worker.clone(),
        })
    }

    fn announce(&self, outcome: Result<(), Fault>) {
        unsafe { crustacean_blob_worker_announce(self.raw(), Outcome::from(outcome)) };
    }

    fn is_announced(&self) -> bool {
        unsafe { crustacean_blob_worker_announced(self.raw()) != 0 }
    }
}

#[repr(C)]
pub struct RawKnobs {
    tuning: Tuning,
    delta_file_bytes: i64,
    delta_chunk_bytes: i64,
    snapshot_file_bytes: i64,
    snapshot_chunk_bytes: i64,
    filter: i32,
    whole_uploads: i32,
    logical_sizes: i32,
    early_stop: i32,
    resnapshot_budget: i64,
    delta_budget: i64,
    hot_versions: i64,
    merging: i32,
    merge_delay: f64,
    merge_threshold: f64,
    least_shard_writes: i64,
    spin_delay: f64,
    split_fanout: i64,
    life_versions: i64,
    flush_cleanup_delay: f64,
    read_driven: i32,
    read_factor: i64,
    read_driven_parallelism: i64,
    grv_spacing: i64,
    grv_history: i64,
    grv_idle: f64,
    grv_batching: f64,
    request_timeout: f64,
    feed_lag: f64,
    rejecting: i32,
    full_memory: i64,
    restore_page: i32,
    disks: i32,
    most_tenants: i64,
}

impl From<&RawKnobs> for Knobs {
    fn from(raw: &RawKnobs) -> Self {
        let switch = |on| flagged(on, Switch::On, Switch::Off);
        Self {
            tuning: raw.tuning,
            delta_file_bytes: raw.delta_file_bytes,
            delta_chunk_bytes: raw.delta_chunk_bytes as usize,
            snapshot_file_bytes: raw.snapshot_file_bytes,
            snapshot_chunk_bytes: raw.snapshot_chunk_bytes as usize,
            filter: Filter::from_tag(raw.filter).ok(),
            upload: flagged(raw.whole_uploads, Upload::Whole, Upload::InParts),
            sizing: flagged(raw.logical_sizes, Sizing::Logical, Sizing::Stored),
            early_stop: flagged(raw.early_stop, EarlyStop::Allowed, EarlyStop::Forbidden),
            resnapshot_budget: raw.resnapshot_budget,
            delta_budget: raw.delta_budget,
            hot_versions: raw.hot_versions,
            merging: switch(raw.merging),
            merge_delay: raw.merge_delay,
            merge_threshold: raw.merge_threshold,
            least_shard_writes: raw.least_shard_writes,
            spin_delay: raw.spin_delay,
            split_fanout: raw.split_fanout as usize,
            life_versions: raw.life_versions,
            flush_cleanup_delay: raw.flush_cleanup_delay,
            read_driven: switch(raw.read_driven),
            read_factor: raw.read_factor,
            read_driven_parallelism: raw.read_driven_parallelism as usize,
            grv_spacing: raw.grv_spacing,
            grv_history: raw.grv_history as usize,
            grv_idle: raw.grv_idle,
            grv_batching: raw.grv_batching,
            request_timeout: raw.request_timeout,
            feed_lag: raw.feed_lag,
            rejecting: switch(raw.rejecting),
            full_memory: raw.full_memory,
            restore_page: raw.restore_page,
            disks: switch(raw.disks),
            most_tenants: raw.most_tenants as usize,
        }
    }
}

#[repr(C)]
pub struct RawOffer {
    recovering: i32,
    tenant_locations: i32,
    location: Items<u8>,
    knobs: RawKnobs,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_blob_worker_serve(
    worker: *mut RawWorker,
    database: NonNull<c_void>,
    id: Uid,
    offer: &RawOffer,
    completion: RawCompletion,
) -> u64 {
    let world = FlowBlobWorker {
        host: FlowHost { id: id.0 },
        id,
        database: unsafe { FlowDatabase::retained(database) },
        worker: Rc::new(OwnedWorker(worker)),
    };
    let offer = Offer {
        start: flagged(offer.recovering, Start::Recovering, Start::Recruited),
        source: flagged(offer.tenant_locations, Source::Tenant, Source::Shared),
        location: unsafe { offer.location.as_slice() }.to_vec(),
        knobs: Knobs::from(&offer.knobs),
    };
    completion.run(serve(world, offer))
}
