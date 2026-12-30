use std::{cell::RefCell, collections::BTreeMap, ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_backup::uid::Uid;
use crustacean_blob::{
    boundary::{Change, Mutation},
    container::Zstd,
    evaluation::Stamp,
    lineage::GranuleId,
    merging::Limits,
};
use crustacean_core::{
    address::Address, error::ErrorCode, interval::Interval, key::KeyRange, version::Version,
};
use crustacean_encryption::{key::DomainId, metadata::Metadata};
use crustacean_exported::exported;
use crustacean_granules::{
    manager::{
        service::{Offer, serve},
        world::{
            Archive, Call, Candidate, Counter, Gauge, Keeping, Knobs, Limit, Order, Peer, Points,
            Residence, Safety, Statuses, World,
        },
    },
    migrating::LogShelf,
    reading::{Chunk, Sealed},
    records::StoredFile,
    tenants::{Directory, Source},
    worker::world::{
        After, Answer, Assigning, Assignment, Encryption, FlushRequest, Held, Load, Notice, Pace,
        Revocation, Status, Switch,
    },
};
use crustacean_management::exclusion::Exclusion;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    database::{FlowDatabase, FlowTransaction, RawTransaction},
    depot::FlowOpener,
    flow::{Outcome, RawCompletion, RawOperation, Text, finished, started},
    granule::{FlowCipher, FlowZstd},
    granule_restoring::{Clerk, RawManifestKnobs, explained},
    host::FlowHost,
    inquiry::described,
    management::{FlowOffice, OFFICE},
    memory::{Items, Span, flagged},
    warden::RawAddress,
};

type RawBureau = c_void;
type RawLoad = c_void;
type RawCall = c_void;
type RawPeer = c_void;
type RawPoints = c_void;
type RawPoint = c_void;
type RawStatuses = c_void;
type RawReport = c_void;
type RawHoldings = c_void;
type RawCandidate = c_void;
type RawChunks = c_void;
type RawChunk = c_void;
type RawLogs = c_void;

const NONE: i64 = -1;
const SET: u32 = 0;

#[repr(C)]
struct RawPeerView {
    id: Uid,
    home: RawAddress,
    address: RawAddress,
}

#[repr(C)]
struct RawOrder {
    range: Span,
    epoch: i64,
    seqno: i64,
    option: i32,
}

#[repr(C)]
struct RawHeld {
    range: Span,
    epoch: i64,
    seqno: i64,
}

#[repr(C)]
struct RawStatus {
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
    proposes: i32,
    proposed: Items<u8>,
}

#[repr(C)]
struct RawCandidateView {
    worker: Uid,
    locality: *mut c_void,
    home: RawAddress,
    address: RawAddress,
}

#[repr(C)]
struct RawFile {
    name: Items<u8>,
    offset: i64,
    length: i64,
    whole_length: i64,
    version: i64,
    keys: *const c_void,
}

#[repr(C)]
struct RawDelta {
    version: i64,
    kind: u32,
    first: Items<u8>,
    second: Items<u8>,
}

unsafe extern "C-unwind" {
    fn crustacean_blob_bureau_drop(bureau: *mut RawBureau);
    fn crustacean_blob_bureau_call(bureau: *mut RawBureau) -> *mut RawOperation;
    fn crustacean_blob_bureau_close(bureau: *mut RawBureau);
    fn crustacean_bureau_call_kind(call: *const RawCall) -> u32;
    fn crustacean_bureau_call_requester(call: *const RawCall) -> Uid;
    fn crustacean_bureau_call_exclusions(call: *const RawCall) -> usize;
    fn crustacean_bureau_call_exclusion(call: *const RawCall, index: usize) -> RawAddress;
    fn crustacean_bureau_call_answer(call: *const RawCall, amount: i64);
    fn crustacean_bureau_call_drop(call: *mut RawCall);
    fn crustacean_blob_bureau_count(bureau: *mut RawBureau, counter: u32, amount: i64);
    fn crustacean_blob_bureau_gauge(bureau: *mut RawBureau, gauge: u32, amount: i64);
    fn crustacean_blob_bureau_locations(
        bureau: *mut RawBureau,
        domains: *const DomainId,
        count: usize,
    ) -> *mut RawOperation;
    fn crustacean_blob_bureau_cluster_changed(bureau: *mut RawBureau) -> *mut RawOperation;
    fn crustacean_blob_time_locations(seconds: f64);
    fn crustacean_blob_bureau_elected(bureau: *mut RawBureau) -> i64;
    fn crustacean_blob_bureau_load(bureau: *mut RawBureau, range: Span) -> *mut RawOperation;
    fn crustacean_blob_load_take(load: *mut RawLoad) -> Load;
    fn crustacean_blob_bureau_points(
        bureau: *mut RawBureau,
        range: Span,
        bytes: i64,
        written_per_ksec: i64,
    ) -> *mut RawPoints;
    fn crustacean_blob_points_next(points: *mut RawPoints) -> *mut RawOperation;
    fn crustacean_blob_point_view(point: *const RawPoint) -> Items<u8>;
    fn crustacean_blob_point_drop(point: *mut RawPoint);
    fn crustacean_blob_points_drop(points: *mut RawPoints);
    fn crustacean_blob_bureau_verify(bureau: *mut RawBureau, range: Span) -> *mut RawOperation;
    fn crustacean_blob_peer_decode(stored: Items<u8>) -> *mut RawPeer;
    fn crustacean_blob_peer_clone(peer: *const RawPeer) -> *mut RawPeer;
    fn crustacean_blob_peer_drop(peer: *mut RawPeer);
    fn crustacean_blob_peer_view(peer: *const RawPeer) -> RawPeerView;
    fn crustacean_blob_bureau_near(bureau: *mut RawBureau, peer: *const RawPeer) -> i32;
    fn crustacean_blob_bureau_known_peer(bureau: *mut RawBureau, worker: Uid) -> *mut RawPeer;
    fn crustacean_blob_bureau_remember_peer(bureau: *mut RawBureau, peer: *const RawPeer);
    fn crustacean_blob_peer_failure(peer: *const RawPeer) -> *mut RawOperation;
    fn crustacean_blob_peer_assign(
        peer: *const RawPeer,
        order: *const RawOrder,
    ) -> *mut RawOperation;
    fn crustacean_blob_peer_revoke(
        peer: *const RawPeer,
        order: *const RawOrder,
    ) -> *mut RawOperation;
    fn crustacean_blob_peer_halt(peer: *const RawPeer, epoch: i64, by: Uid) -> *mut RawOperation;
    fn crustacean_blob_peer_flush(
        peer: *const RawPeer,
        order: *const RawOrder,
    ) -> *mut RawOperation;
    fn crustacean_blob_peer_holdings(peer: *const RawPeer, epoch: i64) -> *mut RawOperation;
    fn crustacean_blob_holdings_count(holdings: *const RawHoldings) -> usize;
    fn crustacean_blob_holdings_view(holdings: *const RawHoldings, index: usize) -> RawHeld;
    fn crustacean_blob_holdings_drop(holdings: *mut RawHoldings);
    fn crustacean_blob_peer_follow(peer: *const RawPeer, epoch: i64) -> *mut RawStatuses;
    fn crustacean_blob_statuses_next(statuses: *mut RawStatuses) -> *mut RawOperation;
    fn crustacean_blob_statuses_drop(statuses: *mut RawStatuses);
    fn crustacean_blob_report_view(report: *const RawReport) -> RawStatus;
    fn crustacean_blob_report_drop(report: *mut RawReport);
    fn crustacean_blob_bureau_excluded(bureau: *mut RawBureau) -> usize;
    fn crustacean_blob_bureau_exclusions(bureau: *mut RawBureau, places: *mut RawAddress);
    fn crustacean_blob_bureau_exclusions_changed(bureau: *mut RawBureau) -> *mut RawOperation;
    fn crustacean_blob_bureau_open_recruitment(bureau: *mut RawBureau);
    fn crustacean_blob_bureau_recruiter_changed(bureau: *mut RawBureau) -> *mut RawOperation;
    fn crustacean_blob_bureau_forget_request(bureau: *mut RawBureau);
    fn crustacean_blob_bureau_recruit(
        bureau: *mut RawBureau,
        unwanted: Items<RawAddress>,
    ) -> *mut RawOperation;
    fn crustacean_blob_candidate_view(candidate: *const RawCandidate) -> RawCandidateView;
    fn crustacean_blob_candidate_employ(
        candidate: *const RawCandidate,
        request: Uid,
        worker: Uid,
        encryption: i32,
    ) -> *mut RawOperation;
    fn crustacean_blob_candidate_drop(candidate: *mut RawCandidate);
    fn crustacean_blob_bureau_encryption(bureau: *mut RawBureau) -> *mut RawOperation;
    fn crustacean_transaction_beneath(transaction: *mut RawTransaction) -> *mut RawTransaction;
    fn crustacean_transaction_bypass_cache(transaction: *mut RawTransaction) -> Outcome;
    fn crustacean_transaction_read_chunks(
        transaction: *mut RawTransaction,
        range: Span,
        version: i64,
    ) -> *mut RawOperation;
    fn crustacean_blob_chunks_count(chunks: *const RawChunks) -> usize;
    fn crustacean_blob_chunks_at(chunks: *const RawChunks, index: usize) -> *mut RawChunk;
    fn crustacean_blob_chunks_drop(chunks: *mut RawChunks);
    fn crustacean_blob_chunk_range(chunk: *const RawChunk) -> Span;
    fn crustacean_blob_chunk_included(chunk: *const RawChunk) -> i64;
    fn crustacean_blob_chunk_snapshot(chunk: *const RawChunk, file: *mut RawFile) -> i32;
    fn crustacean_blob_chunk_deltas(chunk: *const RawChunk) -> Items<RawFile>;
    fn crustacean_blob_chunk_recent(chunk: *const RawChunk) -> Items<RawDelta>;
    fn crustacean_blob_chunk_drop(chunk: *mut RawChunk);
    fn crustacean_blob_bureau_start_check_limit(bureau: *mut RawBureau);
    fn crustacean_blob_bureau_allowance(bureau: *mut RawBureau, bytes: i64) -> *mut RawOperation;
    fn crustacean_blob_logs_open(folder: Items<u8>) -> Outcome;
    fn crustacean_blob_logs_latest(logs: *mut RawLogs) -> *mut RawOperation;
    fn crustacean_blob_logs_expire(logs: *mut RawLogs, version: i64) -> *mut RawOperation;
    fn crustacean_blob_logs_drop(logs: *mut RawLogs);
    fn crustacean_blob_hurried() -> i32;
    fn crustacean_blob_bureau_dumping() -> i32;
    fn crustacean_blob_bureau_restart_due() -> i32;
    fn crustacean_blob_bureau_cancel_restart();
}

struct Owned {
    raw: *mut c_void,
    release: unsafe extern "C-unwind" fn(*mut c_void),
}

impl Drop for Owned {
    fn drop(&mut self) {
        unsafe { (self.release)(self.raw) };
    }
}

impl Owned {
    fn received(value: u64, release: unsafe extern "C-unwind" fn(*mut c_void)) -> Self {
        Self {
            raw: value as *mut c_void,
            release,
        }
    }
}

#[derive(Clone)]
pub struct FlowBlobBureau {
    clerk: Clerk,
    id: Uid,
    database: FlowDatabase,
    bureau: Rc<Owned>,
}

impl FlowBlobBureau {
    fn raw(&self) -> *mut RawBureau {
        self.bureau.raw
    }
}

impl Hosted for FlowBlobBureau {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        self.clerk.host()
    }
}

impl Zstd for FlowBlobBureau {
    fn compress(&self, plain: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        FlowZstd.compress(plain)
    }

    fn expand(&self, packed: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        FlowZstd.expand(packed)
    }
}

impl LogShelf for FlowBlobBureau {
    fn latest_folder(&self, base: &Bytes) -> Operation<Option<Bytes>> {
        self.clerk.latest_folder(base)
    }
}

impl Directory for FlowBlobBureau {
    type Opener = FlowOpener;

    fn opener(&self) -> FlowOpener {
        FlowOpener
    }

    fn metadata(&self, domains: &[DomainId]) -> Operation<Vec<Metadata>> {
        described(unsafe {
            crustacean_blob_bureau_locations(self.raw(), domains.as_ptr(), domains.len())
        })
    }

    fn cluster_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_bureau_cluster_changed(self.raw()) })
    }

    fn time_metadata(&self, seconds: f64) {
        unsafe { crustacean_blob_time_locations(seconds) };
    }
}

pub struct FlowBureauCall(Owned);

impl Answer<()> for FlowBureauCall {
    fn send(self, _outcome: Result<(), Fault>) {
        unsafe { crustacean_bureau_call_answer(self.0.raw, 0) };
    }
}

impl Answer<Safety> for FlowBureauCall {
    fn send(self, outcome: Result<Safety, Fault>) {
        let safe = i64::from(outcome == Ok(Safety::Safe));
        unsafe { crustacean_bureau_call_answer(self.0.raw, safe) };
    }
}

impl Answer<i64> for FlowBureauCall {
    fn send(self, outcome: Result<i64, Fault>) {
        unsafe { crustacean_bureau_call_answer(self.0.raw, outcome.unwrap_or_default()) };
    }
}

fn opened(call: u64) -> Call<FlowBlobBureau> {
    let call = FlowBureauCall(Owned::received(call, crustacean_bureau_call_drop));
    let raw = call.0.raw;
    match unsafe { crustacean_bureau_call_kind(raw) } {
        0 => Call::Halt(unsafe { crustacean_bureau_call_requester(raw) }, call),
        1 => Call::HaltGranules(unsafe { crustacean_bureau_call_requester(raw) }, call),
        2 => {
            let count = unsafe { crustacean_bureau_call_exclusions(raw) };
            let exclusions = (0..count)
                .map(|index| unsafe { crustacean_bureau_call_exclusion(raw, index) })
                .map(|place| Exclusion::of(&Address::from(place)))
                .collect();
            Call::Exclude(exclusions, call)
        }
        _ => Call::CountBlocked(call),
    }
}

pub struct FlowPoints(Owned);

impl Points for FlowPoints {
    fn next(&self) -> Operation<Bytes> {
        started(unsafe { crustacean_blob_points_next(self.0.raw) })
            .map_ok(|point| {
                let point = Owned::received(point, crustacean_blob_point_drop);
                unsafe { crustacean_blob_point_view(point.raw).to_bytes() }
            })
            .boxed_local()
    }
}

pub struct FlowStatuses(Owned);

impl RawStatus {
    unsafe fn to_status(&self) -> Result<Status, Fault> {
        let notice = match (self.split, self.mergeable, self.too_big, self.write_hot) {
            (0, 0, _, _) => Err(Fault::violated("a worker reports for a reason")),
            (0, _, _, _) => Ok(Notice::Mergeable),
            (_, 0, 0, 0) => Ok(Notice::Split(Pace::Usual)),
            (_, 0, 0, _) => Ok(Notice::Split(Pace::WriteHot)),
            (_, 0, _, _) => Ok(Notice::TooBig),
            _ => Err(Fault::violated("a worker reports for one reason")),
        }?;
        Ok(Status {
            range: unsafe { self.range.to_range() },
            granule: self.granule,
            notice,
            continued: self.continued,
            original: self.original,
            since: Version(self.since),
            blocked: Version(self.blocked),
            proposed_split: (self.proposes != 0).then(|| unsafe { self.proposed.to_bytes() }),
        })
    }
}

impl Statuses for FlowStatuses {
    fn next(&self) -> Operation<Status> {
        started(unsafe { crustacean_blob_statuses_next(self.0.raw) })
            .map(|report| {
                let report = Owned::received(report?, crustacean_blob_report_drop);
                unsafe { crustacean_blob_report_view(report.raw).to_status() }
            })
            .boxed_local()
    }
}

pub struct FlowPeer(Owned);

impl Clone for FlowPeer {
    fn clone(&self) -> Self {
        Self::received(unsafe { crustacean_blob_peer_clone(self.0.raw) })
    }
}

impl FlowPeer {
    fn received(raw: *mut RawPeer) -> Self {
        Self(Owned {
            raw,
            release: crustacean_blob_peer_drop,
        })
    }

    fn view(&self) -> RawPeerView {
        unsafe { crustacean_blob_peer_view(self.0.raw) }
    }
}

fn holdings(answer: u64) -> Option<Vec<Held>> {
    (answer != 0).then(|| {
        let answer = Owned::received(answer, crustacean_blob_holdings_drop);
        let count = unsafe { crustacean_blob_holdings_count(answer.raw) };
        (0..count)
            .map(|index| unsafe { crustacean_blob_holdings_view(answer.raw, index) })
            .map(|held| Held {
                range: unsafe { held.range.to_range() },
                stamp: Stamp {
                    epoch: held.epoch,
                    seqno: held.seqno,
                },
            })
            .collect()
    })
}

impl Peer for FlowPeer {
    type Statuses = FlowStatuses;

    fn id(&self) -> Uid {
        self.view().id
    }

    fn home(&self) -> Address {
        self.view().home.into()
    }

    fn address(&self) -> Address {
        self.view().address.into()
    }

    fn failure(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_peer_failure(self.0.raw) })
    }

    fn assign(&self, assignment: &Assignment) -> Operation<()> {
        let order = RawOrder {
            range: Span::from(&assignment.range),
            epoch: assignment.stamp.epoch,
            seqno: assignment.stamp.seqno,
            option: i32::from(assignment.assigning == Assigning::Continue),
        };
        finished(unsafe { crustacean_blob_peer_assign(self.0.raw, &order) })
    }

    fn revoke(&self, revocation: &Revocation, keeping: Keeping) -> Operation<()> {
        let order = RawOrder {
            range: Span::from(&revocation.range),
            epoch: revocation.stamp.epoch,
            seqno: revocation.stamp.seqno,
            option: i32::from(keeping == Keeping::Disposed),
        };
        finished(unsafe { crustacean_blob_peer_revoke(self.0.raw, &order) })
    }

    fn halt(&self, epoch: i64, by: Uid) -> Operation<()> {
        finished(unsafe { crustacean_blob_peer_halt(self.0.raw, epoch, by) })
    }

    fn follow(&self, epoch: i64) -> FlowStatuses {
        FlowStatuses(Owned {
            raw: unsafe { crustacean_blob_peer_follow(self.0.raw, epoch) },
            release: crustacean_blob_statuses_drop,
        })
    }

    fn holdings(&self, epoch: i64) -> Operation<Option<Vec<Held>>> {
        started(unsafe { crustacean_blob_peer_holdings(self.0.raw, epoch) })
            .map_ok(holdings)
            .boxed_local()
    }

    fn flush(&self, request: &FlushRequest) -> Operation<()> {
        let order = RawOrder {
            range: Span::from(&request.range),
            epoch: request.epoch,
            seqno: request.version.0,
            option: i32::from(request.after == After::Compaction),
        };
        finished(unsafe { crustacean_blob_peer_flush(self.0.raw, &order) })
    }
}

#[derive(Clone)]
pub struct FlowCandidate(Rc<Owned>);

impl Candidate for FlowCandidate {
    type Peer = FlowPeer;

    fn residence(&self) -> Residence {
        let view = unsafe { crustacean_blob_candidate_view(self.0.raw) };
        let locality = Text::received(view.locality).to_vec();
        Residence {
            worker: view.worker,
            locality: String::from_utf8_lossy(&locality).into_owned(),
            home: view.home.into(),
            address: view.address.into(),
        }
    }

    fn employ(&self, order: Order) -> Operation<FlowPeer> {
        let encryption = match order.encryption {
            Encryption::Disabled => 0,
            Encryption::DomainAware => 1,
            Encryption::ClusterAware => 2,
        };
        started(unsafe {
            crustacean_blob_candidate_employ(self.0.raw, order.request, order.worker, encryption)
        })
        .map_ok(|peer| FlowPeer::received(peer as *mut RawPeer))
        .boxed_local()
    }
}

pub struct FlowChunk(Owned);

fn sealed(file: &RawFile) -> Sealed<FlowCipher> {
    let version = Version(file.version);
    Sealed {
        file: StoredFile {
            name: unsafe { file.name.to_bytes() },
            offset: file.offset,
            length: file.length,
            whole_length: file.whole_length,
            ..StoredFile::extension(version)
        },
        cipher: (!file.keys.is_null()).then(|| FlowCipher::of(file.keys)),
    }
}

impl RawDelta {
    unsafe fn as_mutation(&self) -> Result<Mutation<'_>, Fault> {
        let (first, second) = unsafe { (self.first.as_slice(), self.second.as_slice()) };
        let change = match self.kind {
            SET => Ok(Change::Set {
                key: first,
                value: second,
            }),
            _ => Interval::new(first, second)
                .map(Change::clear)
                .map_err(Fault::genuine),
        };
        Ok(Mutation {
            version: Version(self.version),
            change: change?,
        })
    }
}

impl Chunk for FlowChunk {
    type Cipher = FlowCipher;

    fn range(&self) -> KeyRange {
        unsafe { crustacean_blob_chunk_range(self.0.raw).to_range() }
    }

    fn included(&self) -> Version {
        Version(unsafe { crustacean_blob_chunk_included(self.0.raw) })
    }

    fn snapshot(&self) -> Option<Sealed<FlowCipher>> {
        let mut file = std::mem::MaybeUninit::uninit();
        let present = unsafe { crustacean_blob_chunk_snapshot(self.0.raw, file.as_mut_ptr()) };
        (present != 0).then(|| sealed(unsafe { file.assume_init_ref() }))
    }

    fn deltas(&self) -> Vec<Sealed<FlowCipher>> {
        let files = unsafe { crustacean_blob_chunk_deltas(self.0.raw).detached() };
        files.iter().map(sealed).collect()
    }

    fn recent(&self) -> Result<Vec<Mutation<'_>>, Fault> {
        let deltas = unsafe { crustacean_blob_chunk_recent(self.0.raw).detached() };
        deltas
            .iter()
            .map(|delta| unsafe { delta.as_mutation() })
            .collect()
    }
}

fn separated(chunks: u64) -> Vec<FlowChunk> {
    let chunks = Owned::received(chunks, crustacean_blob_chunks_drop);
    let count = unsafe { crustacean_blob_chunks_count(chunks.raw) };
    (0..count)
        .map(|index| {
            FlowChunk(Owned {
                raw: unsafe { crustacean_blob_chunks_at(chunks.raw, index) },
                release: crustacean_blob_chunk_drop,
            })
        })
        .collect()
}

pub fn chunks_of(
    transaction: &FlowTransaction,
    range: &KeyRange,
    version: Version,
) -> Operation<Vec<FlowChunk>> {
    started(unsafe {
        crustacean_transaction_read_chunks(transaction.raw(), range.into(), version.0)
    })
    .map_ok(separated)
    .boxed_local()
}

pub struct FlowLogs(Owned);

impl Archive for FlowLogs {
    fn latest(&self) -> Operation<Option<Version>> {
        started(unsafe { crustacean_blob_logs_latest(self.0.raw) })
            .map_ok(|version| Some(Version(version as i64)).filter(|version| version.0 != NONE))
            .boxed_local()
    }

    fn expire(&self, version: Version) -> Operation<()> {
        finished(unsafe { crustacean_blob_logs_expire(self.0.raw, version.0) })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Reign {
    cluster: Uid,
    epoch: i64,
}

thread_local! {
    static REIGNS: RefCell<BTreeMap<Reign, Uid>> = RefCell::default();
}

impl World for FlowBlobBureau {
    type Office = FlowOffice;
    type Database = FlowDatabase;
    type Peer = FlowPeer;
    type Candidate = FlowCandidate;
    type Points = FlowPoints;
    type Chunk = FlowChunk;
    type Archive = FlowLogs;
    type Done = FlowBureauCall;
    type SafetyAnswer = FlowBureauCall;
    type CountAnswer = FlowBureauCall;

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

    fn next_call(&self) -> Operation<Call<Self>> {
        started(unsafe { crustacean_blob_bureau_call(self.raw()) })
            .map_ok(opened)
            .boxed_local()
    }

    fn close(&self) {
        unsafe { crustacean_blob_bureau_close(self.raw()) };
    }

    fn count(&self, counter: Counter, amount: i64) {
        unsafe { crustacean_blob_bureau_count(self.raw(), counter as u32, amount) };
    }

    fn gauge(&self, gauge: Gauge, amount: i64) {
        unsafe { crustacean_blob_bureau_gauge(self.raw(), gauge as u32, amount) };
    }

    fn load(&self, range: &KeyRange) -> Operation<Load> {
        started(unsafe { crustacean_blob_bureau_load(self.raw(), range.into()) })
            .map_ok(|load| unsafe { crustacean_blob_load_take(load as *mut RawLoad) })
            .boxed_local()
    }

    fn split_points(&self, range: &KeyRange, limit: Limit) -> FlowPoints {
        let Limit {
            bytes,
            written_per_ksec,
        } = limit;
        FlowPoints(Owned {
            raw: unsafe {
                crustacean_blob_bureau_points(self.raw(), range.into(), bytes, written_per_ksec)
            },
            release: crustacean_blob_points_drop,
        })
    }

    fn verify(&self, range: &KeyRange) -> Operation<Option<Version>> {
        started(unsafe { crustacean_blob_bureau_verify(self.raw(), range.into()) })
            .map_ok(|version| Some(Version(version as i64)).filter(|version| version.0 != NONE))
            .boxed_local()
    }

    fn peer(&self, stored: &[u8]) -> Result<FlowPeer, Fault> {
        Ok(FlowPeer::received(unsafe {
            crustacean_blob_peer_decode(stored.into())
        }))
    }

    fn is_near(&self, peer: &FlowPeer) -> bool {
        unsafe { crustacean_blob_bureau_near(self.raw(), peer.0.raw) != 0 }
    }

    fn known_peer(&self, worker: Uid) -> Option<FlowPeer> {
        NonNull::new(unsafe { crustacean_blob_bureau_known_peer(self.raw(), worker) })
            .map(|peer| FlowPeer::received(peer.as_ptr()))
    }

    fn remember_peer(&self, peer: &FlowPeer) {
        unsafe { crustacean_blob_bureau_remember_peer(self.raw(), peer.0.raw) };
    }

    fn excluded(&self) -> Vec<Exclusion> {
        let count = unsafe { crustacean_blob_bureau_excluded(self.raw()) };
        let mut places: Vec<RawAddress> = Vec::with_capacity(count);
        unsafe {
            crustacean_blob_bureau_exclusions(self.raw(), places.as_mut_ptr());
            places.set_len(count);
        }
        places
            .into_iter()
            .map(|place| Exclusion::of(&Address::from(place)))
            .collect()
    }

    fn exclusions_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_bureau_exclusions_changed(self.raw()) })
    }

    fn open_recruitment(&self) {
        unsafe { crustacean_blob_bureau_open_recruitment(self.raw()) };
    }

    fn recruiter_changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_bureau_recruiter_changed(self.raw()) })
    }

    fn forget_request(&self) {
        unsafe { crustacean_blob_bureau_forget_request(self.raw()) };
    }

    fn recruit(&self, unwanted: &[Exclusion]) -> Operation<FlowCandidate> {
        let unwanted: Vec<RawAddress> = unwanted
            .iter()
            .map(|place| RawAddress::from(place.address()))
            .collect();
        let unwanted = Items::from(&unwanted[..]);
        started(unsafe { crustacean_blob_bureau_recruit(self.raw(), unwanted) })
            .map_ok(|candidate| {
                let candidate = Owned::received(candidate, crustacean_blob_candidate_drop);
                FlowCandidate(Rc::new(candidate))
            })
            .boxed_local()
    }

    fn encryption(&self) -> Operation<Encryption> {
        started(unsafe { crustacean_blob_bureau_encryption(self.raw()) })
            .map_ok(|mode| match mode {
                1 => Encryption::DomainAware,
                2 => Encryption::ClusterAware,
                _ => Encryption::Disabled,
            })
            .boxed_local()
    }

    fn chunks(
        &self,
        transaction: &FlowTransaction,
        range: &KeyRange,
        version: Version,
    ) -> Operation<Vec<FlowChunk>> {
        chunks_of(transaction, range, version)
    }

    fn bypass_cache(&self, transaction: &FlowTransaction) -> Result<(), Fault> {
        unsafe { crustacean_transaction_bypass_cache(transaction.raw()) }.finished()
    }

    fn start_check_limit(&self) {
        unsafe { crustacean_blob_bureau_start_check_limit(self.raw()) };
    }

    fn allowance(&self, bytes: i64) -> Operation<()> {
        finished(unsafe { crustacean_blob_bureau_allowance(self.raw(), bytes) })
    }

    fn archive(&self, folder: &Bytes) -> Result<FlowLogs, Fault> {
        unsafe { crustacean_blob_logs_open(folder.as_ref().into()) }
            .result()
            .map(|logs| FlowLogs(Owned::received(logs, crustacean_blob_logs_drop)))
    }

    fn explain(&self, fault: Fault) -> String {
        explained(fault)
    }

    fn elected_epoch(&self) -> Option<i64> {
        let epoch = unsafe { crustacean_blob_bureau_elected(self.raw()) };
        Some(epoch).filter(|epoch| *epoch != NONE)
    }

    fn register(&self, cluster: Uid, epoch: i64) -> Option<Uid> {
        REIGNS.with_borrow_mut(|reigns| {
            let reign = Reign { cluster, epoch };
            let former = reigns.get(&reign).copied();
            reigns.entry(reign).or_insert(self.id);
            former
        })
    }

    fn dumping(&self) -> Switch {
        flagged(
            unsafe { crustacean_blob_bureau_dumping() },
            Switch::On,
            Switch::Off,
        )
    }

    fn is_hurried(&self) -> bool {
        unsafe { crustacean_blob_hurried() != 0 }
    }

    fn restart_due(&self) -> bool {
        unsafe { crustacean_blob_bureau_restart_due() != 0 }
    }

    fn cancel_restart(&self) {
        unsafe { crustacean_blob_bureau_cancel_restart() };
    }
}

#[repr(C)]
pub struct RawBureauKnobs {
    snapshot_bytes: i64,
    written_per_ksec: i64,
    least_written_per_ksec: i64,
    truncated_elements: i32,
    splitting_truncated: i32,
    split_fanout: i32,
    merging: i32,
    merge_delay: f64,
    merge_checks: i64,
    merge_fanin: i64,
    merge_key_bytes: i64,
    range_log: i32,
    life_versions: i64,
    many: i64,
    most_tenants: i64,
    disks: i32,
    rejoin_seconds: f64,
    first_backoff: f64,
    longest_backoff: f64,
    backoff_growth: f64,
    listing_spacing: f64,
    debounce: f64,
    recruiting_delay: f64,
    spin_delay: f64,
    checking: i32,
    check_timeout: f64,
    check_spacing: f64,
    dump_spacing: f64,
    log_retention: f64,
    location: Items<u8>,
    manifests: RawManifestKnobs,
    logs: Items<u8>,
    system: Items<Span>,
}

impl RawBureauKnobs {
    unsafe fn to_knobs(&self) -> Knobs {
        let switch = |on| flagged(on, Switch::On, Switch::Off);
        Knobs {
            snapshot_bytes: self.snapshot_bytes,
            written_per_ksec: self.written_per_ksec,
            least_written_per_ksec: self.least_written_per_ksec,
            truncated_elements: self.truncated_elements as usize,
            splitting_truncated: switch(self.splitting_truncated),
            split_fanout: self.split_fanout as usize,
            merging: switch(self.merging),
            merge_delay: self.merge_delay,
            merge_checks: self.merge_checks,
            merge_limits: Limits {
                granules: self.merge_fanin as usize,
                key_bytes: self.merge_key_bytes as usize,
                granule_bytes: self.snapshot_bytes,
                written_per_ksec: self.least_written_per_ksec,
            },
            range_log: switch(self.range_log),
            life_versions: self.life_versions,
            many: self.many as usize,
            most_tenants: self.most_tenants as usize,
            disks: switch(self.disks),
            rejoin_seconds: self.rejoin_seconds,
            first_backoff: self.first_backoff,
            longest_backoff: self.longest_backoff,
            backoff_growth: self.backoff_growth,
            listing_spacing: self.listing_spacing,
            debounce: self.debounce,
            recruiting_delay: self.recruiting_delay,
            spin_delay: self.spin_delay,
            checking: switch(self.checking),
            check_timeout: self.check_timeout,
            check_spacing: self.check_spacing,
            dump_spacing: self.dump_spacing,
            log_retention: self.log_retention,
            location: unsafe { self.location.to_bytes() },
            manifests: unsafe { self.manifests.to_knobs() },
            logs: unsafe { self.logs.to_bytes() },
            system: unsafe { self.system.as_slice() }
                .iter()
                .map(|range| unsafe { range.to_range() })
                .collect(),
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_blob_bureau_serve(
    bureau: *mut RawBureau,
    database: NonNull<c_void>,
    id: Uid,
    epoch: i64,
    tenant_locations: i32,
    knobs: &RawBureauKnobs,
    completion: RawCompletion,
) -> u64 {
    let world = FlowBlobBureau {
        clerk: Clerk::of(id),
        id,
        database: unsafe { FlowDatabase::retained(database) },
        bureau: Rc::new(Owned {
            raw: bureau,
            release: crustacean_blob_bureau_drop,
        }),
    };
    let offer = Offer {
        epoch,
        source: flagged(tenant_locations, Source::Tenant, Source::Shared),
        knobs: unsafe { knobs.to_knobs() },
    };
    completion.run(serve(world, offer))
}
