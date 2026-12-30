use std::rc::Rc;

use crustacean_backup::uid::Uid as OfficialId;
use crustacean_blob::evaluation::Stamp;
use crustacean_core::version::Version;
use crustacean_granules::{
    cipher::CipherKeys,
    worker::world::{
        After, Answer, Assigning, Assignment, Beginning, Buffered, Call, Chunk, Detail,
        FlushRequest, Held, Pointer, ReadRequest, Revocation,
    },
};
use crustacean_native_network::{
    service::{Asked, Caller, Inbox, Vacancy},
    station::NativeNetwork,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        blob_worker::{
            AssignBlobRangeRequest, AssignmentKind, FlushGranuleRequest, GranuleAssignment,
            GranuleAssignmentsReply, GranuleAssignmentsRequest, GranuleStatusStreamRequest,
            HaltBlobWorkerRequest, MinimumBlobVersionReply, MinimumBlobVersionRequest,
            RevokeBlobRangeRequest,
        },
        common::{TenantInfo, Void},
        granules::{
            BlobFilePointer, BlobGranuleChunk, BlobGranuleFileReply, BlobGranuleFileRequest,
            GranuleCipherKey, GranuleCipherKeys, GranuleDeltas,
        },
    },
    reply::ReplyPromise,
    uid::Uid,
};
use futures::{FutureExt, future::select_all};

use super::{NativeBlobWorker, feed::NativeBatch, manager::NativeManager};

const NO_TENANT: i64 = -1;

pub struct Done(Caller<Void>);
pub struct Files(Caller<BlobGranuleFileReply>);
pub struct Listed(Caller<GranuleAssignmentsReply>);
pub struct Oldest(Caller<MinimumBlobVersionReply>);

impl Answer<()> for Done {
    fn send(self, outcome: Result<(), Fault>) {
        let outcome = outcome.map(|()| Void {});
        self.0.answer(outcome.map_err(|fault| fault.code));
    }
}

fn cipher_key(key: &crustacean_granules::cipher::CipherKey) -> GranuleCipherKey {
    let details = key.seal.details;
    GranuleCipherKey {
        domain: details.domain.0,
        id: details.key.0,
        check_value: key.seal.check.0,
        salt: details.salt.0,
        key: key.base.clone(),
    }
}

fn cipher_keys(keys: &CipherKeys) -> GranuleCipherKeys {
    GranuleCipherKeys {
        text: cipher_key(&keys.text),
        header: cipher_key(&keys.header),
        initialization_vector: keys.vector.clone(),
    }
}

fn pointer(pointer: &Pointer) -> BlobFilePointer {
    let file = &pointer.file;
    BlobFilePointer {
        name: file.name.clone(),
        offset: file.offset,
        length: file.length,
        full_length: file.whole_length,
        version: file.version,
        cipher_keys: pointer.keys.as_ref().map(cipher_keys),
    }
}

fn chunk(chunk: &Chunk<NativeBatch>) -> BlobGranuleChunk {
    let recent = chunk.recent.iter();
    let recent = recent.map(|Buffered { batch, place, .. }| batch.delta(*place).clone());
    BlobGranuleChunk {
        range: chunk.range.clone(),
        included_version: chunk.included,
        snapshot_version: chunk.snapshot_version,
        snapshot_file: chunk.snapshot.as_ref().map(pointer),
        delta_files: chunk.deltas.iter().map(pointer).collect(),
        new_deltas: GranuleDeltas {
            mutations: recent.collect(),
        },
        tenant_prefix: chunk.prefix.clone(),
    }
}

impl Answer<Vec<Chunk<NativeBatch>>> for Files {
    fn send(self, outcome: Result<Vec<Chunk<NativeBatch>>, Fault>) {
        let outcome = outcome.map(|chunks| BlobGranuleFileReply {
            chunks: chunks.iter().map(chunk).collect(),
        });
        self.0.answer(outcome.map_err(|fault| fault.code));
    }
}

impl Answer<Vec<Held>> for Listed {
    fn send(self, outcome: Result<Vec<Held>, Fault>) {
        let outcome = outcome.map(|held| GranuleAssignmentsReply {
            assignments: held
                .into_iter()
                .map(|Held { range, stamp }| GranuleAssignment {
                    range,
                    epoch: stamp.epoch,
                    sequence: stamp.seqno,
                })
                .collect(),
        });
        self.0.answer(outcome.map_err(|fault| fault.code));
    }
}

impl Answer<Version> for Oldest {
    fn send(self, outcome: Result<Version, Fault>) {
        let outcome = outcome.map(|version| MinimumBlobVersionReply { version });
        self.0.answer(outcome.map_err(|fault| fault.code));
    }
}

fn chosen<T>(flag: Flag, [off, on]: [T; 2]) -> T {
    match flag {
        Flag::Off => off,
        Flag::On => on,
    }
}

fn tenant(TenantInfo { id, .. }: &TenantInfo) -> Option<i64> {
    Some(*id).filter(|id| *id != NO_TENANT)
}

type Told = Call<NativeBlobWorker>;

fn read(asked: Asked<BlobGranuleFileRequest>, now: f64) -> Told {
    let Asked { request, caller } = asked;
    let wanted = ReadRequest {
        since: request.begin_version,
        until: request.read_version,
        tenant: tenant(&request.tenant),
        beginning: chosen(
            request.can_collapse_begin,
            [Beginning::Fixed, Beginning::Collapsible],
        ),
        detail: chosen(request.summarize, [Detail::Files, Detail::Summary]),
        range: request.range,
        asked: now,
    };
    Call::Read(wanted, Files(caller))
}

fn follow(asked: Asked<GranuleStatusStreamRequest>) -> Told {
    let epoch = asked.request.manager_epoch;
    Call::Follow(epoch, NativeManager::listening(asked.caller))
}

fn assign(asked: Asked<AssignBlobRangeRequest>) -> Told {
    let Asked { request, caller } = asked;
    let assignment = Assignment {
        range: request.range,
        stamp: Stamp {
            epoch: request.manager_epoch,
            seqno: request.manager_sequence,
        },
        assigning: match request.kind {
            AssignmentKind::Normal => Assigning::Normal,
            AssignmentKind::Continue => Assigning::Continue,
        },
    };
    Call::Assign(assignment, Done(caller))
}

fn revoke(asked: Asked<RevokeBlobRangeRequest>) -> Told {
    let Asked { request, caller } = asked;
    let revocation = Revocation {
        range: request.range,
        stamp: Stamp {
            epoch: request.manager_epoch,
            seqno: request.manager_sequence,
        },
    };
    Call::Revoke(revocation, Done(caller))
}

fn list(asked: Asked<GranuleAssignmentsRequest>) -> Told {
    Call::List(asked.request.manager_epoch, Listed(asked.caller))
}

fn halt(asked: Asked<HaltBlobWorkerRequest>) -> Told {
    let Asked { request, caller } = asked;
    let Uid { first, second } = request.requester;
    Call::Halt {
        epoch: request.manager_epoch,
        by: OfficialId([first, second]),
        answer: Done(caller),
    }
}

fn oldest(asked: Asked<MinimumBlobVersionRequest>) -> Told {
    Call::MinimumVersion(asked.request.read_version, Oldest(asked.caller))
}

fn flush(asked: Asked<FlushGranuleRequest>) -> Told {
    let Asked { request, caller } = asked;
    let wanted = FlushRequest {
        epoch: request.manager_epoch,
        range: request.range,
        version: request.flush_version,
        after: chosen(request.compact_after, [After::Nothing, After::Compaction]),
    };
    Call::Flush(wanted, Done(caller))
}

struct Inboxes {
    reads: Inbox<BlobGranuleFileRequest>,
    assignments: Inbox<AssignBlobRangeRequest>,
    revocations: Inbox<RevokeBlobRangeRequest>,
    lists: Inbox<GranuleAssignmentsRequest>,
    managers: Inbox<GranuleStatusStreamRequest>,
    halts: Inbox<HaltBlobWorkerRequest>,
    flushes: Inbox<FlushGranuleRequest>,
    versions: Inbox<MinimumBlobVersionRequest>,
}

impl Inboxes {
    async fn next_granule_call(self: Rc<Self>, host: impl Host) -> Result<Told, Fault> {
        let calls = [
            async { self.reads.next().await.map(|asked| read(asked, host.now())) }.boxed_local(),
            async { self.managers.next().await.map(follow) }.boxed_local(),
            async { self.assignments.next().await.map(assign) }.boxed_local(),
            async { self.revocations.next().await.map(revoke) }.boxed_local(),
        ];
        select_all(calls).await.0
    }

    async fn next_upkeep_call(self: Rc<Self>) -> Result<Told, Fault> {
        let calls = [
            async { self.lists.next().await.map(list) }.boxed_local(),
            async { self.halts.next().await.map(halt) }.boxed_local(),
            async { self.versions.next().await.map(oldest) }.boxed_local(),
            async { self.flushes.next().await.map(flush) }.boxed_local(),
        ];
        select_all(calls).await.0
    }
}

pub struct Reception {
    pub first: Uid,
    pub failure: Inbox<ReplyPromise<Void>>,
    pub calls: Calls,
}

#[derive(Clone)]
pub struct Calls(Rc<Inboxes>);

impl Reception {
    pub fn open(network: &NativeNetwork) -> Self {
        let usual = Priority::DEFAULT_ENDPOINT;
        let failure = Vacancy::new(network, usual);
        let reads = Vacancy::new(network, usual);
        let assignments = Vacancy::new(network, usual);
        let revocations = Vacancy::new(network, usual);
        let lists = Vacancy::new(network, usual);
        let managers = Vacancy::new(network, usual);
        let halts = Vacancy::new(network, usual);
        let flushes = Vacancy::new(network, usual);
        let versions = Vacancy::new(network, usual);
        let first = network.insert_adjacent(&[
            failure.stream,
            reads.stream,
            assignments.stream,
            revocations.stream,
            lists.stream,
            managers.stream,
            halts.stream,
            flushes.stream,
            versions.stream,
        ])[0];
        Self {
            first,
            failure: failure.at(first),
            calls: Calls(Rc::new(Inboxes {
                reads: reads.at(first.adjusted(1)),
                assignments: assignments.at(first.adjusted(2)),
                revocations: revocations.at(first.adjusted(3)),
                lists: lists.at(first.adjusted(4)),
                managers: managers.at(first.adjusted(5)),
                halts: halts.at(first.adjusted(6)),
                flushes: flushes.at(first.adjusted(7)),
                versions: versions.at(first.adjusted(8)),
            })),
        }
    }
}

impl Calls {
    pub fn next_granule_call(&self, host: impl Host) -> Operation<Told> {
        self.0.clone().next_granule_call(host).boxed_local()
    }

    pub fn next_upkeep_call(&self) -> Operation<Told> {
        self.0.clone().next_upkeep_call().boxed_local()
    }
}
