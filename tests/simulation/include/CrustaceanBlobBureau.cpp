#include "CrustaceanBlobBureau.h"
#include "CrustaceanBlobLoad.h"
#include "CrustaceanManagement.h"
#include "fdbclient/BackupContainer.h"
#include "fdbclient/ManagementAPI.actor.h"
#include "fdbclient/SystemData.h"
#include "fdbrpc/simulator.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/WaitFailure.h"
#include "flow/genericactors.actor.h"

using CrustaceanStatuses = ReplyPromiseStream<GranuleStatusReply>;
using CrustaceanLogs = Reference<IBackupContainer>;

struct CrustaceanBureauPoints : NonCopyable {
	PromiseStream<Key> keys;
	Future<Void> streaming;
};
struct CrustaceanBureauReport : NonCopyable {
	explicit CrustaceanBureauReport(const GranuleStatusReply& reply) : reply(reply) {}
	const GranuleStatusReply reply;
};
struct CrustaceanBureauPoint : NonCopyable {
	explicit CrustaceanBureauPoint(const Key& key) : key(key) {}
	const Key key;
};
struct CrustaceanBureauChunk : NonCopyable {
	CrustaceanBureauChunk(const CrustaceanChunks& chunks, int index) : chunks(chunks), chunk(chunks[index]) {
		for (const MutationsAndVersionRef& delta : chunk.newDeltas) {
			for (const MutationRef& mutation : delta.mutations) {
				recent.push_back(
				    { delta.version, mutation.type, toCrustacean(mutation.param1), toCrustacean(mutation.param2) });
			}
		}
		for (const BlobFilePointerRef& file : chunk.deltaFiles) {
			deltas.push_back(view(file));
		}
	}

	static CrustaceanChunkFile view(const BlobFilePointerRef& file) {
		return { toCrustacean(file.filename),
			     file.offset,
			     file.length,
			     file.fullFileLength,
			     file.fileVersion,
			     file.cipherKeysCtx.present() ? &file.cipherKeysCtx.get() : nullptr };
	}

	const CrustaceanChunks chunks;
	const BlobGranuleChunkRef& chunk;
	std::vector<CrustaceanChunkFile> deltas;
	std::vector<CrustaceanChunkDelta> recent;
};

static uint64_t encode(const RecruitBlobWorkerReply& reply) {
	return reinterpret_cast<uint64_t>(new WorkerInterface(reply.worker));
}
static uint64_t encode(const BlobWorkerInterface& interf) {
	return reinterpret_cast<uint64_t>(new BlobWorkerInterface(interf));
}
static uint64_t encode(const Optional<GetGranuleAssignmentsReply>& reply) {
	return reply.present() ? reinterpret_cast<uint64_t>(new GetGranuleAssignmentsReply(reply.get())) : 0;
}
static uint64_t encode(const CrustaceanChunks& chunks) {
	return reinterpret_cast<uint64_t>(new CrustaceanChunks(chunks));
}

static const char* const counterNames[] = { "GranuleSplits",     "GranuleWriteHotSplits", "GranuleMerges",
	                                        "CCGranulesChecked", "CCRowsChecked",         "CCBytesChecked",
	                                        "CCMismatches",      "CCTimeouts",            "CCErrors",
	                                        "PurgesProcessed",   "GranulesFullyPurged",   "GranulesPartiallyPurged",
	                                        "FilesPurged" };
static const char* const gaugeNames[] = { "WorkerCount",
	                                      "ActiveMerges",
	                                      "HardBoundaries",
	                                      "SoftBoundaries",
	                                      "BlockedAssignments",
	                                      "LastFlushVersion",
	                                      "LastMLogTruncationVersion",
	                                      "LastManifestSeqNo",
	                                      "LastManifestDumpTs",
	                                      "ManifestSizeInBytes" };

CrustaceanBlobBureau::CrustaceanBlobBureau(const BlobManagerInterface& interf,
                                           const Reference<AsyncVar<ServerDBInfo> const>& db,
                                           int64_t epoch)
  : interf(interf), db(db), database(openDBOnServer(db, TaskPriority::DefaultEndpoint, LockAware::True)),
    collection("BlobManagerStats", interf.id().toString()), exclusions() {
	for (const char* name : counterNames) {
		counters.emplace_back(name, collection);
	}
	for (int gauge = 0; gauge < 10; gauge++) {
		specialCounter(collection, gaugeNames[gauge], [this, gauge]() { return gauges[gauge]; });
		if (gauge == 0) {
			specialCounter(collection, "Epoch", [epoch]() { return epoch; });
		}
	}
	logger = collection.traceCounters(
	    "BlobManagerMetrics", interf.id(), SERVER_KNOBS->WORKER_LOGGING_INTERVAL, "BlobManagerMetrics");
	exclusions.db = database;
	exclusions.trackerFuture = ExclusionTracker::tracker(&exclusions);
}

Future<Void> blobManager(BlobManagerInterface const& interf,
                         Reference<AsyncVar<ServerDBInfo> const> const& db,
                         int64_t const& epoch) {
	std::vector<CrustaceanSpan> system;
	for (const KeyRangeRef& range : getSystemBackupRanges()) {
		system.push_back(toCrustacean(range));
	}
	const CrustaceanBureauKnobs knobs{ SERVER_KNOBS->BG_SNAPSHOT_FILE_TARGET_BYTES,
		                               SERVER_KNOBS->SHARD_SPLIT_BYTES_PER_KSEC,
		                               SERVER_KNOBS->SHARD_MIN_BYTES_PER_KSEC,
		                               std::max(0, SERVER_KNOBS->BG_KEY_TUPLE_TRUNCATE_OFFSET),
		                               SERVER_KNOBS->BG_ENABLE_SPLIT_TRUNCATED,
		                               SERVER_KNOBS->BG_MAX_SPLIT_FANOUT,
		                               SERVER_KNOBS->BG_ENABLE_MERGING,
		                               double(SERVER_KNOBS->BG_MERGE_CANDIDATE_DELAY_SECONDS),
		                               SERVER_KNOBS->BLOB_MANAGER_CONCURRENT_MERGE_CHECKS,
		                               SERVER_KNOBS->BG_MAX_MERGE_FANIN,
		                               CLIENT_KNOBS->VALUE_SIZE_LIMIT / 2,
		                               SERVER_KNOBS->BG_USE_BLOB_RANGE_CHANGE_LOG,
		                               SERVER_KNOBS->MAX_READ_TRANSACTION_LIFE_VERSIONS,
		                               CLIENT_KNOBS->TOO_MANY,
		                               CLIENT_KNOBS->MAX_TENANTS_PER_CLUSTER,
		                               SERVER_KNOBS->BLOB_WORKER_DISK_ENABLED,
		                               double(SERVER_KNOBS->BLOB_WORKER_REJOIN_TIME),
		                               SERVER_KNOBS->BLOB_MANAGER_STATUS_EXP_BACKOFF_MIN,
		                               SERVER_KNOBS->BLOB_MANAGER_STATUS_EXP_BACKOFF_MAX,
		                               SERVER_KNOBS->BLOB_MANAGER_STATUS_EXP_BACKOFF_EXPONENT,
		                               SERVER_KNOBS->BLOB_WORKERLIST_FETCH_INTERVAL,
		                               SERVER_KNOBS->DEBOUNCE_RECRUITING_DELAY,
		                               SERVER_KNOBS->STORAGE_RECRUITMENT_DELAY,
		                               FLOW_KNOBS->PREVENT_FAST_SPIN_DELAY,
		                               SERVER_KNOBS->BG_CONSISTENCY_CHECK_ENABLED,
		                               SERVER_KNOBS->BGCC_TIMEOUT,
		                               SERVER_KNOBS->BGCC_MIN_INTERVAL,
		                               SERVER_KNOBS->BLOB_MANIFEST_BACKUP_INTERVAL,
		                               double(SERVER_KNOBS->BLOB_RESTORE_MLOGS_RETENTION_SECS),
		                               toCrustacean(StringRef(SERVER_KNOBS->BG_URL)),
		                               crustaceanManifestKnobs(),
		                               toCrustacean(StringRef(SERVER_KNOBS->BLOB_RESTORE_MLOGS_URL)),
		                               toItems(system) };
	CrustaceanBlobBureau* bureau = new CrustaceanBlobBureau(interf, db, epoch);
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_blob_bureau_serve(bureau,
		                                    bureau->database.getPtr(),
		                                    toCrustacean(interf.id()),
		                                    epoch,
		                                    SERVER_KNOBS->BG_METADATA_SOURCE == "tenant",
		                                    &knobs,
		                                    completion);
	});
}

static Database toDatabase(const CrustaceanBlobBureau* bureau) {
	return bureau->database;
}
template <class Request>
static Request toOrder(const CrustaceanPeerOrder* order) {
	Request request;
	request.keyRange = KeyRangeRef(request.arena, toRef(order->range));
	request.managerEpoch = order->epoch;
	request.managerSeqno = order->seqno;
	return request;
}
static Future<Void> orThrow(const Future<ErrorOr<Void>>& reply) {
	return map(reply, [](const ErrorOr<Void>& answer) {
		if (answer.isError()) {
			throw answer.getError();
		}
		return Void();
	});
}

extern "C" {

void crustacean_blob_bureau_drop(CrustaceanBlobBureau* bureau) {
	delete bureau;
}
CrustaceanOperation* crustacean_blob_bureau_call(const CrustaceanBlobBureau* bureau) {
	const BlobManagerInterface& interf = bureau->interf;
	return nextLetter<CrustaceanBureauCall>(
	    interf.haltBlobManager, interf.haltBlobGranules, interf.blobManagerExclCheckReq, interf.blobManagerBlockedReq);
}
void crustacean_blob_bureau_close(CrustaceanBlobBureau* bureau) {
	const BlobManagerInterface& former = bureau->interf;
	bureau->interf = BlobManagerInterface(former.locality, former.id(), former.epoch);
}
uint32_t crustacean_bureau_call_kind(const CrustaceanBureauCall* call) {
	return call->request.index();
}
CrustaceanBlobId crustacean_bureau_call_requester(const CrustaceanBureauCall* call) {
	const auto* halt = std::get_if<HaltBlobManagerRequest>(&call->request);
	return toCrustacean(halt ? halt->requesterID : std::get<HaltBlobGranulesRequest>(call->request).requesterID);
}
size_t crustacean_bureau_call_exclusions(const CrustaceanBureauCall* call) {
	return std::get<BlobManagerExclusionSafetyCheckRequest>(call->request).exclusions.size();
}
CrustaceanAddress crustacean_bureau_call_exclusion(const CrustaceanBureauCall* call, size_t index) {
	return toManagementServer(std::get<BlobManagerExclusionSafetyCheckRequest>(call->request).exclusions[index]);
}
void crustacean_bureau_call_answer(const CrustaceanBureauCall* call, int64_t amount) {
	switch (call->request.index()) {
	case 0:
		std::get<HaltBlobManagerRequest>(call->request).reply.send(Void());
		break;
	case 1:
		std::get<HaltBlobGranulesRequest>(call->request).reply.send(Void());
		break;
	case 2:
		std::get<BlobManagerExclusionSafetyCheckRequest>(call->request)
		    .reply.send(BlobManagerExclusionSafetyCheckReply(amount != 0));
		break;
	default:
		std::get<BlobManagerBlockedRequest>(call->request).reply.send(BlobManagerBlockedReply(amount));
		break;
	}
}
void crustacean_bureau_call_drop(CrustaceanBureauCall* call) {
	delete call;
}

void crustacean_blob_bureau_count(CrustaceanBlobBureau* bureau, uint32_t counter, int64_t amount) {
	bureau->counters[counter] += amount;
}
void crustacean_blob_bureau_gauge(CrustaceanBlobBureau* bureau, uint32_t gauge, int64_t amount) {
	bureau->gauges[gauge] = amount;
}
CrustaceanOperation* crustacean_blob_bureau_locations(const CrustaceanBlobBureau* bureau,
                                                      const int64_t* domains,
                                                      size_t count) {
	return crustaceanTenantLocations(bureau->db, domains, count);
}
CrustaceanOperation* crustacean_blob_bureau_cluster_changed(const CrustaceanBlobBureau* bureau) {
	return toOperation(bureau->db->onChange());
}
int64_t crustacean_blob_bureau_elected(const CrustaceanBlobBureau* bureau) {
	const Optional<BlobManagerInterface>& elected = bureau->db->get().blobManager;
	return elected.present() ? elected.get().epoch : -1;
}
CrustaceanOperation* crustacean_blob_bureau_load(const CrustaceanBlobBureau* bureau, CrustaceanSpan range) {
	return toOperation(crustaceanLoad(guarded(
	    [&] { return toDatabase(bureau)->getStorageMetrics(KeyRange(toRef(range)), CLIENT_KNOBS->TOO_MANY); })));
}
CrustaceanBureauPoints* crustacean_blob_bureau_points(const CrustaceanBlobBureau* bureau,
                                                CrustaceanSpan range,
                                                int64_t bytes,
                                                int64_t writtenPerKSecond) {
	StorageMetrics limit;
	limit.bytes = bytes;
	limit.bytesWrittenPerKSecond = writtenPerKSecond;
	limit.iosPerKSecond = limit.infinity;
	limit.bytesReadPerKSecond = limit.infinity;
	CrustaceanBureauPoints* points = new CrustaceanBureauPoints();
	points->streaming = toDatabase(bureau)->splitStorageMetricsStream(
	    points->keys, KeyRange(toRef(range)), limit, StorageMetrics(), limit.bytes / 3);
	return points;
}
CrustaceanOperation* crustacean_blob_points_next(CrustaceanBureauPoints* points) {
	return new CrustaceanMailroom<CrustaceanBureauPoint, Key>(points->keys.getFuture());
}
CrustaceanKey crustacean_blob_point_view(const CrustaceanBureauPoint* point) {
	return toCrustacean(point->key);
}
void crustacean_blob_point_drop(CrustaceanBureauPoint* point) {
	delete point;
}
void crustacean_blob_points_drop(CrustaceanBureauPoints* points) {
	delete points;
}
CrustaceanOperation* crustacean_blob_bureau_verify(const CrustaceanBlobBureau* bureau, CrustaceanSpan range) {
	return toOperation(guarded([&]() -> Future<int64_t> {
		return map(timeout(toDatabase(bureau)->verifyBlobRange(KeyRange(toRef(range)), latestVersion), 10.0),
		           [](const Optional<Version>& version) { return version.orDefault(invalidVersion); });
	}));
}

BlobWorkerInterface* crustacean_blob_peer_decode(CrustaceanKey stored) {
	return new BlobWorkerInterface(decodeBlobWorkerListValue(toRef(stored)));
}
BlobWorkerInterface* crustacean_blob_peer_clone(const BlobWorkerInterface* peer) {
	return new BlobWorkerInterface(*peer);
}
void crustacean_blob_peer_drop(BlobWorkerInterface* peer) {
	delete peer;
}
CrustaceanPeerView crustacean_blob_peer_view(const BlobWorkerInterface* peer) {
	return { toCrustacean(peer->id()), toCrustacean(peer->stableAddress()), toCrustacean(peer->address()) };
}
int32_t crustacean_blob_bureau_near(const CrustaceanBlobBureau* bureau, const BlobWorkerInterface* peer) {
	return peer->locality.dcId() == bureau->interf.locality.dcId();
}
BlobWorkerInterface* crustacean_blob_bureau_known_peer(const CrustaceanBlobBureau* bureau, CrustaceanBlobId worker) {
	const auto& known = bureau->database->blobWorker_interf;
	const auto found = known.find(toUID(worker));
	return found == known.end() ? nullptr : new BlobWorkerInterface(found->second);
}
void crustacean_blob_bureau_remember_peer(const CrustaceanBlobBureau* bureau, const BlobWorkerInterface* peer) {
	toDatabase(bureau)->blobWorker_interf[peer->id()] = *peer;
}
CrustaceanOperation* crustacean_blob_peer_failure(const BlobWorkerInterface* peer) {
	return toOperation(waitFailureClient(peer->waitFailure, SERVER_KNOBS->BLOB_WORKER_TIMEOUT));
}
CrustaceanOperation* crustacean_blob_peer_assign(const BlobWorkerInterface* peer, const CrustaceanPeerOrder* order) {
	return toOperation(guarded([&] {
		AssignBlobRangeRequest request = toOrder<AssignBlobRangeRequest>(order);
		request.type = order->option ? AssignRequestType::Continue : AssignRequestType::Normal;
		return peer->assignBlobRangeRequest.getReply(request);
	}));
}
CrustaceanOperation* crustacean_blob_peer_revoke(const BlobWorkerInterface* peer, const CrustaceanPeerOrder* order) {
	return toOperation(guarded([&] {
		RevokeBlobRangeRequest request = toOrder<RevokeBlobRangeRequest>(order);
		request.dispose = order->option;
		return peer->revokeBlobRangeRequest.getReply(request);
	}));
}
CrustaceanOperation* crustacean_blob_peer_halt(const BlobWorkerInterface* peer, int64_t epoch, CrustaceanBlobId by) {
	return toOperation(
	    guarded([&] { return peer->haltBlobWorker.getReply(HaltBlobWorkerRequest(epoch, toUID(by))); }));
}
CrustaceanOperation* crustacean_blob_peer_flush(const BlobWorkerInterface* peer, const CrustaceanPeerOrder* order) {
	return toOperation(guarded([&] {
		return orThrow(peer->flushGranuleRequest.tryGetReply(
		    FlushGranuleRequest(order->epoch, KeyRange(toRef(order->range)), order->seqno, order->option)));
	}));
}
CrustaceanOperation* crustacean_blob_peer_holdings(const BlobWorkerInterface* peer, int64_t epoch) {
	return toOperation(guarded([&] {
		GetGranuleAssignmentsRequest request;
		request.managerEpoch = epoch;
		return timeout(brokenPromiseToNever(peer->granuleAssignmentsRequest.getReply(request)),
		               SERVER_KNOBS->BLOB_WORKER_TIMEOUT);
	}));
}
size_t crustacean_blob_holdings_count(const GetGranuleAssignmentsReply* holdings) {
	return holdings->assignments.size();
}
CrustaceanPeerHeld crustacean_blob_holdings_view(const GetGranuleAssignmentsReply* holdings, size_t index) {
	const GranuleAssignmentRef& held = holdings->assignments[index];
	return { toCrustacean(held.range), held.epochAssigned, held.seqnoAssigned };
}
void crustacean_blob_holdings_drop(GetGranuleAssignmentsReply* holdings) {
	delete holdings;
}
CrustaceanStatuses* crustacean_blob_peer_follow(const BlobWorkerInterface* peer, int64_t epoch) {
	return new CrustaceanStatuses(peer->granuleStatusStreamRequest.getReplyStream(GranuleStatusStreamRequest(epoch)));
}
CrustaceanOperation* crustacean_blob_statuses_next(const CrustaceanStatuses* statuses) {
	return new CrustaceanMailroom<CrustaceanBureauReport, GranuleStatusReply>(statuses->getFuture());
}
void crustacean_blob_statuses_drop(CrustaceanStatuses* statuses) {
	delete statuses;
}
CrustaceanPeerStatus crustacean_blob_report_view(const CrustaceanBureauReport* report) {
	const GranuleStatusReply& reply = report->reply;
	const bool proposes = reply.proposedSplitKey.present();
	return { toCrustacean(reply.granuleRange),
		     toCrustacean(reply.granuleID),
		     reply.doSplit,
		     reply.writeHotSplit,
		     reply.initialSplitTooBig,
		     reply.mergeCandidate,
		     reply.continueEpoch,
		     reply.continueSeqno,
		     reply.originalEpoch,
		     reply.originalSeqno,
		     reply.startVersion,
		     reply.blockedVersion,
		     proposes,
		     toCrustacean(proposes ? StringRef(reply.proposedSplitKey.get()) : StringRef()) };
}
void crustacean_blob_report_drop(CrustaceanBureauReport* report) {
	delete report;
}

size_t crustacean_blob_bureau_excluded(const CrustaceanBlobBureau* bureau) {
	return bureau->exclusions.excluded.size() + bureau->exclusions.failed.size();
}
void crustacean_blob_bureau_exclusions(const CrustaceanBlobBureau* bureau, CrustaceanAddress* places) {
	for (const auto* listed : { &bureau->exclusions.excluded, &bureau->exclusions.failed }) {
		places = std::transform(listed->begin(), listed->end(), places, toManagementServer);
	}
}
CrustaceanOperation* crustacean_blob_bureau_exclusions_changed(CrustaceanBlobBureau* bureau) {
	return toOperation(bureau->exclusions.changed.onTrigger());
}
void crustacean_blob_bureau_open_recruitment(CrustaceanBlobBureau* bureau) {
	bureau->recruiter = IAsyncListener<RequestStream<RecruitBlobWorkerRequest>>::create(
	    bureau->db, [](auto const& info) { return info.clusterInterface.recruitBlobWorker; });
}
CrustaceanOperation* crustacean_blob_bureau_recruiter_changed(const CrustaceanBlobBureau* bureau) {
	return toOperation(bureau->recruiter->onChange());
}
void crustacean_blob_bureau_forget_request(CrustaceanBlobBureau* bureau) {
	bureau->lastRequest.reset();
}
CrustaceanOperation* crustacean_blob_bureau_recruit(CrustaceanBlobBureau* bureau,
                                                    CrustaceanBlobItems<CrustaceanAddress> unwanted) {
	RecruitBlobWorkerRequest request;
	for (const CrustaceanAddress& place : unwanted) {
		request.excludeAddresses.push_back(toExclusion(place));
	}
	bureau->lastRequest = request;
	return toOperation(guarded([&] {
		return brokenPromiseToNever(bureau->recruiter->get().getReply(request, TaskPriority::BlobManager));
	}));
}
CrustaceanBureauCandidate crustacean_blob_candidate_view(const WorkerInterface* candidate) {
	return { toCrustacean(candidate->id()),
		     new Standalone<StringRef>(StringRef(candidate->locality.toString())),
		     toCrustacean(candidate->stableAddress()),
		     toCrustacean(candidate->address()) };
}
CrustaceanOperation* crustacean_blob_candidate_employ(const WorkerInterface* candidate,
                                                      CrustaceanBlobId requested,
                                                      CrustaceanBlobId worker,
                                                      int32_t encryption) {
	return toOperation(guarded([&]() -> Future<BlobWorkerInterface> {
		InitializeBlobWorkerRequest request;
		request.reqId = toUID(requested);
		request.interfaceId = toUID(worker);
		request.storeType = (KeyValueStoreType::StoreType)(SERVER_KNOBS->BLOB_WORKER_STORE_TYPE);
		request.encryptMode = EncryptionAtRestMode((EncryptionAtRestMode::Mode)encryption);
		return map(candidate->blobWorker.tryGetReply(request, TaskPriority::BlobManager),
		           [](const ErrorOr<InitializeBlobWorkerReply>& reply) {
			           if (reply.isError()) {
				           throw reply.getError();
			           }
			           return reply.get().interf;
		           });
	}));
}
void crustacean_blob_candidate_drop(WorkerInterface* candidate) {
	delete candidate;
}
CrustaceanOperation* crustacean_blob_bureau_encryption(const CrustaceanBlobBureau* bureau) {
	return toOperation(map(getDatabaseConfiguration(bureau->database, true), [](const DatabaseConfiguration& config) {
		return int(config.encryptionAtRestMode.mode);
	}));
}

CrustaceanOutcome crustacean_transaction_bypass_cache(CrustaceanBackupTransaction* transaction) {
	return attempted(
	    [&] { nativeTransaction(transaction).setOption(FDBTransactionOptions::READ_SERVER_SIDE_CACHE_DISABLE); });
}
CrustaceanOperation* crustacean_transaction_read_chunks(CrustaceanBackupTransaction* transaction,
                                                        CrustaceanSpan range,
                                                        int64_t version) {
	return toOperation(guarded(
	    [&] { return nativeTransaction(transaction).readBlobGranules(KeyRange(toRef(range)), 0, version); }));
}
size_t crustacean_blob_chunks_count(const CrustaceanChunks* chunks) {
	return chunks->size();
}
CrustaceanBureauChunk* crustacean_blob_chunks_at(const CrustaceanChunks* chunks, size_t index) {
	return new CrustaceanBureauChunk(*chunks, int(index));
}
void crustacean_blob_chunks_drop(CrustaceanChunks* chunks) {
	delete chunks;
}
CrustaceanSpan crustacean_blob_chunk_range(const CrustaceanBureauChunk* chunk) {
	return toCrustacean(chunk->chunk.keyRange);
}
int64_t crustacean_blob_chunk_included(const CrustaceanBureauChunk* chunk) {
	return chunk->chunk.includedVersion;
}
int32_t crustacean_blob_chunk_snapshot(const CrustaceanBureauChunk* chunk, CrustaceanChunkFile* file) {
	if (chunk->chunk.snapshotFile.present()) {
		*file = CrustaceanBureauChunk::view(chunk->chunk.snapshotFile.get());
	}
	return chunk->chunk.snapshotFile.present();
}
CrustaceanBlobItems<CrustaceanChunkFile> crustacean_blob_chunk_deltas(const CrustaceanBureauChunk* chunk) {
	return toItems(chunk->deltas);
}
CrustaceanBlobItems<CrustaceanChunkDelta> crustacean_blob_chunk_recent(const CrustaceanBureauChunk* chunk) {
	return toItems(chunk->recent);
}
void crustacean_blob_chunk_drop(CrustaceanBureauChunk* chunk) {
	delete chunk;
}
void crustacean_blob_bureau_start_check_limit(CrustaceanBlobBureau* bureau) {
	bureau->checkLimit =
	    Reference<IRateControl>(new SpeedLimit(SERVER_KNOBS->BG_CONSISTENCY_CHECK_TARGET_SPEED_KB * 1024, 1));
}
CrustaceanOperation* crustacean_blob_bureau_allowance(const CrustaceanBlobBureau* bureau, int64_t bytes) {
	return toOperation(bureau->checkLimit->getAllowance(bytes));
}

CrustaceanOutcome crustacean_blob_logs_open(CrustaceanKey folder) {
	return attempted([&] {
		return reinterpret_cast<uint64_t>(
		    new CrustaceanLogs(IBackupContainer::openContainer(toRef(folder).toString(), {}, {})));
	});
}
CrustaceanOperation* crustacean_blob_logs_latest(const CrustaceanLogs* logs) {
	return toOperation(guarded([&]() -> Future<int64_t> {
		return map((*logs)->describeBackup(),
		           [](const BackupDescription& backup) { return backup.contiguousLogEnd.orDefault(invalidVersion); });
	}));
}
CrustaceanOperation* crustacean_blob_logs_expire(const CrustaceanLogs* logs, int64_t version) {
	return toOperation(guarded([&] { return (*logs)->expireData(version, true); }));
}
void crustacean_blob_logs_drop(CrustaceanLogs* logs) {
	delete logs;
}

int32_t crustacean_blob_bureau_dumping() {
	return SERVER_KNOBS->BLOB_MANIFEST_BACKUP;
}
int32_t crustacean_blob_bureau_restart_due() {
	return now() > g_simulator->injectTargetedBMRestartTime;
}
void crustacean_blob_bureau_cancel_restart() {
	g_simulator->injectTargetedBMRestartTime = std::numeric_limits<double>::max();
}
}
