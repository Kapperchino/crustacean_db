#include "CrustaceanBlobWorker.h"
#include "CrustaceanBlobLoad.h"
#include "fdbclient/BlobGranuleCommon.h"
#include "fdbclient/ManagementAPI.actor.h"
#include "fdbclient/ReadYourWrites.h"
#include "fdbrpc/simulator.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/WaitFailure.h"
#include "flow/genericactors.actor.h"

using CrustaceanManagerStream = ReplyPromiseStream<GranuleStatusReply>;
using CrustaceanWorkerFeed = Reference<ChangeFeedData>;
using CrustaceanBlobRows = PromiseStream<RangeResult>;

static_assert(sizeof(MutationsAndVersionRef) == 32);



static CrustaceanBlobWorkerKnobs blobWorkerKnobs() {
	Optional<CompressionFilter> filter;
	if (SERVER_KNOBS->ENABLE_BLOB_GRANULE_COMPRESSION) {
		filter = CompressionUtils::fromFilterString(SERVER_KNOBS->BLOB_GRANULE_COMPRESSION_FILTER);
	}
	return { SERVER_KNOBS->BG_DELTA_BYTES_BEFORE_COMPACT,
		     SERVER_KNOBS->BG_SNAPSHOT_FILE_TARGET_BYTES,
		     SERVER_KNOBS->BG_DYNAMIC_WRITE_AMP_MIN_FACTOR,
		     SERVER_KNOBS->BG_DYNAMIC_WRITE_AMP_DECREASE_FACTOR,
		     SERVER_KNOBS->BG_ENABLE_DYNAMIC_WRITE_AMP,
		     SERVER_KNOBS->BG_DELTA_FILE_TARGET_BYTES,
		     SERVER_KNOBS->BG_DELTA_FILE_TARGET_CHUNK_BYTES,
		     SERVER_KNOBS->BG_SNAPSHOT_FILE_TARGET_BYTES,
		     SERVER_KNOBS->BG_SNAPSHOT_FILE_TARGET_CHUNK_BYTES,
		     filter.present() ? int32_t(filter.get()) : -1,
		     !SERVER_KNOBS->BG_WRITE_MULTIPART,
		     CLIENT_KNOBS->ENABLE_BLOB_GRANULE_FILE_LOGICAL_SIZE,
		     SERVER_KNOBS->BG_KEY_TUPLE_TRUNCATE_OFFSET == 0 || SERVER_KNOBS->BG_ENABLE_SPLIT_TRUNCATED,
		     SERVER_KNOBS->BLOB_WORKER_RESNAPSHOT_BUDGET_BYTES,
		     SERVER_KNOBS->BLOB_WORKER_DELTA_WRITE_BUDGET_BYTES,
		     SERVER_KNOBS->BG_HOT_SNAPSHOT_VERSIONS,
		     SERVER_KNOBS->BG_ENABLE_MERGING,
		     double(SERVER_KNOBS->BG_MERGE_CANDIDATE_DELAY_SECONDS),
		     double(SERVER_KNOBS->BG_MERGE_CANDIDATE_THRESHOLD_SECONDS),
		     SERVER_KNOBS->SHARD_MIN_BYTES_PER_KSEC,
		     FLOW_KNOBS->PREVENT_FAST_SPIN_DELAY,
		     SERVER_KNOBS->BG_MAX_SPLIT_FANOUT,
		     SERVER_KNOBS->MAX_READ_TRANSACTION_LIFE_VERSIONS,
		     SERVER_KNOBS->BLOB_WORKER_FORCE_FLUSH_CLEANUP_DELAY,
		     SERVER_KNOBS->BG_ENABLE_READ_DRIVEN_COMPACTION,
		     SERVER_KNOBS->BG_RDC_READ_FACTOR,
		     SERVER_KNOBS->BLOB_WORKER_RDC_PARALLELISM,
		     SERVER_KNOBS->BLOB_WORKER_GRV_HISTORY_MIN_VERSION_GRANULARITY,
		     SERVER_KNOBS->BLOB_WORKER_GRV_HISTORY_MAX_SIZE,
		     SERVER_KNOBS->BLOB_WORKER_EMPTY_GRV_INTERVAL,
		     SERVER_KNOBS->BLOB_WORKER_BATCH_GRV_INTERVAL,
		     SERVER_KNOBS->BLOB_WORKER_REQUEST_TIMEOUT,
		     SERVER_KNOBS->TARGET_BW_LAG_UPDATE * SERVER_KNOBS->VERSIONS_PER_SECOND,
		     SERVER_KNOBS->BLOB_WORKER_DO_REJECT_WHEN_FULL,
		     int64_t(SERVER_KNOBS->BLOB_WORKER_REJECT_WHEN_FULL_THRESHOLD * SERVER_KNOBS->SERVER_MEM_LIMIT),
		     SERVER_KNOBS->BLOB_MANIFEST_RW_ROWS,
		     SERVER_KNOBS->BLOB_WORKER_DISK_ENABLED,
		     CLIENT_KNOBS->MAX_TENANTS_PER_CLUSTER };
}

CrustaceanBlobWorker::CrustaceanBlobWorker(const BlobWorkerInterface& interf,
                                           const Reference<AsyncVar<ServerDBInfo> const>& db,
                                           IKeyValueStore* disk,
                                           std::unique_ptr<CrustaceanBlobRecruitment> recruitment)
  : interf(interf), db(db), database(openDBOnServer(db, TaskPriority::DefaultEndpoint, LockAware::True)), disk(disk),
    recruitment(std::move(recruitment)),
    budgets{ makeReference<FlowLock>(SERVER_KNOBS->BLOB_WORKER_INITIAL_SNAPSHOT_PARALLELISM),
	         makeReference<FlowLock>(SERVER_KNOBS->BLOB_WORKER_RESNAPSHOT_BUDGET_BYTES),
	         makeReference<FlowLock>(SERVER_KNOBS->BLOB_WORKER_DELTA_WRITE_BUDGET_BYTES) },
    stats(interf.id(),
          SERVER_KNOBS->WORKER_LOGGING_INTERVAL,
          budgets[0],
          budgets[1],
          budgets[2],
          SERVER_KNOBS->LATENCY_METRICS_LOGGING_INTERVAL,
          SERVER_KNOBS->FILE_LATENCY_SKETCH_ACCURACY,
          SERVER_KNOBS->LATENCY_SKETCH_ACCURACY) {}

Future<Void> CrustaceanBlobWorker::serve(CrustaceanBlobWorker* worker, bool recovering) {
	CrustaceanBlobOffer offer{ recovering,
		                       SERVER_KNOBS->BG_METADATA_SOURCE == "tenant",
		                       toCrustacean(StringRef(SERVER_KNOBS->BG_URL)),
		                       blobWorkerKnobs() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_blob_worker_serve(
		    worker, worker->database.getPtr(), toCrustacean(worker->interf.id()), &offer, completion);
	});
}

Counter& CrustaceanBlobWorker::counter(uint32_t kind) {
	Counter* const counters[] = { &stats.s3PutReqs,
		                          &stats.s3GetReqs,
		                          &stats.s3DeleteReqs,
		                          &stats.deltaFilesWritten,
		                          &stats.snapshotFilesWritten,
		                          &stats.deltaBytesWritten,
		                          &stats.snapshotBytesWritten,
		                          &stats.bytesReadFromS3ForCompaction,
		                          &stats.rangeAssignmentRequests,
		                          &stats.readRequests,
		                          &stats.summaryReads,
		                          &stats.wrongShardServer,
		                          &stats.changeFeedInputBytes,
		                          &stats.readReqTotalFilesReturned,
		                          &stats.readReqDeltaBytesReturned,
		                          &stats.commitVersionChecks,
		                          &stats.granuleUpdateErrors,
		                          &stats.granuleRequestTimeouts,
		                          &stats.readRequestsWithBegin,
		                          &stats.readRequestsCollapsed,
		                          &stats.flushGranuleReqs,
		                          &stats.compressionBytesRaw,
		                          &stats.compressionBytesFinal,
		                          &stats.fullRejections,
		                          &stats.forceFlushCleanups,
		                          &stats.readDrivenCompactions,
		                          &stats.oldFeedSnapshots,
		                          &stats.blockInFlightSnapshots };
	return *counters[kind];
}

LatencySample& CrustaceanBlobWorker::latency(uint32_t kind) {
	LatencySample* const samples[] = { &stats.snapshotBlobWriteLatencySample,
		                               &stats.deltaBlobWriteLatencySample,
		                               &stats.reSnapshotLatencySample,
		                               &stats.readLatencySample,
		                               &stats.deltaUpdateSample };
	return *samples[kind];
}

int64_t CrustaceanBlobWorker::shifted(uint32_t gauge, int64_t amount) {
	switch (gauge) {
	case 0:
		return stats.numRangesAssigned += amount;
	case 1:
		return stats.mutationBytesBuffered += amount;
	case 2:
		return stats.activeReadRequests += amount;
	default:
		return stats.granulesPendingSplitCheck += amount;
	}
}

CrustaceanBlobBatch::CrustaceanBlobBatch(const Contents& contents) : contents(contents) {
	deltas.reserve(contents.size());
	for (const MutationsAndVersionRef& delta : contents) {
		deltas.push_back({ delta.version,
		                   sizeof(MutationsAndVersionRef) + delta.expectedSize(),
		                   mutations.size(),
		                   size_t(delta.mutations.size()) });
		for (const MutationRef& mutation : delta.mutations) {
			mutations.push_back({ mutation.type,
			                      mutation.totalSize(),
			                      toCrustacean(mutation.param1),
			                      toCrustacean(mutation.param2) });
		}
	}
}

namespace {

class Recruited final : public CrustaceanBlobRecruitment {
public:
	Recruited(const BlobWorkerInterface& interf, const ReplyPromise<InitializeBlobWorkerReply>& ready)
	  : interf(interf), ready(ready) {}
	bool announced() const override { return ready.isSet(); }
	void announce(const CrustaceanOutcome& outcome) override {
		if (outcome.state == CrustaceanState::Failed) {
			ready.sendError(toError(outcome));
		} else {
			InitializeBlobWorkerReply reply;
			reply.interf = interf;
			ready.send(reply);
		}
	}

private:
	const BlobWorkerInterface interf;
	const ReplyPromise<InitializeBlobWorkerReply> ready;
};

class Recovered final : public CrustaceanBlobRecruitment {
public:
	explicit Recovered(const Promise<Void>& ready) : ready(ready) {}
	bool announced() const override { return !ready.canBeSet(); }
	void announce(const CrustaceanOutcome&) override { ready.send(Void()); }

private:
	const Promise<Void> ready;
};

struct ReceivedRows {
	explicit ReceivedRows(const RangeResult& rows) : rows(rows) {}
	const RangeResult rows;
};

BlobFilePointerRef toPointer(Arena& arena, const CrustaceanBlobPointer& pointer) {
	BlobFilePointerRef file(arena,
	                        toRef(pointer.name).toString(),
	                        pointer.offset,
	                        pointer.length,
	                        pointer.wholeLength,
	                        pointer.version);
	if (pointer.keys) {
		BlobGranuleCipherKeysCtx keys = *pointer.keys;
		keys.textCipherKey.baseCipher = StringRef(arena, keys.textCipherKey.baseCipher);
		keys.headerCipherKey.baseCipher = StringRef(arena, keys.headerCipherKey.baseCipher);
		keys.ivRef = StringRef(arena, keys.ivRef);
		file.cipherKeysCtx = keys;
	}
	return file;
}

BlobGranuleChunkRef toChunk(Arena& arena, const CrustaceanBlobServed& served) {
	BlobGranuleChunkRef chunk;
	chunk.keyRange = KeyRangeRef(arena, toRef(served.range));
	chunk.includedVersion = served.included;
	chunk.snapshotVersion = served.snapshotVersion;
	if (served.prefix) {
		chunk.tenantPrefix = StringRef(arena, toRef(*served.prefix));
	}
	if (served.snapshot) {
		chunk.snapshotFile = toPointer(arena, *served.snapshot);
	}
	for (const CrustaceanBlobPointer& delta : served.deltas) {
		chunk.deltaFiles.push_back(arena, toPointer(arena, delta));
	}
	for (const CrustaceanBlobRecent& recent : served.recent) {
		chunk.newDeltas.push_back_deep(arena, recent.batch->contents[recent.place]);
	}
	return chunk;
}

template <class... Cases>
struct Match : Cases... {
	using Cases::operator()...;
};
template <class... Cases>
Match(Cases...) -> Match<Cases...>;

template <class Request>
void answer(const Request& request, const CrustaceanOutcome& outcome) {
	if constexpr (std::is_same_v<decltype(request.reply), ReplyPromise<Void>>) {
		if (outcome.state == CrustaceanState::Failed) {
			request.reply.sendError(toError(outcome));
		} else {
			request.reply.send(Void());
		}
	} else {
		request.reply.sendError(toError(outcome));
	}
}

} // namespace

Future<Void> blobWorker(BlobWorkerInterface const& interf,
                        ReplyPromise<InitializeBlobWorkerReply> const& ready,
                        Reference<AsyncVar<ServerDBInfo> const> const& db,
                        IKeyValueStore* const& disk) {
	return CrustaceanBlobWorker::serve(
	    new CrustaceanBlobWorker(interf, db, disk, std::make_unique<Recruited>(interf, ready)), false);
}

Future<Void> blobWorker(BlobWorkerInterface const& interf,
                        Promise<Void> const& ready,
                        Reference<AsyncVar<ServerDBInfo> const> const& db,
                        IKeyValueStore* const& disk) {
	return CrustaceanBlobWorker::serve(
	    new CrustaceanBlobWorker(interf, db, disk, std::make_unique<Recovered>(ready)), true);
}

extern "C" {

void crustacean_blob_worker_drop(CrustaceanBlobWorker* worker) {
	delete worker;
}
CrustaceanOperation* crustacean_blob_worker_granule_call(const CrustaceanBlobWorker* worker) {
	return new CrustaceanMailroom<CrustaceanBlobCall,
	                              BlobGranuleFileRequest,
	                              GranuleStatusStreamRequest,
	                              AssignBlobRangeRequest,
	                              RevokeBlobRangeRequest>(worker->interf.blobGranuleFileRequest.getFuture(),
	                                                      worker->interf.granuleStatusStreamRequest.getFuture(),
	                                                      worker->interf.assignBlobRangeRequest.getFuture(),
	                                                      worker->interf.revokeBlobRangeRequest.getFuture());
}
CrustaceanOperation* crustacean_blob_worker_upkeep_call(const CrustaceanBlobWorker* worker) {
	return new CrustaceanMailroom<CrustaceanBlobCall,
	                              GetGranuleAssignmentsRequest,
	                              HaltBlobWorkerRequest,
	                              MinBlobVersionRequest,
	                              FlushGranuleRequest>(worker->interf.granuleAssignmentsRequest.getFuture(),
	                                                   worker->interf.haltBlobWorker.getFuture(),
	                                                   worker->interf.minBlobVersionRequest.getFuture(),
	                                                   worker->interf.flushGranuleRequest.getFuture());
}
CrustaceanBlobCallView crustacean_blob_call_view(CrustaceanBlobCall* call) {
	CrustaceanBlobCallView view{};
	view.kind = call->request.index();
	std::visit(Match{ [&](BlobGranuleFileRequest& request) {
		                 view.range = toCrustacean(request.keyRange);
		                 view.first = request.beginVersion;
		                 view.second = request.readVersion;
		                 view.tenant = request.tenantInfo.hasTenant() ? request.tenantInfo.tenantId : -1;
		                 view.option = request.canCollapseBegin;
		                 view.other = request.summarize;
		                 view.asked = request.requestTime();
	                 },
	                  [&](GranuleStatusStreamRequest& request) { view.first = request.managerEpoch; },
	                  [&](AssignBlobRangeRequest& request) {
		                  view.range = toCrustacean(request.keyRange);
		                  view.first = request.managerEpoch;
		                  view.second = request.managerSeqno;
		                  view.option = request.type == AssignRequestType::Continue;
	                  },
	                  [&](RevokeBlobRangeRequest& request) {
		                  view.range = toCrustacean(request.keyRange);
		                  view.first = request.managerEpoch;
		                  view.second = request.managerSeqno;
	                  },
	                  [&](GetGranuleAssignmentsRequest& request) { view.first = request.managerEpoch; },
	                  [&](HaltBlobWorkerRequest& request) {
		                  view.first = request.managerEpoch;
		                  view.requester[0] = request.requesterID.first();
		                  view.requester[1] = request.requesterID.second();
	                  },
	                  [&](MinBlobVersionRequest& request) { view.first = request.grv; },
	                  [&](FlushGranuleRequest& request) {
		                  view.range = toCrustacean(request.granuleRange);
		                  view.first = request.managerEpoch;
		                  view.second = request.flushVersion;
		                  view.option = request.compactAfter;
	                  } },
	           call->request);
	return view;
}
void crustacean_blob_call_settle(const CrustaceanBlobCall* call, CrustaceanOutcome outcome) {
	std::visit([&](const auto& request) { answer(request, outcome); }, call->request);
}
void crustacean_blob_call_serve(const CrustaceanBlobCall* call, CrustaceanBlobItems<CrustaceanBlobServed> chunks) {
	BlobGranuleFileReply reply;
	for (const CrustaceanBlobServed& served : chunks) {
		reply.chunks.push_back(reply.arena, toChunk(reply.arena, served));
	}
	std::get<BlobGranuleFileRequest>(call->request).reply.send(reply);
}
void crustacean_blob_call_list(const CrustaceanBlobCall* call, CrustaceanBlobItems<CrustaceanBlobHeld> held) {
	GetGranuleAssignmentsReply reply;
	for (const CrustaceanBlobHeld& it : held) {
		reply.assignments.push_back(reply.arena,
		                            GranuleAssignmentRef(KeyRangeRef(reply.arena, toRef(it.range)), it.epoch, it.seqno));
	}
	std::get<GetGranuleAssignmentsRequest>(call->request).reply.send(reply);
}
void crustacean_blob_call_version(const CrustaceanBlobCall* call, int64_t version) {
	MinBlobVersionReply reply;
	reply.version = version;
	std::get<MinBlobVersionRequest>(call->request).reply.send(reply);
}
CrustaceanManagerStream* crustacean_blob_call_manager(const CrustaceanBlobCall* call) {
	return new CrustaceanManagerStream(std::get<GranuleStatusStreamRequest>(call->request).reply);
}
void crustacean_blob_call_drop(CrustaceanBlobCall* call) {
	delete call;
}

CrustaceanManagerStream* crustacean_blob_manager_none() {
	return new CrustaceanManagerStream();
}
void crustacean_blob_manager_drop(CrustaceanManagerStream* manager) {
	delete manager;
}
int32_t crustacean_blob_manager_same(const CrustaceanManagerStream* one, const CrustaceanManagerStream* other) {
	return *one == *other;
}
CrustaceanOperation* crustacean_blob_manager_ready(const CrustaceanManagerStream* manager) {
	return toOperation(guarded([&] { return manager->onReady(); }));
}
CrustaceanOutcome crustacean_blob_manager_send(const CrustaceanManagerStream* manager,
                                               const CrustaceanBlobNotice* notice) {
	return attempted([&] {
		GranuleStatusReply reply(toRef(notice->range),
		                         notice->split,
		                         notice->writeHot,
		                         notice->tooBig,
		                         notice->continued.epoch,
		                         notice->continued.seqno,
		                         toUID(notice->granule),
		                         notice->since,
		                         notice->blocked,
		                         notice->mergeable,
		                         notice->original.epoch,
		                         notice->original.seqno);
		if (notice->proposed) {
			reply.proposedSplitKey = Key(toRef(*notice->proposed));
		}
		manager->send(reply);
	});
}
void crustacean_blob_manager_refuse(const CrustaceanManagerStream* manager, CrustaceanOutcome outcome) {
	manager->sendError(toError(outcome));
}
void crustacean_blob_manager_limit(CrustaceanManagerStream* manager) {
	manager->setByteLimit(SERVER_KNOBS->BLOBWORKERSTATUSSTREAM_LIMIT_BYTES);
}

CrustaceanWorkerFeed* crustacean_blob_feed_new(const CrustaceanBlobWorker* worker) {
	return new CrustaceanWorkerFeed(makeReference<ChangeFeedData>(worker->database.getPtr()));
}
void crustacean_blob_feed_drop(CrustaceanWorkerFeed* feed) {
	delete feed;
}
CrustaceanOperation* crustacean_blob_feed_follow(const CrustaceanBlobWorker* worker,
                                                 const CrustaceanWorkerFeed* feed,
                                                 const CrustaceanBlobCourse* course,
                                                 void* prefix) {
	Future<Key> prefixed = CrustaceanActor<Key>::run(
	    [prefix](CrustaceanCompletion completion) { return crustacean_blob_prefix_fetch(prefix, completion); });
	return toOperation(guarded([&] {
		return worker->database->getChangeFeedStream(
		    *feed,
		    Key(toRef(course->feed)),
		    course->since,
		    course->until,
		    KeyRange(toRef(course->range)),
		    SERVER_KNOBS->BG_DELTA_FILE_TARGET_BYTES / 4,
		    false,
		    { ReadType::NORMAL, course->ofParent ? CacheResult::True : CacheResult::False },
		    false,
		    prefixed);
	}));
}
CrustaceanOperation* crustacean_blob_feed_next(const CrustaceanWorkerFeed* feed) {
	return new CrustaceanMailroom<CrustaceanBlobBatch, CrustaceanBlobBatch::Contents>((*feed)->mutations.getFuture());
}
int64_t crustacean_blob_feed_version(const CrustaceanWorkerFeed* feed) {
	return (*feed)->getVersion();
}
int64_t crustacean_blob_feed_popped(const CrustaceanWorkerFeed* feed) {
	return (*feed)->popVersion;
}
CrustaceanOperation* crustacean_blob_feed_at_least(const CrustaceanWorkerFeed* feed, int64_t version) {
	return toOperation(guarded([&] { return (*feed)->whenAtLeast(version); }));
}
CrustaceanBlobItems<CrustaceanBlobDelta> crustacean_blob_batch_deltas(const CrustaceanBlobBatch* batch) {
	return toItems(batch->deltas);
}
CrustaceanBlobItems<CrustaceanBlobMutation> crustacean_blob_batch_mutations(const CrustaceanBlobBatch* batch) {
	return toItems(batch->mutations);
}
void crustacean_blob_batch_drop(CrustaceanBlobBatch* batch) {
	delete batch;
}
CrustaceanOperation* crustacean_blob_worker_pop_feed(const CrustaceanBlobWorker* worker,
                                                     CrustaceanKey feed,
                                                     int64_t version) {
	return toOperation(guarded([&] { return worker->database->popChangeFeedMutations(Key(toRef(feed)), version); }));
}
int64_t crustacean_blob_worker_minimum_version(CrustaceanBlobWorker* worker, int64_t latest, int64_t desired) {
	const Database& database = worker->database;
	database->setDesiredChangeFeedVersion(desired);
	Version version = database->getMinimumChangeFeedVersion();
	worker->stats.minimumCFVersion = version;
	worker->stats.cfVersionLag = std::max((Version)0, latest - version);
	worker->stats.notAtLatestChangeFeeds = database->notAtLatestChangeFeeds.size();
	return version;
}

CrustaceanOperation* crustacean_blob_worker_health(const CrustaceanBlobWorker* worker) {
	return toOperation(waitFailureServer(worker->interf.waitFailure.getFuture()));
}
void crustacean_blob_worker_count(CrustaceanBlobWorker* worker, uint32_t counter, int64_t amount) {
	worker->counter(counter) += amount;
}
int64_t crustacean_blob_worker_shift(CrustaceanBlobWorker* worker, uint32_t gauge, int64_t amount) {
	return worker->shifted(gauge, amount);
}
void crustacean_blob_worker_measure(CrustaceanBlobWorker* worker, uint32_t latency, double seconds) {
	worker->latency(latency).addMeasurement(seconds);
}
CrustaceanOperation* crustacean_blob_worker_take(const CrustaceanBlobWorker* worker, uint32_t budget, int64_t amount) {
	return toOperation(worker->budgets[budget]->take(TaskPriority::DefaultYield, amount));
}
void crustacean_blob_worker_give_back(const CrustaceanBlobWorker* worker, uint32_t budget, int64_t amount) {
	worker->budgets[budget]->release(amount);
}
int64_t crustacean_blob_worker_available(const CrustaceanBlobWorker* worker, uint32_t budget) {
	return worker->budgets[budget]->available();
}
int64_t crustacean_blob_worker_memory(CrustaceanBlobWorker* worker) {
	worker->stats.lastResidentMemory = getResidentMemoryUsage();
	return worker->stats.lastResidentMemory;
}
void crustacean_blob_worker_note_memory(CrustaceanBlobWorker* worker, int64_t estimated) {
	worker->stats.estimatedMaxResidentMemory = estimated;
}
CrustaceanOperation* crustacean_blob_worker_latest_key(const CrustaceanBlobWorker* worker, int64_t domain) {
	return crustaceanLatestKey(worker->db, domain);
}
CrustaceanOperation* crustacean_blob_worker_header_key(const CrustaceanBlobWorker* worker) {
	return crustaceanLatestHeaderKey(worker->db);
}
CrustaceanOperation* crustacean_blob_worker_known_key(const CrustaceanBlobWorker* worker, CrustaceanSeal sought) {
	return crustaceanKnownKey(worker->db, sought);
}
CrustaceanOperation* crustacean_blob_worker_locations(const CrustaceanBlobWorker* worker,
                                                      const int64_t* domains,
                                                      size_t count) {
	return crustaceanTenantLocations(worker->db, domains, count);
}
CrustaceanOperation* crustacean_blob_worker_cluster_changed(const CrustaceanBlobWorker* worker) {
	return toOperation(worker->db->onChange());
}
void crustacean_blob_time_locations(double seconds) {
	BlobCipherMetrics::getInstance()->getBlobMetadataLatency.addMeasurement(seconds);
}
CrustaceanOperation* crustacean_blob_worker_load(const CrustaceanBlobWorker* worker, CrustaceanSpan range) {
	return toOperation(crustaceanLoad(guarded(
	    [&] { return worker->database->getStorageMetrics(KeyRange(toRef(range)), CLIENT_KNOBS->TOO_MANY); })));
}
CrustaceanBlobLoad crustacean_blob_load_take(CrustaceanBlobLoad* load) {
	CrustaceanBlobLoad taken = *load;
	delete load;
	return taken;
}
CrustaceanBlobRows* crustacean_blob_rows_new() {
	return new CrustaceanBlobRows();
}
void crustacean_blob_rows_drop(CrustaceanBlobRows* rows) {
	delete rows;
}
CrustaceanOperation* crustacean_blob_rows_next(CrustaceanBlobRows* rows) {
	return new CrustaceanMailroom<ReceivedRows, RangeResult>(rows->getFuture());
}
CrustaceanBlobItems<KeyValueRef> crustacean_blob_rows_view(const ReceivedRows* received) {
	return toItems(static_cast<const VectorRef<KeyValueRef>&>(received->rows));
}
void crustacean_blob_rows_release(ReceivedRows* received) {
	delete received;
}
CrustaceanOperation* crustacean_blob_rows_stream(CrustaceanBackupTransaction* transaction,
                                                 CrustaceanSpan range,
                                                 CrustaceanBlobRows* rows) {
	return toOperation(guarded([&] {
		return nativeTransaction(transaction)
		    .getRangeStream(*rows, KeyRange(toRef(range)), GetRangeLimits(), Snapshot::True);
	}));
}
CrustaceanBackupTransaction* crustacean_transaction_beneath(CrustaceanBackupTransaction* transaction) {
	return toBackupTransaction(&nativeTransaction(transaction));
}
int32_t crustacean_blob_hurried() {
	return g_network->isSimulated() && g_simulator->speedUpSimulation;
}
int32_t crustacean_blob_restart_due() {
	return now() > g_simulator->injectTargetedBWRestartTime;
}
void crustacean_blob_cancel_restart() {
	g_simulator->injectTargetedBWRestartTime = std::numeric_limits<double>::max();
}
Standalone<StringRef>* crustacean_blob_worker_registration(const CrustaceanBlobWorker* worker) {
	return new Standalone<StringRef>(blobWorkerListValue(worker->interf));
}
Standalone<StringRef>* crustacean_blob_worker_affinity(CrustaceanBlobId previous) {
	return new Standalone<StringRef>(blobWorkerAffinityValue(toUID(previous)));
}
CrustaceanOperation* crustacean_blob_worker_encryption(const CrustaceanBlobWorker* worker) {
	return toOperation(map(getDatabaseConfiguration(worker->database, true), [](const DatabaseConfiguration& config) {
		return int(config.encryptionAtRestMode.mode);
	}));
}
int32_t crustacean_blob_worker_announced(const CrustaceanBlobWorker* worker) {
	return worker->recruitment->announced();
}
void crustacean_blob_worker_announce(const CrustaceanBlobWorker* worker, CrustaceanOutcome outcome) {
	worker->recruitment->announce(outcome);
}

IKeyValueStore* crustacean_blob_worker_disk(const CrustaceanBlobWorker* worker) {
	return worker->disk;
}
CrustaceanOperation* crustacean_blob_disk_open(IKeyValueStore* disk) {
	return toOperation(guarded([&] { return disk->init(); }));
}
void crustacean_blob_disk_set(IKeyValueStore* disk, CrustaceanKey key, CrustaceanKey value) {
	disk->set(KeyValueRef(toRef(key), toRef(value)));
}
CrustaceanOperation* crustacean_blob_disk_commit(IKeyValueStore* disk) {
	return toOperation(guarded([&] { return disk->commit(); }));
}
CrustaceanOperation* crustacean_blob_disk_get(IKeyValueStore* disk, CrustaceanKey key) {
	return toOperation(guarded([&] { return disk->readValue(toRef(key)); }));
}
void crustacean_blob_disk_serve_client(const CrustaceanBlobWorker* worker) {
	Database(worker->database)->setStorage(worker->disk);
}
void crustacean_blob_disk_close(IKeyValueStore* disk, int32_t discarded) {
	if (discarded) {
		disk->dispose();
	} else {
		disk->close();
	}
}
}
