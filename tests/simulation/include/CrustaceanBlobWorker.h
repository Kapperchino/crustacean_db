#pragma once
#include "CrustaceanDatabase.h"
#include "CrustaceanDepot.h"
#include "CrustaceanMailroom.h"
#include "fdbclient/BlobWorkerCommon.h"
#include "fdbclient/BlobWorkerInterface.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/IKeyValueStore.h"
#include "fdbserver/WorkerInterface.actor.h"

struct CrustaceanBlobWorkerKnobs {
	int32_t compactionBytes, snapshotBytes;
	double leastShare, decrease;
	uint32_t dynamicShare;
	int64_t deltaFileBytes, deltaChunkBytes, snapshotFileBytes, snapshotChunkBytes;
	int32_t filter, wholeUploads, logicalSizes, earlyStop;
	int64_t resnapshotBudget, deltaBudget, hotVersions;
	int32_t merging;
	double mergeDelay, mergeThreshold;
	int64_t leastShardWrites;
	double spinDelay;
	int64_t splitFanout, lifeVersions;
	double flushCleanupDelay;
	int32_t readDriven;
	int64_t readFactor, readDrivenParallelism, grvSpacing, grvHistory;
	double grvIdle, grvBatching, requestTimeout, feedLag;
	int32_t rejecting;
	int64_t fullMemory;
	int32_t restorePage, disks;
	int64_t mostTenants;
};

struct CrustaceanBlobOffer {
	int32_t recovering, tenantLocations;
	CrustaceanKey location;
	CrustaceanBlobWorkerKnobs knobs;
};

class CrustaceanBlobRecruitment {
public:
	virtual ~CrustaceanBlobRecruitment() {}
	virtual bool announced() const = 0;
	virtual void announce(const CrustaceanOutcome& outcome) = 0;
};

struct CrustaceanBlobWorker : NonCopyable {
	CrustaceanBlobWorker(const BlobWorkerInterface& interf,
	                     const Reference<AsyncVar<ServerDBInfo> const>& db,
	                     IKeyValueStore* disk,
	                     std::unique_ptr<CrustaceanBlobRecruitment> recruitment);

	static Future<Void> serve(CrustaceanBlobWorker* worker, bool recovering);

	Counter& counter(uint32_t kind);
	LatencySample& latency(uint32_t kind);
	int64_t shifted(uint32_t gauge, int64_t amount);

	const BlobWorkerInterface interf;
	const Reference<AsyncVar<ServerDBInfo> const> db;
	const Database database;
	IKeyValueStore* const disk;
	const std::unique_ptr<CrustaceanBlobRecruitment> recruitment;
	const Reference<FlowLock> budgets[3];
	BlobWorkerStats stats;
};

struct CrustaceanBlobCall : NonCopyable {
	using Request = std::variant<BlobGranuleFileRequest,
	                             GranuleStatusStreamRequest,
	                             AssignBlobRangeRequest,
	                             RevokeBlobRangeRequest,
	                             GetGranuleAssignmentsRequest,
	                             HaltBlobWorkerRequest,
	                             MinBlobVersionRequest,
	                             FlushGranuleRequest>;

	template <class T>
	explicit CrustaceanBlobCall(T&& request) : request(std::forward<T>(request)) {}

	Request request;
};

struct CrustaceanBlobCallView {
	uint32_t kind;
	CrustaceanSpan range;
	int64_t first, second, tenant;
	int32_t option, other;
	uint64_t requester[2];
	double asked;
};

struct CrustaceanBlobMutation {
	uint32_t type;
	int32_t bytes;
	CrustaceanKey first, second;
};
struct CrustaceanBlobDelta {
	int64_t version;
	size_t bytes, first, count;
};
struct CrustaceanBlobBatch : NonCopyable {
	using Contents = Standalone<VectorRef<MutationsAndVersionRef>>;

	explicit CrustaceanBlobBatch(const Contents& contents);

	const Contents contents;
	std::vector<CrustaceanBlobMutation> mutations;
	std::vector<CrustaceanBlobDelta> deltas;
};

struct CrustaceanBlobPointer {
	CrustaceanKey name;
	int64_t offset, length, wholeLength, version;
	const BlobGranuleCipherKeysCtx* keys;
};
struct CrustaceanBlobRecent {
	const CrustaceanBlobBatch* batch;
	size_t place;
};
struct CrustaceanBlobServed {
	CrustaceanSpan range;
	const CrustaceanKey* prefix;
	int64_t included, snapshotVersion;
	const CrustaceanBlobPointer* snapshot;
	CrustaceanBlobItems<CrustaceanBlobPointer> deltas;
	CrustaceanBlobItems<CrustaceanBlobRecent> recent;
};
struct CrustaceanBlobHeld {
	CrustaceanSpan range;
	int64_t epoch, seqno;
};
struct CrustaceanBlobCourse {
	CrustaceanKey feed;
	int64_t since, until;
	CrustaceanSpan range;
	int32_t ofParent;
};
struct CrustaceanBlobNotice {
	CrustaceanSpan range;
	CrustaceanBlobId granule;
	int32_t split, writeHot, tooBig, mergeable;
	CrustaceanBlobStamp continued, original;
	int64_t since, blocked;
	const CrustaceanKey* proposed;
};

extern "C" {
uint64_t crustacean_blob_worker_serve(CrustaceanBlobWorker*,
                                      DatabaseContext*,
                                      CrustaceanBlobId,
                                      const CrustaceanBlobOffer*,
                                      CrustaceanCompletion);
uint64_t crustacean_blob_prefix_fetch(void* prefix, CrustaceanCompletion);
}
