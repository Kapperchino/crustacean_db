#pragma once
#include "CrustaceanAddress.h"
#include "CrustaceanDatabase.h"
#include "CrustaceanDepot.h"
#include "CrustaceanGranuleRestoring.h"
#include "CrustaceanMailroom.h"
#include "fdbclient/BlobWorkerInterface.h"
#include "fdbclient/DatabaseContext.h"
#include "flow/IRateControl.h"
#include "fdbrpc/Stats.h"
#include "fdbserver/BlobManagerInterface.h"
#include "fdbserver/ExclusionTracker.actor.h"
#include "fdbserver/WorkerInterface.actor.h"
#include <deque>
#include <variant>

struct CrustaceanBureauKnobs {
	int64_t snapshotBytes, writtenPerKSecond, leastWrittenPerKSecond;
	int32_t truncatedElements, splittingTruncated, splitFanout, merging;
	double mergeDelay;
	int64_t mergeChecks, mergeFanin, mergeKeyBytes;
	int32_t rangeLog;
	int64_t lifeVersions, many, mostTenants;
	int32_t disks;
	double rejoinSeconds, firstBackoff, longestBackoff, backoffGrowth, listingSpacing, debounce, recruitingDelay,
	    spinDelay;
	int32_t checking;
	double checkTimeout, checkSpacing;
	double dumpSpacing, logRetention;
	CrustaceanKey location;
	CrustaceanManifestKnobs manifests;
	CrustaceanKey logs;
	CrustaceanBlobItems<CrustaceanSpan> system;
};

struct CrustaceanBlobBureau : NonCopyable {
	CrustaceanBlobBureau(const BlobManagerInterface& interf,
	                     const Reference<AsyncVar<ServerDBInfo> const>& db,
	                     int64_t epoch);

	const BlobManagerInterface interf;
	const Reference<AsyncVar<ServerDBInfo> const> db;
	const Database database;
	int64_t gauges[10] = {};
	CounterCollection collection;
	std::deque<Counter> counters;
	Future<Void> logger;
	ExclusionTracker exclusions;
	Reference<IAsyncListener<RequestStream<RecruitBlobWorkerRequest>>> recruiter;
	Optional<RecruitBlobWorkerRequest> lastRequest;
	Reference<IRateControl> checkLimit;
};

struct CrustaceanBureauCall : NonCopyable {
	using Request = std::variant<HaltBlobManagerRequest,
	                             HaltBlobGranulesRequest,
	                             BlobManagerExclusionSafetyCheckRequest,
	                             BlobManagerBlockedRequest>;

	template <class T>
	explicit CrustaceanBureauCall(T&& request) : request(std::forward<T>(request)) {}

	Request request;
};

struct CrustaceanPeerView {
	CrustaceanBlobId id;
	CrustaceanAddress home, address;
};
struct CrustaceanPeerOrder {
	CrustaceanSpan range;
	int64_t epoch, seqno;
	int32_t option;
};
struct CrustaceanPeerHeld {
	CrustaceanSpan range;
	int64_t epoch, seqno;
};
struct CrustaceanPeerStatus {
	CrustaceanSpan range;
	CrustaceanBlobId granule;
	int32_t split, writeHot, tooBig, mergeable;
	int64_t continuedEpoch, continuedSeqno, originalEpoch, originalSeqno, since, blocked;
	int32_t proposes;
	CrustaceanKey proposed;
};
struct CrustaceanBureauCandidate {
	CrustaceanBlobId worker;
	Standalone<StringRef>* locality;
	CrustaceanAddress home, address;
};
struct CrustaceanChunkFile {
	CrustaceanKey name;
	int64_t offset, length, wholeLength, version;
	const BlobGranuleCipherKeysCtx* keys;
};
struct CrustaceanChunkDelta {
	int64_t version;
	uint32_t type;
	CrustaceanKey first, second;
};

using CrustaceanChunks = Standalone<VectorRef<BlobGranuleChunkRef>>;

extern "C" {
uint64_t crustacean_blob_bureau_serve(CrustaceanBlobBureau*,
                                      DatabaseContext*,
                                      CrustaceanBlobId,
                                      int64_t epoch,
                                      int32_t tenantLocations,
                                      const CrustaceanBureauKnobs*,
                                      CrustaceanCompletion);
}
