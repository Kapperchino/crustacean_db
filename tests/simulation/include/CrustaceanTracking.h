#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanMetrics.h"
#include "fdbserver/DDShardTracker.h"

struct CrustaceanMoveBounds {
	CrustaceanMetrics max;
	CrustaceanMetrics min;
	CrustaceanMetrics error;
};
struct CrustaceanMoveLimits {
	int64_t busyWrites;
	int64_t quietWrites;
	int64_t hotReads;
	int64_t hotReadCount;
	int64_t readCountStep;
	int64_t keyServerBytes;
	int64_t sizeRatio;
	int64_t smallestShard;
	int64_t bytesPerRoot;
	int64_t largestShard;
	int64_t largestBigShard;
	int32_t bigShards;
	double readDensity;
	double averageInterval;
	double readJitter;
};
struct CrustaceanMerging {
	int32_t mostPieces;
	int32_t mostShards;
	int32_t severity;
	double quietTime;
	double patience;
	double earliest;
};
struct CrustaceanTrackerTuning {
	CrustaceanMoveLimits limits;
	CrustaceanMerging merging;
	int64_t splitWrites;
	int64_t sizeGranularity;
	int64_t emptyReadPenalty;
	int64_t lightShardWrites;
	int32_t lightShardsMove;
	int32_t comparedShards;
	int32_t regionCheckRate;
	int32_t regions;
	int32_t reliefUrgency;
	int32_t encodedLocations;
	int32_t physicalShards;
	double answerTime;
	double loggingInterval;
};
struct CrustaceanPhysicalTuning {
	int64_t largestShard;
	double transitionTime;
};
struct CrustaceanPiece {
	CrustaceanSpan keys;
	int32_t measured;
};
struct CrustaceanCutVisitor {
	void* context;
	void (*visit)(void* context, CrustaceanSpan shard, CrustaceanMoveKeys lines);
};

struct CrustaceanTracking {
	DataDistributionTracker* tracker;
	const bool* cancelled;
	Promise<Void> admitted;
};
struct CrustaceanGround {
	Reference<IDDTxnProcessor> db;
};

struct CrustaceanMoveRequest {
	virtual ~CrustaceanMoveRequest() {}
};
template <class T>
struct CrustaceanHeld final : CrustaceanMoveRequest {
	explicit CrustaceanHeld(const T& held) : held(held) {}
	T held;
};
template <class T>
CrustaceanMoveRequest* toRequest(const T& request) {
	return new CrustaceanHeld<T>(request);
}

struct CrustaceanStation;
struct CrustaceanPhysicalShards;

extern "C" {
const CrustaceanStation* crustacean_station_open(CrustaceanTracking*,
                                                 const CrustaceanTrackerTuning*,
                                                 CrustaceanId,
                                                 CrustaceanMoveKeys configured);
uint64_t crustacean_station_guard(const CrustaceanStation*, CrustaceanCompletion);
uint64_t crustacean_station_run(const CrustaceanStation*,
                                CrustaceanOperation* supply,
                                CrustaceanMoveKeys starts,
                                CrustaceanCompletion);
void crustacean_station_average(const CrustaceanStation*, CrustaceanMoveRequest*);
void crustacean_station_measure(const CrustaceanStation*, CrustaceanSpan, CrustaceanMoveRequest*);
void crustacean_station_rank(const CrustaceanStation*,
                             CrustaceanShardSpans shards,
                             double least,
                             double most,
                             CrustaceanMoveRequest*);
uint64_t crustacean_station_rank_now(const CrustaceanStation*,
                                     CrustaceanShardSpans shards,
                                     double least,
                                     double most,
                                     CrustaceanMoveRequest*,
                                     CrustaceanCompletion);
void crustacean_station_list(const CrustaceanStation*, CrustaceanSpan, int32_t limit, CrustaceanMoveRequest*);
void crustacean_station_relieve(const CrustaceanStation*, CrustaceanId server, CrustaceanTeams, int32_t primary);
void crustacean_station_welcome(const CrustaceanStation*, CrustaceanSpan tenant, CrustaceanMoveRequest*);
void crustacean_station_restart(const CrustaceanStation*, CrustaceanSpan);
int64_t crustacean_limits_shard_size(const CrustaceanMoveLimits*, double databaseBytes);
CrustaceanMoveBounds crustacean_limits_shard_bounds(const CrustaceanMoveLimits*, CrustaceanSpan shard, int64_t shardSize);
void crustacean_cuts(CrustaceanSpan tenant, CrustaceanPiece first, CrustaceanPiece last, CrustaceanCutVisitor);

const CrustaceanPhysicalShards* crustacean_physical_open(CrustaceanGround*,
                                                         const CrustaceanPhysicalTuning*,
                                                         const CrustaceanMoveLimits*,
                                                         double since);
uint64_t crustacean_physical_guard(const CrustaceanPhysicalShards*, CrustaceanCompletion);
int32_t crustacean_physical_contains(const CrustaceanPhysicalShards*, uint64_t shard);
uint64_t crustacean_physical_fresh_id(const CrustaceanPhysicalShards*);
uint64_t crustacean_physical_reusable(const CrustaceanPhysicalShards*,
                                      CrustaceanMoveTeam,
                                      const CrustaceanMetrics*,
                                      CrustaceanShardIds excluded);
CrustaceanCounterpart crustacean_physical_counterpart(const CrustaceanPhysicalShards*,
                                                      uint64_t shard,
                                                      const CrustaceanMetrics*,
                                                      void* context,
                                                      void (*visit)(void* context, CrustaceanMoveIds servers));
void crustacean_physical_restore(const CrustaceanPhysicalShards*, CrustaceanSpan, CrustaceanTeams, uint64_t shard);
void crustacean_physical_move_in(const CrustaceanPhysicalShards*,
                                 CrustaceanSpan,
                                 CrustaceanTeams,
                                 uint64_t shard,
                                 const CrustaceanMetrics*);
int32_t crustacean_physical_register(const CrustaceanPhysicalShards*,
                                     CrustaceanSpan,
                                     const CrustaceanMetrics* fresh,
                                     const CrustaceanMetrics* old,
                                     int32_t novelty);
void crustacean_physical_clean_up(const CrustaceanPhysicalShards*);
void crustacean_physical_log(const CrustaceanPhysicalShards*);
}

CrustaceanMoveLimits crustaceanLimits();
CrustaceanTrackerTuning crustaceanTrackerTuning(int regions);
CrustaceanPhysicalTuning crustaceanPhysicalTuning();

class CrustaceanKeysView {
public:
	void add(const KeyRef& key) { raw.push_back(toCrustacean(key)); }
	operator CrustaceanMoveKeys() const { return { raw.data(), raw.size() }; }

private:
	std::vector<CrustaceanKey> raw;
};

class CrustaceanSpansView {
public:
	explicit CrustaceanSpansView(const std::vector<KeyRange>& ranges) {
		for (const KeyRange& range : ranges) {
			raw.push_back(toCrustacean(range));
		}
	}
	operator CrustaceanShardSpans() const { return { raw.data(), raw.size() }; }

private:
	std::vector<CrustaceanSpan> raw;
};
