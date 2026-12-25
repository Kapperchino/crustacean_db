#include "CrustaceanTracking.h"
#include "fdbserver/DDTxnProcessor.h"
#include "fdbserver/TenantCache.h"

using CrustaceanMeasured = std::pair<Optional<StorageMetrics>, int>;
using CrustaceanPoints = Standalone<VectorRef<KeyRef>>;
using CrustaceanHotRanges = Standalone<VectorRef<ReadHotRangeWithMetrics>>;

static uint64_t encode(const CrustaceanMeasured& measured) {
	return reinterpret_cast<uint64_t>(new CrustaceanMeasured(measured));
}
static uint64_t encode(const CrustaceanPoints& points) {
	return reinterpret_cast<uint64_t>(new CrustaceanPoints(points));
}
static uint64_t encode(const CrustaceanHotRanges& ranges) {
	return reinterpret_cast<uint64_t>(new CrustaceanHotRanges(ranges));
}

#include "flow/genericactors.actor.h"

struct CrustaceanMoveReading {
	int32_t measured;
	int32_t pieces;
	CrustaceanMetrics metrics;
};
struct CrustaceanTasks {
	uint64_t watching;
	uint64_t measuring;
	uint64_t checking;
};
struct CrustaceanSummary {
	CrustaceanKey begin;
	int64_t bytes;
	int64_t bytesWritten;
};
struct CrustaceanSummaries {
	const CrustaceanSummary* first;
	size_t count;
};
struct CrustaceanHotShard {
	CrustaceanSpan keys;
	CrustaceanMetrics metrics;
};
struct CrustaceanHotShards {
	const CrustaceanHotShard* first;
	size_t count;
};

namespace {

class CrustaceanTask final : public SAV<Void>, public FastAllocated<CrustaceanTask> {
public:
	using FastAllocated<CrustaceanTask>::operator new;
	using FastAllocated<CrustaceanTask>::operator delete;

	static Future<Void> follow(uint64_t task) { return Future<Void>(new CrustaceanTask(task)); }

	void cancel() override {
		crustacean_task_cancel(task);
		sendErrorAndDelPromiseRef(actor_cancelled());
	}
	void destroy() override { delete this; }

private:
	explicit CrustaceanTask(uint64_t task) : SAV<Void>(1, 1), task(task) {}

	uint64_t task;
};

template <class T>
T& heldIn(CrustaceanMoveRequest* request) {
	return static_cast<CrustaceanHeld<T>*>(request)->held;
}

template <class T, class Value>
void answer(Promise<T>& reply, const CrustaceanOutcome& outcome, const Value& value) {
	if (outcome.state == CrustaceanState::Ready) {
		reply.send(value);
	} else if (!reply.isSet()) {
		reply.sendError(toError(outcome));
	}
}

CrustaceanOperation* readMetrics(const Reference<IDDTxnProcessor>& db,
                                 CrustaceanSpan keys,
                                 const CrustaceanMoveBounds* bounds,
                                 int32_t pieces) {
	return toOperation(db->waitStorageMetrics(KeyRange(toRef(keys)),
	                                          fromCrustacean(bounds->min),
	                                          fromCrustacean(bounds->max),
	                                          fromCrustacean(bounds->error),
	                                          CLIENT_KNOBS->STORAGE_METRICS_SHARD_LIMIT,
	                                          pieces));
}

} // namespace

CrustaceanMoveLimits crustaceanLimits() {
	CrustaceanMoveLimits limits = {};
	limits.busyWrites = SERVER_KNOBS->SHARD_MAX_BYTES_PER_KSEC;
	limits.quietWrites = SERVER_KNOBS->SHARD_MIN_BYTES_PER_KSEC;
	limits.hotReads = SERVER_KNOBS->SHARD_READ_HOT_BANDWIDTH_MIN_PER_KSECONDS;
	limits.hotReadCount = SERVER_KNOBS->SHARD_MAX_READ_OPS_PER_KSEC;
	limits.readCountStep = SERVER_KNOBS->SHARD_READ_OPS_CHANGE_THRESHOLD;
	limits.keyServerBytes = SERVER_KNOBS->KEY_SERVER_SHARD_BYTES;
	limits.sizeRatio = SERVER_KNOBS->SHARD_BYTES_RATIO;
	limits.smallestShard = SERVER_KNOBS->MIN_SHARD_BYTES;
	limits.bytesPerRoot = SERVER_KNOBS->SHARD_BYTES_PER_SQRT_BYTES;
	limits.largestShard = SERVER_KNOBS->MAX_SHARD_BYTES;
	limits.largestBigShard = SERVER_KNOBS->MAX_LARGE_SHARD_BYTES;
	limits.bigShards = SERVER_KNOBS->ALLOW_LARGE_SHARD;
	limits.readDensity = SERVER_KNOBS->SHARD_MAX_READ_DENSITY_RATIO;
	limits.averageInterval = SERVER_KNOBS->STORAGE_METRICS_AVERAGE_INTERVAL_PER_KSECONDS;
	limits.readJitter = SERVER_KNOBS->SHARD_MAX_BYTES_READ_PER_KSEC_JITTER;
	return limits;
}

CrustaceanTrackerTuning crustaceanTrackerTuning(int regions) {
	CrustaceanTrackerTuning tuning = {};
	tuning.limits = crustaceanLimits();
	tuning.merging.mostPieces = CLIENT_KNOBS->SHARD_COUNT_LIMIT;
	tuning.merging.mostShards = SERVER_KNOBS->DD_MERGE_LIMIT;
	tuning.merging.severity = SERVER_KNOBS->DD_SHARD_TRACKING_LOG_SEVERITY;
	tuning.merging.quietTime = SERVER_KNOBS->DD_LOW_BANDWIDTH_DELAY;
	tuning.merging.patience = SERVER_KNOBS->DD_MERGE_COALESCE_DELAY;
	tuning.merging.earliest = FLOW_KNOBS->DELAY_JITTER_OFFSET * SERVER_KNOBS->DD_MERGE_COALESCE_DELAY;
	tuning.splitWrites = SERVER_KNOBS->SHARD_SPLIT_BYTES_PER_KSEC;
	tuning.sizeGranularity = g_network->isSimulated() ? SERVER_KNOBS->DD_SHARD_SIZE_GRANULARITY_SIM
	                                                  : SERVER_KNOBS->DD_SHARD_SIZE_GRANULARITY;
	tuning.emptyReadPenalty = SERVER_KNOBS->EMPTY_READ_PENALTY;
	tuning.lightShardWrites = SERVER_KNOBS->REBALANCE_STORAGE_QUEUE_SHARD_PER_KSEC_MIN;
	tuning.reliefUrgency = SERVER_KNOBS->PRIORITY_REBALANCE_STORAGE_QUEUE;
	tuning.lightShardsMove = SERVER_KNOBS->DD_ENABLE_REBALANCE_STORAGE_QUEUE_WITH_LIGHT_WRITE_SHARD;
	tuning.comparedShards = SERVER_KNOBS->DD_SHARD_COMPARE_LIMIT;
	tuning.regionCheckRate = SERVER_KNOBS->DD_SHARD_USABLE_REGION_CHECK_RATE;
	tuning.regions = regions;
	tuning.encodedLocations = SERVER_KNOBS->SHARD_ENCODE_LOCATION_METADATA;
	tuning.physicalShards = SERVER_KNOBS->SHARD_ENCODE_LOCATION_METADATA && SERVER_KNOBS->ENABLE_DD_PHYSICAL_SHARD;
	tuning.answerTime = SERVER_KNOBS->DD_SHARD_METRICS_TIMEOUT;
	tuning.loggingInterval = SERVER_KNOBS->DATA_DISTRIBUTION_LOGGING_INTERVAL;
	return tuning;
}

CrustaceanPhysicalTuning crustaceanPhysicalTuning() {
	return { SERVER_KNOBS->MAX_PHYSICAL_SHARD_BYTES, SERVER_KNOBS->ANONYMOUS_PHYSICAL_SHARD_TRANSITION_TIME };
}

extern "C" {

void crustacean_tracking_close(CrustaceanTracking* tracking) {
	delete tracking;
}
int32_t crustacean_tracking_withdrawn(CrustaceanTracking* tracking) {
	return *tracking->cancelled;
}
int32_t crustacean_tracking_opened(CrustaceanTracking* tracking) {
	return tracking->tracker->readyToStart.isSet();
}
void crustacean_tracking_open(CrustaceanTracking* tracking) {
	tracking->tracker->readyToStart.send(Void());
}
void crustacean_tracking_admit(CrustaceanTracking* tracking) {
	tracking->admitted.send(Void());
}
CrustaceanOperation* crustacean_tracking_opening(CrustaceanTracking* tracking) {
	return toOperation(yieldedFuture(tracking->tracker->readyToStart.getFuture()));
}
int64_t crustacean_tracking_shard_size(CrustaceanTracking* tracking) {
	return tracking->tracker->maxShardSize->get().orDefault(-1);
}
void crustacean_tracking_resize(CrustaceanTracking* tracking, int64_t bytes) {
	tracking->tracker->maxShardSize->set(bytes);
}
CrustaceanOperation* crustacean_tracking_resizing(CrustaceanTracking* tracking) {
	return toOperation(yieldedFuture(tracking->tracker->maxShardSize->onChange()));
}
int32_t crustacean_tracking_unhealthy(CrustaceanTracking* tracking) {
	return tracking->tracker->anyZeroHealthyTeams->get();
}
CrustaceanOperation* crustacean_tracking_health_change(CrustaceanTracking* tracking) {
	return toOperation(tracking->tracker->anyZeroHealthyTeams->onChange());
}

CrustaceanOperation* crustacean_tracking_read(CrustaceanTracking* tracking,
                                              CrustaceanSpan keys,
                                              const CrustaceanMoveBounds* bounds,
                                              int32_t pieces) {
	return readMetrics(tracking->tracker->db, keys, bounds, pieces);
}
CrustaceanMoveReading crustacean_reading_take(CrustaceanMeasured* measured) {
	CrustaceanMoveReading reading = { measured->first.present(),
		                          measured->second,
		                          toCrustacean(measured->first.orDefault(StorageMetrics())) };
	delete measured;
	return reading;
}
CrustaceanOperation* crustacean_tracking_split_points(CrustaceanTracking* tracking,
                                                      CrustaceanSpan keys,
                                                      const CrustaceanMetrics* limit,
                                                      const CrustaceanMetrics* estimate) {
	return toOperation(tracking->tracker->db->splitStorageMetrics(
	    KeyRange(toRef(keys)), fromCrustacean(*limit), fromCrustacean(*estimate), SERVER_KNOBS->MIN_SHARD_BYTES));
}
void crustacean_split_points_take(CrustaceanPoints* points,
                                  void* context,
                                  void (*visit)(void* context, CrustaceanKey point)) {
	for (const KeyRef& point : *points) {
		visit(context, toCrustacean(point));
	}
	delete points;
}
CrustaceanOperation* crustacean_tracking_hot_ranges(CrustaceanTracking* tracking, CrustaceanSpan keys) {
	return toOperation(tracking->tracker->db->getReadHotRanges(KeyRange(toRef(keys))));
}
void crustacean_hot_ranges_take(CrustaceanHotRanges* ranges,
                                void* context,
                                void (*visit)(void* context, CrustaceanSpan, double density, double bandwidth)) {
	for (const ReadHotRangeWithMetrics& range : *ranges) {
		visit(context, toCrustacean(range.keys), range.density, range.readBandwidthSec);
	}
	delete ranges;
}

void crustacean_tracking_relocate(CrustaceanTracking* tracking, CrustaceanSpan keys, int32_t motive, int32_t cause) {
	tracking->tracker->output.send(
	    RelocateShard(KeyRange(toRef(keys)), DataMovementReason(motive), RelocateReason(cause)));
}
void crustacean_tracking_fail(CrustaceanTracking* tracking, CrustaceanOutcome fault) {
	tracking->tracker->output.sendError(toError(fault));
}
void crustacean_tracking_define(CrustaceanTracking* tracking, CrustaceanSpan shard) {
	tracking->tracker->shardsAffectedByTeamFailure->defineShard(toRef(shard));
}
void crustacean_tracking_shards_of(CrustaceanTracking* tracking, CrustaceanMoveTeam team, CrustaceanSpanVisitor visitor) {
	ShardsAffectedByTeamFailure::Team owner(toVector(team.servers), team.primary);
	for (const KeyRange& shard : tracking->tracker->shardsAffectedByTeamFailure->getShardsFor(owner)) {
		visitor.visit(visitor.context, toCrustacean(shard));
	}
}
void crustacean_tracking_tenure(CrustaceanTracking* tracking, CrustaceanSpan keys, CrustaceanTenureVisitor visitor) {
	const auto [owners, previous] =
	    tracking->tracker->shardsAffectedByTeamFailure->getTeamsForFirstShard(toRef(keys));
	visitor.visit(visitor.context, keys, CrustaceanTeamsView(owners), CrustaceanTeamsView(previous));
}
int32_t crustacean_tracking_must_leave(CrustaceanTracking* tracking,
                                       CrustaceanSpan keys,
                                       const CrustaceanMetrics* fresh,
                                       const CrustaceanMetrics* old,
                                       int32_t novelty) {
	const MoveKeyRangeOutPhysicalShard leaving = tracking->tracker->physicalShardCollection->trackPhysicalShard(
	    KeyRange(toRef(keys)), fromCrustacean(*fresh), fromCrustacean(*old), novelty != 0);
	return bool(leaving);
}
int32_t crustacean_tracking_share_tenant(CrustaceanTracking* tracking, CrustaceanSpan shard, CrustaceanSpan neighbour) {
	if (!SERVER_KNOBS->DD_TENANT_AWARENESS_ENABLED) {
		return true;
	}
	const Reference<TenantCache>& tenants = tracking->tracker->ddTenantCache.get();
	auto owner = tenants->tenantOwning(toRef(shard.begin));
	auto neighbouring = tenants->tenantOwning(toRef(neighbour.begin));
	return owner.present() == neighbouring.present() && (!owner.present() || owner.get() == neighbouring.get());
}
void crustacean_tracking_adopt(CrustaceanTracking* tracking, CrustaceanSpan shard, CrustaceanTasks tasks) {
	ShardTrackedData data;
	data.trackShard = CrustaceanTask::follow(tasks.watching);
	data.trackBytes = CrustaceanTask::follow(tasks.measuring);
	if (tasks.checking) {
		data.trackUsableRegion = CrustaceanTask::follow(tasks.checking);
	}
	tracking->tracker->shards->insert(KeyRange(toRef(shard)), data);
}

void crustacean_request_close(CrustaceanMoveRequest* request) {
	delete request;
}
void crustacean_average_answer(CrustaceanMoveRequest* request, int64_t bytes) {
	heldIn<Promise<int64_t>>(request).send(bytes);
}
void crustacean_metrics_answer(CrustaceanMoveRequest* request, const CrustaceanMetrics* metrics, CrustaceanOutcome outcome) {
	answer(heldIn<GetMetricsRequest>(request).reply, outcome, fromCrustacean(*metrics));
}
void crustacean_hottest_answer(CrustaceanMoveRequest* request,
                               CrustaceanHotShards shards,
                               double least,
                               double most,
                               CrustaceanOutcome outcome) {
	auto& asked = heldIn<GetTopKMetricsRequest>(request);
	const size_t wanted = asked.getTopK();
	std::vector<GetTopKMetricsReply::KeyRangeStorageMetrics> hottest;
	for (size_t i = 0; i < shards.count; i++) {
		const CrustaceanHotShard& shard = shards.first[i];
		hottest.emplace_back(KeyRange(toRef(shard.keys)), fromCrustacean(shard.metrics));
	}
	if (wanted < hottest.size()) {
		std::nth_element(
		    hottest.begin(), hottest.begin() + wanted - 1, hottest.end(), GetTopKMetricsRequest::compare);
		hottest.resize(wanted);
	}
	answer(asked.reply, outcome, GetTopKMetricsReply(hottest, least, most));
}
void crustacean_list_answer(CrustaceanMoveRequest* request, CrustaceanSummaries shards, CrustaceanOutcome outcome) {
	Standalone<VectorRef<DDMetricsRef>> list;
	for (size_t i = 0; i < shards.count; i++) {
		const CrustaceanSummary& shard = shards.first[i];
		list.push_back_deep(list.arena(), DDMetricsRef(shard.bytes, shard.bytesWritten, toRef(shard.begin)));
	}
	answer(heldIn<GetMetricsListRequest>(request).reply, outcome, list);
}
void crustacean_tenant_answer(CrustaceanMoveRequest* request) {
	heldIn<TenantCacheTenantCreated>(request).reply.send(true);
}

void crustacean_ground_close(CrustaceanGround* ground) {
	delete ground;
}
CrustaceanOperation* crustacean_ground_read(CrustaceanGround* ground,
                                            CrustaceanSpan keys,
                                            const CrustaceanMoveBounds* bounds,
                                            int32_t pieces) {
	return readMetrics(ground->db, keys, bounds, pieces);
}
}
