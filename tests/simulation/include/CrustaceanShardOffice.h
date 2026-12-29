#pragma once
#include "CrustaceanChore.h"
#include "CrustaceanTracking.h"

int64_t getMaxShardSize(double dbSizeEstimate) {
	const CrustaceanMoveLimits limits = crustaceanLimits();
	const int64_t size = crustacean_limits_shard_size(&limits, dbSizeEstimate);
	TraceEvent("MaxShardSize")
	    .suppressFor(60.0)
	    .detail("Bytes", size)
	    .detail("EstimatedDbSize", dbSizeEstimate)
	    .detail("SqrtBytes", SERVER_KNOBS->SHARD_BYTES_PER_SQRT_BYTES)
	    .detail("AllowLargeShard", SERVER_KNOBS->ALLOW_LARGE_SHARD);
	return size;
}

ShardSizeBounds getShardSizeBounds(KeyRangeRef shard, int64_t maxShardSize) {
	const CrustaceanMoveLimits limits = crustaceanLimits();
	const CrustaceanMoveBounds bounds = crustacean_limits_shard_bounds(&limits, toCrustacean(shard), maxShardSize);
	ShardSizeBounds result;
	result.max = fromCrustacean(bounds.max);
	result.min = fromCrustacean(bounds.min);
	result.permittedError = fromCrustacean(bounds.error);
	return result;
}

bool ddLargeTeamEnabled() {
	return SERVER_KNOBS->DD_MAX_SHARDS_ON_LARGE_TEAMS > 0 && !SERVER_KNOBS->SHARD_ENCODE_LOCATION_METADATA;
}

struct RangeToSplit {
	RangeMap<Standalone<StringRef>, ShardTrackedData, KeyRangeRef>::iterator shard;
	Standalone<VectorRef<KeyRef>> faultLines;

	RangeToSplit(RangeMap<Standalone<StringRef>, ShardTrackedData, KeyRangeRef>::iterator shard,
	             Standalone<VectorRef<KeyRef>> faultLines)
	  : shard(shard), faultLines(faultLines) {}
};

void traceSplit(KeyRange keys, Standalone<VectorRef<KeyRef>>& splitKeys) {
	TraceEvent(SevInfo, "ExecutingShardSplit").detail("AtKeys", printable(splitKeys)).detail("Shard", keys);
}

struct FoundSplits {
	KeyRangeMap<ShardTrackedData>* shards;
	std::vector<RangeToSplit> splits;

	static void add(void* context, CrustaceanSpan shard, CrustaceanMoveKeys lines) {
		auto found = static_cast<FoundSplits*>(context);
		Standalone<VectorRef<KeyRef>> faultLines;
		for (size_t i = 0; i < lines.count; i++) {
			faultLines.push_back_deep(faultLines.arena(), toRef(lines.first[i]));
		}
		found->splits.emplace_back(found->shards->rangeContaining(toRef(shard.begin)), faultLines);
	}
};

std::vector<RangeToSplit> findTenantShardBoundaries(KeyRangeMap<ShardTrackedData>* shards, KeyRange tenantKeys) {
	auto first = shards->rangeContaining(tenantKeys.begin);
	auto last = shards->rangeContainingKeyBefore(tenantKeys.end);
	FoundSplits found = { shards, {} };
	crustacean_cuts(toCrustacean(tenantKeys),
	                { toCrustacean(first->range()), first->value().stats->get().present() },
	                { toCrustacean(last->range()), last->value().stats->get().present() },
	                { &found, FoundSplits::add });
	return found.splits;
}

DataDistributionTracker::DataDistributionTracker(DataDistributionTrackerInitParams const& params)
  : IDDShardTracker(), db(params.db), distributorId(params.distributorId), shards(params.shards), actors(false),
    systemSizeEstimate(0), dbSizeEstimate(new AsyncVar<int64_t>()), maxShardSize(new AsyncVar<Optional<int64_t>>()),
    output(params.output), shardsAffectedByTeamFailure(params.shardsAffectedByTeamFailure),
    physicalShardCollection(params.physicalShardCollection), readyToStart(params.readyToStart),
    anyZeroHealthyTeams(params.anyZeroHealthyTeams), trackerCancelled(params.trackerCancelled),
    ddTenantCache(params.ddTenantCache), usableRegions(params.usableRegions) {}

DataDistributionTracker::~DataDistributionTracker() {
	if (trackerCancelled) {
		*trackerCancelled = true;
	}
	actors.clear(false);
}

const CrustaceanStation* openStation(DataDistributionTracker* self, CrustaceanMoveKeys configured, Promise<Void> admitted) {
	const CrustaceanTrackerTuning tuning = crustaceanTrackerTuning(self->usableRegions);
	return crustacean_station_open(
	    new CrustaceanTracking{ self, self->trackerCancelled, admitted },
	    &tuning,
	    toCrustacean(self->distributorId),
	    configured);
}

Future<Void> fetchTopKShardMetrics(DataDistributionTracker* self, GetTopKMetricsRequest req) {
	const CrustaceanStation* station = openStation(self, {}, Promise<Void>());
	const CrustaceanSpansView shards(req.keys);
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_station_rank_now(
		    station, shards, req.minReadLoadPerKSecond, req.maxReadLoadPerKSecond, toRequest(req), completion);
	});
}

class CrustaceanStationSupply final : public CrustaceanChore {
public:
	enum Call : size_t { Average, Metrics, Ranking, List, Relief, Tenant, Restart, Admission, Calls };

	CrustaceanStationSupply(DataDistributionTracker* self, const CrustaceanStation* station, Future<Void> admission)
	  : self(self), station(station), admission(admission) {}

	CrustaceanOperation* listen(size_t call) override {
		const bool isListening = call == Admission ? stage == Stage::Preparing : stage == Stage::Open;
		return isListening ? listenTo(Call(call)) : awaited(Future<Void>(Never()));
	}

	bool answer(size_t call) override {
		switch (Call(call)) {
		case Average:
			crustacean_station_average(station, toRequest(taken(average)));
			break;
		case Metrics: {
			const GetMetricsRequest request = taken(metrics);
			crustacean_station_measure(station, toCrustacean(request.keys), toRequest(request));
			break;
		}
		case Ranking: {
			const GetTopKMetricsRequest request = taken(ranking);
			crustacean_station_rank(station,
			                        CrustaceanSpansView(request.keys),
			                        request.minReadLoadPerKSecond,
			                        request.maxReadLoadPerKSecond,
			                        toRequest(request));
			break;
		}
		case List: {
			const GetMetricsListRequest request = taken(list);
			crustacean_station_list(station, toCrustacean(request.keys), request.shardLimit, toRequest(request));
			break;
		}
		case Relief: {
			const RebalanceStorageQueueRequest request = taken(relief);
			crustacean_station_relieve(
			    station, toCrustacean(request.serverId), CrustaceanTeamsView(request.teams), request.primary);
			break;
		}
		case Tenant: {
			const TenantCacheTenantCreated created = taken(tenant);
			crustacean_station_welcome(station, toCrustacean(created.keys), toRequest(created));
			break;
		}
		case Restart:
			crustacean_station_restart(station, toCrustacean(taken(restart)));
			break;
		case Admission:
			open();
			break;
		case Calls:
			UNREACHABLE();
		}
		return true;
	}

private:
	enum class Stage { Preparing, Open };

	template <class T>
	static T taken(Optional<T>& slot) {
		return std::exchange(slot, Optional<T>()).get();
	}

	void open() {
		if (SERVER_KNOBS->DD_TENANT_AWARENESS_ENABLED) {
			ASSERT(self->ddTenantCache.present());
			created = self->ddTenantCache.get()->tenantCreationSignal;
		}
		stage = Stage::Open;
	}

	CrustaceanOperation* listenTo(Call call) {
		switch (call) {
		case Average:
			return new CrustaceanIncoming<Promise<int64_t>>(self->averageShardBytes, average);
		case Metrics:
			return new CrustaceanIncoming<GetMetricsRequest>(self->getShardMetrics, metrics);
		case Ranking:
			return new CrustaceanIncoming<GetTopKMetricsRequest>(self->getTopKMetrics, ranking);
		case List:
			return new CrustaceanIncoming<GetMetricsListRequest>(self->getShardMetricsList, list);
		case Relief:
			return new CrustaceanIncoming<RebalanceStorageQueueRequest>(self->triggerStorageQueueRebalance, relief);
		case Tenant:
			return new CrustaceanIncoming<TenantCacheTenantCreated>(created.getFuture(), tenant);
		case Restart:
			return new CrustaceanIncoming<KeyRange>(
			    self->shardsAffectedByTeamFailure->restartShardTracker.getFuture(), restart);
		case Admission:
			return awaited(admission);
		case Calls:
			break;
		}
		UNREACHABLE();
	}

	DataDistributionTracker* const self;
	const CrustaceanStation* const station;
	const Future<Void> admission;
	const Reference<EventCacheHolder> statistics = makeReference<EventCacheHolder>("DDTrackerStats");
	PromiseStream<TenantCacheTenantCreated> created;
	Stage stage = Stage::Preparing;
	Optional<Promise<int64_t>> average;
	Optional<GetMetricsRequest> metrics;
	Optional<GetTopKMetricsRequest> ranking;
	Optional<GetMetricsListRequest> list;
	Optional<RebalanceStorageQueueRequest> relief;
	Optional<TenantCacheTenantCreated> tenant;
	Optional<KeyRange> restart;
};

Future<Void> DataDistributionTracker::run(
    Reference<DataDistributionTracker> self,
    const Reference<InitialDataDistribution>& initData,
    const FutureStream<GetMetricsRequest>& getShardMetrics,
    const FutureStream<GetTopKMetricsRequest>& getTopKMetrics,
    const FutureStream<GetMetricsListRequest>& getShardMetricsList,
    const FutureStream<Promise<int64_t>>& getAverageShardBytes,
    const FutureStream<RebalanceStorageQueueRequest>& triggerStorageQueueRebalance) {
	self->getShardMetrics = getShardMetrics;
	self->getTopKMetrics = getTopKMetrics;
	self->getShardMetricsList = getShardMetricsList;
	self->averageShardBytes = getAverageShardBytes;
	self->triggerStorageQueueRebalance = triggerStorageQueueRebalance;
	self->userRangeConfig = initData->userRangeConfig;
	CrustaceanKeysView configured;
	for (auto range : self->userRangeConfig->ranges()) {
		configured.add(range->range().begin);
	}
	CrustaceanKeysView starts;
	for (const auto& shard : initData->shards) {
		starts.add(shard.key);
	}
	Promise<Void> admitted;
	const CrustaceanStation* station = openStation(self.getPtr(), configured, admitted);
	self->actors.add(CrustaceanActor<Void>::run(
	    [=](CrustaceanCompletion completion) { return crustacean_station_guard(station, completion); }));
	const Future<Void> supply =
	    crustaceanServe(new CrustaceanStationSupply(self.getPtr(), station, admitted.getFuture()),
	                    CrustaceanStationSupply::Calls);
	return holdWhile(self, CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		                 return crustacean_station_run(station, toOperation(supply), starts, completion);
	                 }));
}

using PhysicalShards = std::unordered_map<uint64_t, PhysicalShardCollection::PhysicalShard>;

const CrustaceanPhysicalShards* crustaceanHome(PhysicalShards& instances, Reference<IDDTxnProcessor> db, double since) {
	auto [home, opened] = instances.try_emplace(UID().first());
	if (opened) {
		const CrustaceanPhysicalTuning tuning = crustaceanPhysicalTuning();
		const CrustaceanMoveLimits limits = crustaceanLimits();
		auto shards = crustacean_physical_open(new CrustaceanGround{ db }, &tuning, &limits, since);
		home->second.id = reinterpret_cast<uint64_t>(shards);
		home->second.rangeData[allKeys].trackMetrics = CrustaceanActor<Void>::run(
		    [=](CrustaceanCompletion completion) { return crustacean_physical_guard(shards, completion); });
	}
	return reinterpret_cast<const CrustaceanPhysicalShards*>(home->second.id);
}

uint64_t PhysicalShardCollection::generateNewPhysicalShardID(uint64_t debugID) {
	return crustacean_physical_fresh_id(
	    crustaceanHome(physicalShardInstances, txnProcessor, lastTransitionStartTime));
}

Optional<uint64_t> PhysicalShardCollection::trySelectAvailablePhysicalShardFor(
    ShardsAffectedByTeamFailure::Team team,
    StorageMetrics const& moveInMetrics,
    const std::unordered_set<uint64_t>& excludedPhysicalShards,
    uint64_t debugID) {
	const std::vector<uint64_t> excluded(excludedPhysicalShards.begin(), excludedPhysicalShards.end());
	const CrustaceanMetrics metrics = toCrustacean(moveInMetrics);
	const uint64_t shard =
	    crustacean_physical_reusable(crustaceanHome(physicalShardInstances, txnProcessor, lastTransitionStartTime),
	                                 toCrustacean(team),
	                                 &metrics,
	                                 { excluded.data(), excluded.size() });
	return shard ? Optional<uint64_t>(shard) : Optional<uint64_t>();
}

std::pair<Optional<ShardsAffectedByTeamFailure::Team>, bool> PhysicalShardCollection::tryGetAvailableRemoteTeamWith(
    uint64_t inputPhysicalShardID,
    StorageMetrics const& moveInMetrics,
    uint64_t debugID) {
	ShardsAffectedByTeamFailure::Team team({}, false);
	const CrustaceanMetrics metrics = toCrustacean(moveInMetrics);
	const CrustaceanCounterpart found = crustacean_physical_counterpart(
	    crustaceanHome(physicalShardInstances, txnProcessor, lastTransitionStartTime),
	    inputPhysicalShardID,
	    &metrics,
	    &team.servers,
	    [](void* context, CrustaceanMoveIds servers) { *static_cast<std::vector<UID>*>(context) = toVector(servers); });
	return { found.paired ? Optional<ShardsAffectedByTeamFailure::Team>(team)
		                  : Optional<ShardsAffectedByTeamFailure::Team>(),
		     found.available != 0 };
}

void PhysicalShardCollection::initPhysicalShardCollection(KeyRange keys,
                                                          std::vector<ShardsAffectedByTeamFailure::Team> selectedTeams,
                                                          uint64_t physicalShardID,
                                                          uint64_t debugID) {
	crustacean_physical_restore(crustaceanHome(physicalShardInstances, txnProcessor, lastTransitionStartTime),
	                            toCrustacean(keys),
	                            CrustaceanTeamsView(selectedTeams),
	                            physicalShardID);
}

void PhysicalShardCollection::updatePhysicalShardCollection(
    KeyRange keys,
    bool isRestore,
    std::vector<ShardsAffectedByTeamFailure::Team> selectedTeams,
    uint64_t physicalShardID,
    const StorageMetrics& metrics,
    uint64_t debugID) {
	const CrustaceanMetrics moved = toCrustacean(metrics);
	crustacean_physical_move_in(crustaceanHome(physicalShardInstances, txnProcessor, lastTransitionStartTime),
	                            toCrustacean(keys),
	                            CrustaceanTeamsView(selectedTeams),
	                            physicalShardID,
	                            &moved);
}

MoveKeyRangeOutPhysicalShard PhysicalShardCollection::trackPhysicalShard(KeyRange keyRange,
                                                                         StorageMetrics const& newMetrics,
                                                                         StorageMetrics const& oldMetrics,
                                                                         bool initWithNewMetrics) {
	const CrustaceanMetrics fresh = toCrustacean(newMetrics);
	const CrustaceanMetrics old = toCrustacean(oldMetrics);
	return MoveKeyRangeOutPhysicalShard(
	    crustacean_physical_register(crustaceanHome(physicalShardInstances, txnProcessor, lastTransitionStartTime),
	                                 toCrustacean(keyRange),
	                                 &fresh,
	                                 &old,
	                                 initWithNewMetrics) != 0);
}

void PhysicalShardCollection::cleanUpPhysicalShardCollection() {
	crustacean_physical_clean_up(crustaceanHome(physicalShardInstances, txnProcessor, lastTransitionStartTime));
}

void PhysicalShardCollection::logPhysicalShardCollection() {
	crustacean_physical_log(crustaceanHome(physicalShardInstances, txnProcessor, lastTransitionStartTime));
}

bool PhysicalShardCollection::physicalShardExists(uint64_t physicalShardID) {
	return crustacean_physical_contains(crustaceanHome(physicalShardInstances, txnProcessor, lastTransitionStartTime),
	                                    physicalShardID) != 0;
}
