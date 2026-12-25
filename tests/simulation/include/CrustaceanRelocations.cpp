#include "CrustaceanRelocations.h"
#include "CrustaceanMetrics.h"
#include "fdbrpc/sim_validation.h"
#include "fdbrpc/simulator.h"
#include "fdbserver/DDTxnProcessor.h"

using CrustaceanTeamReply = std::pair<Optional<Reference<IDataDistributionTeam>>, bool>;
using SourceServers = IDDTxnProcessor::SourceServers;

static uint64_t encode(const StorageMetrics& metrics) {
	return reinterpret_cast<uint64_t>(new StorageMetrics(metrics));
}
static uint64_t encode(const SourceServers& servers) {
	return reinterpret_cast<uint64_t>(new SourceServers(servers));
}
static uint64_t encode(const GetTopKMetricsReply& reply) {
	return reinterpret_cast<uint64_t>(new GetTopKMetricsReply(reply));
}
static uint64_t encode(const HealthMetrics& metrics) {
	return reinterpret_cast<uint64_t>(new HealthMetrics(metrics));
}
static uint64_t encode(const CrustaceanTeamReply& reply) {
	if (!reply.first.present()) {
		return 0;
	}
	return reinterpret_cast<uint64_t>(Reference<IDataDistributionTeam>(reply.first.get()).extractPtr()) | reply.second;
}

#include "flow/genericactors.actor.h"

struct CrustaceanExtremes {
	double least, most;
};
struct CrustaceanMoveSearch {
	int32_t selection;
	int32_t leastFilled;
	int32_t leastRead;
	int32_t holdingShards;
	int32_t withinShardLimit;
	int32_t balancingReads;
	int32_t storageQueueAware;
	int32_t bestIfMovedOut;
	double penalty;
	const CrustaceanSpan* keys;
	CrustaceanMoveIds sources;
	CrustaceanMoveIds completeSources;
};
struct CrustaceanTransfer {
	CrustaceanId mover;
	CrustaceanId trace;
	CrustaceanSpan keys;
	CrustaceanMoveIds destinations;
	CrustaceanMoveIds healthy;
};
struct CrustaceanTransferring {
	CrustaceanOperation* moved;
	CrustaceanOperation* copied;
};

CrustaceanTuning crustaceanTuning(int teamSize, int regionTeamSize) {
	CrustaceanTuning tuning = {};
	tuning.urgencies[int(DataMovementReason::INVALID)] = -1;
	auto urgency = [&](DataMovementReason reason, int value) { tuning.urgencies[int(reason)] = value; };
	urgency(DataMovementReason::RECOVER_MOVE, SERVER_KNOBS->PRIORITY_RECOVER_MOVE);
	urgency(DataMovementReason::REBALANCE_UNDERUTILIZED_TEAM, SERVER_KNOBS->PRIORITY_REBALANCE_UNDERUTILIZED_TEAM);
	urgency(DataMovementReason::REBALANCE_OVERUTILIZED_TEAM, SERVER_KNOBS->PRIORITY_REBALANCE_OVERUTILIZED_TEAM);
	urgency(DataMovementReason::REBALANCE_READ_OVERUTIL_TEAM, SERVER_KNOBS->PRIORITY_REBALANCE_READ_OVERUTIL_TEAM);
	urgency(DataMovementReason::REBALANCE_READ_UNDERUTIL_TEAM, SERVER_KNOBS->PRIORITY_REBALANCE_READ_UNDERUTIL_TEAM);
	urgency(DataMovementReason::PERPETUAL_STORAGE_WIGGLE, SERVER_KNOBS->PRIORITY_PERPETUAL_STORAGE_WIGGLE);
	urgency(DataMovementReason::TEAM_HEALTHY, SERVER_KNOBS->PRIORITY_TEAM_HEALTHY);
	urgency(DataMovementReason::TEAM_CONTAINS_UNDESIRED_SERVER, SERVER_KNOBS->PRIORITY_TEAM_CONTAINS_UNDESIRED_SERVER);
	urgency(DataMovementReason::TEAM_REDUNDANT, SERVER_KNOBS->PRIORITY_TEAM_REDUNDANT);
	urgency(DataMovementReason::MERGE_SHARD, SERVER_KNOBS->PRIORITY_MERGE_SHARD);
	urgency(DataMovementReason::POPULATE_REGION, SERVER_KNOBS->PRIORITY_POPULATE_REGION);
	urgency(DataMovementReason::TEAM_UNHEALTHY, SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY);
	urgency(DataMovementReason::TEAM_2_LEFT, SERVER_KNOBS->PRIORITY_TEAM_2_LEFT);
	urgency(DataMovementReason::TEAM_1_LEFT, SERVER_KNOBS->PRIORITY_TEAM_1_LEFT);
	urgency(DataMovementReason::TEAM_FAILED, SERVER_KNOBS->PRIORITY_TEAM_FAILED);
	urgency(DataMovementReason::TEAM_0_LEFT, SERVER_KNOBS->PRIORITY_TEAM_0_LEFT);
	urgency(DataMovementReason::SPLIT_SHARD, SERVER_KNOBS->PRIORITY_SPLIT_SHARD);
	urgency(DataMovementReason::ENFORCE_MOVE_OUT_OF_PHYSICAL_SHARD,
	        SERVER_KNOBS->PRIORITY_ENFORCE_MOVE_OUT_OF_PHYSICAL_SHARD);
	urgency(DataMovementReason::REBALANCE_STORAGE_QUEUE, SERVER_KNOBS->PRIORITY_REBALANCE_STORAGE_QUEUE);
	tuning.teamSize = teamSize;
	tuning.regionTeamSize = regionTeamSize;
	tuning.movesPerSource = SERVER_KNOBS->RELOCATION_PARALLELISM_PER_SOURCE_SERVER;
	tuning.movesPerDestination = SERVER_KNOBS->RELOCATION_PARALLELISM_PER_DEST_SERVER;
	tuning.wigglesPerSource = SERVER_KNOBS->WIGGLING_RELOCATION_PARALLELISM_PER_SOURCE_SERVER;
	tuning.mergesPerTeam = SERVER_KNOBS->MERGE_RELOCATION_PARALLELISM_PER_TEAM;
	tuning.sourceFetches = SERVER_KNOBS->DD_FETCH_SOURCE_PARALLELISM;
	tuning.balancingMoves = SERVER_KNOBS->DD_REBALANCE_PARALLELISM;
	tuning.balancingAttempts = SERVER_KNOBS->REBALANCE_MAX_RETRIES;
	tuning.hotShards = SERVER_KNOBS->READ_REBALANCE_SHARD_TOPK;
	tuning.readMovesPerSource = SERVER_KNOBS->READ_REBALANCE_SRC_PARALLELISM;
	tuning.countedServers = SERVER_KNOBS->DD_QUEUE_COUNTER_MAX_LOG;
	tuning.totalNeededServers = SERVER_KNOBS->USE_OLD_NEEDED_SERVERS;
	tuning.encodedLocations = SERVER_KNOBS->SHARD_ENCODE_LOCATION_METADATA;
	tuning.physicalShards =
	    SERVER_KNOBS->SHARD_ENCODE_LOCATION_METADATA && SERVER_KNOBS->ENABLE_DD_PHYSICAL_SHARD;
	tuning.physicalExperiment = SERVER_KNOBS->ENABLE_PHYSICAL_SHARD_MOVE_EXPERIMENT;
	tuning.storageQueueAware = SERVER_KNOBS->ENABLE_STORAGE_QUEUE_AWARE_TEAM_SELECTION;
	tuning.preferIdleReaders = SERVER_KNOBS->DD_PREFER_LOW_READ_UTIL_TEAM;
	tuning.readSampling = SERVER_KNOBS->READ_SAMPLING_ENABLED;
	tuning.verbose = SERVER_KNOBS->DD_ENABLE_VERBOSE_TRACING;
	tuning.countersSummarized = SERVER_KNOBS->DD_QUEUE_COUNTER_SUMMARIZE;
	tuning.minimumShardBytes = SERVER_KNOBS->MIN_SHARD_BYTES;
	tuning.windowSamples = SERVER_KNOBS->MOVING_WINDOW_SAMPLE_SIZE / sizeof(std::pair<double, int64_t>);
	tuning.emptyReadPenalty = SERVER_KNOBS->EMPTY_READ_PENALTY;
	tuning.physicalMoveOdds = SERVER_KNOBS->DD_PHYSICAL_SHARD_MOVE_PROBABILITY;
	tuning.unhealthyBestOdds = SERVER_KNOBS->PROBABILITY_TEAM_UNHEALTHY_DATAMOVE_CHOOSE_TRUE_BEST_DEST;
	tuning.redundantBestOdds = SERVER_KNOBS->PROBABILITY_TEAM_REDUNDANT_DATAMOVE_CHOOSE_TRUE_BEST_DEST;
	tuning.healthyPenalty = SERVER_KNOBS->INFLIGHT_PENALTY_HEALTHY;
	tuning.unhealthyPenalty = SERVER_KNOBS->INFLIGHT_PENALTY_UNHEALTHY;
	tuning.criticalPenalty = SERVER_KNOBS->INFLIGHT_PENALTY_ONE_LEFT;
	tuning.leastSpaceRatio = SERVER_KNOBS->TARGET_AVAILABLE_SPACE_RATIO;
	tuning.overloadPause = SERVER_KNOBS->DEST_OVERLOADED_DELAY;
	tuning.stuckPause = SERVER_KNOBS->BEST_TEAM_STUCK_DELAY;
	tuning.retryPause = SERVER_KNOBS->RETRY_RELOCATESHARD_DELAY;
	tuning.checkupInterval = SERVER_KNOBS->HEALTH_POLL_TIME;
	tuning.metricsInterval = SERVER_KNOBS->STORAGE_METRICS_AVERAGE_INTERVAL;
	tuning.loggingInterval = SERVER_KNOBS->DD_QUEUE_LOGGING_INTERVAL;
	tuning.countingInterval = SERVER_KNOBS->DD_QUEUE_COUNTER_REFRESH_INTERVAL;
	tuning.rateInterval = SERVER_KNOBS->DD_TRACE_MOVE_BYTES_AVERAGE_INTERVAL;
	tuning.shortestBalancingInterval = SERVER_KNOBS->BG_REBALANCE_POLLING_INTERVAL;
	tuning.longestBalancingInterval = SERVER_KNOBS->BG_REBALANCE_MAX_POLLING_INTERVAL;
	tuning.switchInterval = SERVER_KNOBS->BG_REBALANCE_SWITCH_CHECK_INTERVAL;
	tuning.readDifference = SERVER_KNOBS->READ_REBALANCE_DIFF_FRAC;
	tuning.readShardFraction = SERVER_KNOBS->READ_REBALANCE_MAX_SHARD_FRAC;
	tuning.leastShardReads = SERVER_KNOBS->READ_REBALANCE_MIN_READ_BYTES_KS;
	tuning.leastCpu = SERVER_KNOBS->READ_REBALANCE_CPU_THRESHOLD;
	return tuning;
}

void crustaceanOrder(const CrustaceanRelocations* relocations, const RelocateShard& shard) {
	CrustaceanRelocationOrder order = { toCrustacean(shard.keys),
		                      shard.priority,
		                      shard.cancelled,
		                      nullptr,
		                      toCrustacean(shard.dataMoveId),
		                      toCrustacean(shard.traceId),
		                      int32_t(shard.reason),
		                      int32_t(shard.moveReason) };
	if (shard.isRestore()) {
		const DataMove& move = *shard.dataMove;
		const std::vector<UID> sources(move.meta.src.begin(), move.meta.src.end());
		const std::string description = move.meta.toString();
		const CrustaceanRelocationRestored restored = { toCrustacean(move.meta.id),
			                                  toCrustacean(sources),
			                                  toCrustacean(move.primaryDest),
			                                  toCrustacean(move.remoteDest),
			                                  toCrustacean(StringRef(description)) };
		order.restored = &restored;
		crustacean_relocations_order(relocations, &order);
	} else {
		crustacean_relocations_order(relocations, &order);
	}
}

extern "C" {

void crustacean_dispatch_close(CrustaceanDispatch* dispatch) {
	delete dispatch;
}
int32_t crustacean_dispatch_suspicious() {
	return EXPENSIVE_VALIDATION;
}
int32_t crustacean_dispatch_hurried() {
	return g_network->isSimulated() && g_simulator->speedUpSimulation;
}
uint64_t crustacean_random_bits() {
	return deterministicRandom()->randomUInt64();
}
CrustaceanId crustacean_random_id() {
	return toCrustacean(deterministicRandom()->randomUniqueID());
}
void crustacean_dispatch_publish(CrustaceanDispatch* dispatch, int32_t wiggling, int32_t active) {
	(wiggling ? dispatch->processingWiggle : dispatch->processingUnhealthy)->set(active);
}
void crustacean_dispatch_propose(CrustaceanDispatch* dispatch,
                                 CrustaceanSpan keys,
                                 int32_t motive,
                                 int32_t cause,
                                 CrustaceanId trace) {
	dispatch->queue->output.send(
	    RelocateShard(KeyRange(toRef(keys)), DataMovementReason(motive), RelocateReason(cause), toUid(trace)));
}
void crustacean_dispatch_watch_duration(double seconds) {
	if (g_network->isSimulated() && debug_isCheckRelocationDuration() && seconds > 60) {
		TraceEvent(SevWarnAlways, "RelocationDurationTooLong").detail("Duration", seconds);
		debug_setCheckRelocationDuration(false);
	}
}

CrustaceanOperation* crustacean_dispatch_sources(CrustaceanDispatch* dispatch, CrustaceanSpan keys) {
	return toOperation(dispatch->queue->txnProcessor->getSourceServersForRange(toRef(keys)));
}
void crustacean_sources_take(SourceServers* servers,
                             void* context,
                             void (*visit)(void* context, CrustaceanMoveIds holding, CrustaceanMoveIds complete)) {
	visit(context, toCrustacean(servers->srcServers), toCrustacean(servers->completeSources));
	delete servers;
}

CrustaceanOperation* crustacean_dispatch_search_team(CrustaceanDispatch* dispatch,
                                                     size_t collection,
                                                     const CrustaceanMoveSearch* search) {
	Optional<KeyRange> keys;
	if (search->keys) {
		keys = KeyRange(toRef(*search->keys));
	}
	GetTeamRequest request(TeamSelect(TeamSelect::Value(search->selection)),
	                       PreferLowerDiskUtil(search->leastFilled != 0),
	                       TeamMustHaveShards(search->holdingShards != 0),
	                       PreferLowerReadUtil(search->leastRead != 0),
	                       PreferWithinShardLimit(search->withinShardLimit != 0),
	                       ForReadBalance(search->balancingReads != 0),
	                       search->penalty,
	                       keys);
	request.src = toVector(search->sources);
	request.completeSources = toVector(search->completeSources);
	request.storageQueueAware = search->storageQueueAware;
	request.wantTrueBestIfMoveout = search->bestIfMovedOut;
	return toOperation(brokenPromiseToNever(dispatch->queue->teamCollections[collection].getTeam.getReply(request)));
}
CrustaceanOperation* crustacean_dispatch_name_team(CrustaceanDispatch* dispatch,
                                                   size_t collection,
                                                   CrustaceanMoveIds servers,
                                                   CrustaceanSpan keys) {
	GetTeamRequest request(toVector(servers));
	request.keys = KeyRange(toRef(keys));
	return toOperation(brokenPromiseToNever(dispatch->queue->teamCollections[collection].getTeam.getReply(request)));
}

CrustaceanOperation* crustacean_dispatch_metrics(CrustaceanDispatch* dispatch, CrustaceanSpan keys) {
	return toOperation(
	    brokenPromiseToNever(dispatch->queue->getShardMetrics.getReply(GetMetricsRequest(KeyRange(toRef(keys))))));
}
CrustaceanMetrics crustacean_metrics_take(StorageMetrics* metrics) {
	CrustaceanMetrics taken = toCrustacean(*metrics);
	delete metrics;
	return taken;
}
CrustaceanOperation* crustacean_dispatch_average_bytes(CrustaceanDispatch* dispatch) {
	Promise<int64_t> request;
	dispatch->queue->getAverageShardBytes.send(request);
	return toOperation(request.getFuture());
}

CrustaceanOperation* crustacean_dispatch_hottest(CrustaceanDispatch* dispatch,
                                                 CrustaceanShardSpans shards,
                                                 int32_t count,
                                                 double most,
                                                 double least) {
	std::vector<KeyRange> keys;
	for (size_t i = 0; i < shards.count; i++) {
		keys.push_back(KeyRange(toRef(shards.first[i])));
	}
	return toOperation(
	    brokenPromiseToNever(dispatch->queue->getTopKMetrics.getReply(GetTopKMetricsRequest(keys, count, most, least))));
}
CrustaceanExtremes crustacean_hottest_take(GetTopKMetricsReply* reply,
                                           void* context,
                                           void (*visit)(void* context, CrustaceanSpan, CrustaceanMetrics)) {
	for (const auto& shard : reply->shardMetrics) {
		visit(context, toCrustacean(shard.range), toCrustacean(shard.metrics));
	}
	CrustaceanExtremes extremes = { reply->minReadLoad, reply->maxReadLoad };
	delete reply;
	return extremes;
}

CrustaceanOperation* crustacean_dispatch_processors(CrustaceanDispatch* dispatch) {
	return toOperation(dispatch->queue->txnProcessor->getHealthMetrics(true));
}
void crustacean_processors_take(HealthMetrics* metrics,
                                void* context,
                                void (*visit)(void* context, CrustaceanId server, double usage)) {
	for (const auto& [server, stats] : metrics->storageStats) {
		visit(context, toCrustacean(server), stats.cpuUsage);
	}
	delete metrics;
}
CrustaceanOperation* crustacean_dispatch_suspended_balancing(CrustaceanDispatch* dispatch) {
	return toOperation(dispatch->queue->txnProcessor->readRebalanceDDIgnoreKey());
}

CrustaceanTransferring crustacean_dispatch_move_keys(CrustaceanDispatch* dispatch,
                                                     const CrustaceanTransfer* transfer) {
	DDQueue* queue = dispatch->queue;
	Promise<Void> copied;
	MoveKeysParams params;
	params.dataMoveId = toUid(transfer->mover);
	if (SERVER_KNOBS->SHARD_ENCODE_LOCATION_METADATA) {
		params.ranges = std::vector<KeyRange>{ KeyRange(toRef(transfer->keys)) };
	} else {
		params.keys = KeyRange(toRef(transfer->keys));
	}
	params.destinationTeam = toVector(transfer->destinations);
	params.healthyDestinations = toVector(transfer->healthy);
	params.lock = queue->lock;
	params.dataMovementComplete = copied;
	params.startMoveKeysParallelismLock = &queue->startMoveKeysParallelismLock;
	params.finishMoveKeysParallelismLock = &queue->finishMoveKeysParallelismLock;
	params.hasRemote = queue->teamCollections.size() > 1;
	params.relocationIntervalId = toUid(transfer->trace);
	params.ddEnabledState = dispatch->ddEnabledState;
	params.cancelConflictingDataMoves = CancelConflictingDataMoves::False;
	return { toOperation(queue->txnProcessor->moveKeys(params)), toOperation(holdWhile(copied, copied.getFuture())) };
}
CrustaceanOperation* crustacean_dispatch_clean_up(CrustaceanDispatch* dispatch,
                                                  CrustaceanId mover,
                                                  CrustaceanSpan keys) {
	DDQueue* queue = dispatch->queue;
	ASSERT(!queue->txnProcessor->isMocked());
	return toOperation(cleanUpDataMove(queue->cx,
	                                   toUid(mover),
	                                   queue->lock,
	                                   &queue->cleanUpDataMoveParallelismLock,
	                                   KeyRange(toRef(keys)),
	                                   dispatch->ddEnabledState,
	                                   queue->addBackgroundCleanUpDataMoveActor));
}
CrustaceanOperation* crustacean_dispatch_cleaning(CrustaceanDispatch* dispatch) {
	return toOperation(actorCollection(dispatch->queue->addBackgroundCleanUpDataMoveActor.getFuture()));
}

void crustacean_dispatch_shards_of(CrustaceanDispatch* dispatch, CrustaceanMoveTeam team, CrustaceanSpanVisitor visitor) {
	ShardsAffectedByTeamFailure::Team owner(toVector(team.servers), team.primary);
	for (const KeyRange& shard : dispatch->queue->shardsAffectedByTeamFailure->getShardsFor(owner)) {
		visitor.visit(visitor.context, toCrustacean(shard));
	}
}
void crustacean_dispatch_reassign(CrustaceanDispatch* dispatch, CrustaceanSpan keys, CrustaceanTeams teams) {
	dispatch->queue->shardsAffectedByTeamFailure->moveShard(toRef(keys), fromCrustacean(teams));
}
void crustacean_dispatch_settle(CrustaceanDispatch* dispatch, CrustaceanSpan keys) {
	dispatch->queue->shardsAffectedByTeamFailure->finishMove(toRef(keys));
}

uint64_t crustacean_dispatch_new_physical_shard(CrustaceanDispatch* dispatch, uint64_t debug) {
	return dispatch->queue->physicalShardCollection->generateNewPhysicalShardID(debug);
}
int32_t crustacean_dispatch_has_physical_shard(CrustaceanDispatch* dispatch, uint64_t shard) {
	return dispatch->queue->physicalShardCollection->physicalShardExists(shard);
}
uint64_t crustacean_dispatch_reusable_physical_shard(CrustaceanDispatch* dispatch,
                                                     CrustaceanMoveTeam team,
                                                     const CrustaceanMetrics* metrics,
                                                     CrustaceanShardIds excluded,
                                                     uint64_t debug) {
	return dispatch->queue->physicalShardCollection
	    ->trySelectAvailablePhysicalShardFor(
	        ShardsAffectedByTeamFailure::Team(toVector(team.servers), team.primary),
	        fromCrustacean(*metrics),
	        std::unordered_set<uint64_t>(excluded.first, excluded.first + excluded.count),
	        debug)
	    .orDefault(0);
}
CrustaceanCounterpart crustacean_dispatch_counterpart(CrustaceanDispatch* dispatch,
                                                      uint64_t shard,
                                                      const CrustaceanMetrics* metrics,
                                                      uint64_t debug,
                                                      void* context,
                                                      void (*visit)(void* context, CrustaceanMoveIds servers)) {
	auto [team, available] = dispatch->queue->physicalShardCollection->tryGetAvailableRemoteTeamWith(
	    shard, fromCrustacean(*metrics), debug);
	if (team.present()) {
		visit(context, toCrustacean(team.get().servers));
	}
	return { available, team.present() };
}
void crustacean_dispatch_place_in_physical_shard(CrustaceanDispatch* dispatch,
                                                 CrustaceanSpan keys,
                                                 int32_t restored,
                                                 CrustaceanTeams teams,
                                                 uint64_t shard,
                                                 const CrustaceanMetrics* metrics,
                                                 uint64_t debug) {
	dispatch->queue->physicalShardCollection->updatePhysicalShardCollection(
	    KeyRange(toRef(keys)), restored, fromCrustacean(teams), shard, fromCrustacean(*metrics), debug);
}

void crustacean_party_retain(IDataDistributionTeam* party) {
	party->addref();
}
void crustacean_party_release(IDataDistributionTeam* party) {
	party->delref();
}
CrustaceanMoveIds crustacean_party_servers(IDataDistributionTeam* party) {
	return toCrustacean(party->getServerIDs());
}
int32_t crustacean_party_healthy(IDataDistributionTeam* party) {
	return party->isHealthy();
}
double crustacean_party_space_ratio(IDataDistributionTeam* party) {
	return party->getMinAvailableSpaceRatio(true);
}
void crustacean_party_add_data(IDataDistributionTeam* party, int64_t bytes) {
	party->addDataInFlightToTeam(bytes);
}
void crustacean_party_add_reads(IDataDistributionTeam* party, int64_t load) {
	party->addReadInFlightToTeam(load);
}
int64_t crustacean_party_load_bytes(IDataDistributionTeam* party, int32_t inFlight) {
	return party->getLoadBytes(inFlight != 0);
}
double crustacean_party_read_load(IDataDistributionTeam* party, int32_t inFlight) {
	return party->getReadLoad(inFlight != 0);
}
CrustaceanOperation* crustacean_party_refresh(IDataDistributionTeam* party) {
	return toOperation(party->updateStorageMetrics());
}
Standalone<StringRef>* crustacean_party_description(IDataDistributionTeam* party) {
	return new Standalone<StringRef>(party->getDesc());
}

void crustacean_inquiry_answer(Promise<int>* inquiry, int64_t count) {
	inquiry->send(count);
}
void crustacean_inquiry_close(Promise<int>* inquiry) {
	delete inquiry;
}
}
