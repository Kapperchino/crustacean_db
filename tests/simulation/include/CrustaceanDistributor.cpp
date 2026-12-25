#include "CrustaceanDistributor.h"
#include "CrustaceanInventory.h"
#include "fdbclient/DataDistributionConfig.actor.h"
#include "fdbclient/ManagementAPI.actor.h"
#include "fdbserver/DDRelocationQueue.h"
#include "fdbserver/DDShardTracker.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/WorkerInterface.actor.h"
#include "flow/genericactors.actor.h"

struct CrustaceanChannels {
	PromiseStream<Promise<int64_t>> getAverageShardBytes;
	PromiseStream<RebalanceStorageQueueRequest> triggerStorageQueueRebalance;
	PromiseStream<Promise<int>> getUnhealthyRelocationCount;
	PromiseStream<GetMetricsRequest> getShardMetrics;
	PromiseStream<GetTopKMetricsRequest> getTopKShardMetrics;
	Reference<AsyncVar<bool>> processingUnhealthy = makeReference<AsyncVar<bool>>(false);
	Reference<AsyncVar<bool>> processingWiggle = makeReference<AsyncVar<bool>>(false);
};

struct CrustaceanMoveRealm {
	Reference<DataDistributor> self;
	Database cx;
	PromiseStream<GetMetricsListRequest> getShardMetricsList;
	CrustaceanChannels channels;
	Future<Void> onConfigChange;
	Future<Void> stillborn;
	std::vector<std::pair<KeyRange, std::shared_ptr<DataMove>>> relics;

	bool trackerCancelled = false;
	std::unique_ptr<KeyRangeMap<ShardTrackedData>> shards;
	Promise<UID> removeFailedServer;
	Reference<DDTeamCollection> primaryTeamCollection;
	Reference<DDTeamCollection> remoteTeamCollection;

	bool isRemote() const { return self->configuration.usableRegions > 1; }
};

struct CrustaceanRealmRules {
	int32_t encodedLocations;
	int32_t physicalShards;
	int32_t largeTeams;
	int32_t tenants;
	int32_t shardsOnLargeTeams;
};
struct CrustaceanScale {
	int32_t regions;
	int32_t teamSize;
};
struct CrustaceanBlueprint {
	int32_t layout;
	CrustaceanMoveKeys datacenters;
	CrustaceanKey description;
};
struct CrustaceanCustom {
	CrustaceanSpan keys;
	int32_t replicas;
	CrustaceanKey description;
};
struct CrustaceanCustoms {
	const CrustaceanCustom* first;
	size_t count;
};
struct CrustaceanMoveSurvey {
	int32_t mode;
	size_t homes;
	size_t moves;
	CrustaceanCustoms customs;
	CrustaceanMoveIds tombstones;
};
struct CrustaceanRelic {
	CrustaceanSpan keys;
	CrustaceanShardSpans covered;
	int32_t condition;
	CrustaceanSplit destinations;
	CrustaceanKey description;
};

extern "C" {
uint64_t crustacean_realm_reign(CrustaceanMoveRealm*, CrustaceanCompletion);
uint64_t crustacean_realm_resume_shards(CrustaceanMoveRealm*, int32_t spoken, CrustaceanCompletion);
}

namespace {

enum class Condition : int32_t { Vacant, Underway, Cancelled };

const std::set<int>& expectedErrors() {
	static const std::set<int> errors{ error_code_movekeys_conflict,
		                               error_code_broken_promise,
		                               error_code_data_move_cancelled,
		                               error_code_data_move_dest_team_not_found };
	return errors;
}

Condition conditionOf(const DataMove& move) {
	return move.isCancelled() ? Condition::Cancelled : move.valid ? Condition::Underway : Condition::Vacant;
}

RelocateShard recovery(const DataMove& move) {
	RelocateShard relocation(
	    move.meta.ranges.front(), DataMovementReason::RECOVER_MOVE, RelocateReason::OTHER);
	relocation.dataMoveId = move.meta.id;
	return relocation;
}


Future<Void> govern(CrustaceanMoveRealm* realm) {
	Reference<DataDistributor> self = realm->self;
	const DatabaseConfiguration& configuration = self->configuration;
	DDEnabledState* enabled = self->context->ddEnabledState.get();
	const bool remote = realm->isRemote();

	realm->channels = CrustaceanChannels();
	CrustaceanChannels& channels = realm->channels;

	std::vector<Future<Void>> actors;
	auto supervise = [&](Future<Void> actor, const char* name) {
		actors.push_back(reportErrorsExcept(actor, name, self->ddId, &expectedErrors()));
	};

	std::vector<TeamCollectionInterface> teams(remote ? 2 : 1);
	std::vector<Reference<AsyncVar<bool>>> zeroHealthyTeams;
	for (size_t i = 0; i < teams.size(); i++) {
		zeroHealthyTeams.push_back(makeReference<AsyncVar<bool>>(true));
	}
	auto anyZeroHealthyTeams = remote ? makeReference<AsyncVar<bool>>(true) : zeroHealthyTeams[0];
	actors.push_back(realm->onConfigChange);
	if (remote) {
		actors.push_back(anyTrue(zeroHealthyTeams, anyZeroHealthyTeams));
	}
	actors.push_back(self->txnProcessor->pollMoveKeysLock(self->lock, enabled));

	auto shardTracker = makeReference<DataDistributionTracker>(
	    DataDistributionTrackerInitParams{ .db = self->txnProcessor,
	                                       .distributorId = self->ddId,
	                                       .readyToStart = self->initialized,
	                                       .output = self->relocationProducer,
	                                       .shardsAffectedByTeamFailure = self->shardsAffectedByTeamFailure,
	                                       .physicalShardCollection = self->physicalShardCollection,
	                                       .anyZeroHealthyTeams = anyZeroHealthyTeams,
	                                       .shards = realm->shards.get(),
	                                       .trackerCancelled = &realm->trackerCancelled,
	                                       .ddTenantCache = self->ddTenantCache,
	                                       .usableRegions = configuration.usableRegions });
	supervise(DataDistributionTracker::run(shardTracker,
	                                       self->initData,
	                                       channels.getShardMetrics.getFuture(),
	                                       channels.getTopKShardMetrics.getFuture(),
	                                       realm->getShardMetricsList.getFuture(),
	                                       channels.getAverageShardBytes.getFuture(),
	                                       channels.triggerStorageQueueRebalance.getFuture()),
	          "DDTracker");

	auto ddQueue = makeReference<DDQueue>(
	    DDQueueInitParams{ .id = self->ddId,
	                       .lock = self->lock,
	                       .db = self->txnProcessor,
	                       .teamCollections = teams,
	                       .shardsAffectedByTeamFailure = self->shardsAffectedByTeamFailure,
	                       .physicalShardCollection = self->physicalShardCollection,
	                       .getAverageShardBytes = channels.getAverageShardBytes,
	                       .teamSize = int(teams.size()) * configuration.storageTeamSize,
	                       .singleRegionTeamSize = configuration.storageTeamSize,
	                       .relocationProducer = self->relocationProducer,
	                       .relocationConsumer = self->relocationConsumer.getFuture(),
	                       .getShardMetrics = channels.getShardMetrics,
	                       .getTopKMetrics = channels.getTopKShardMetrics });
	supervise(DDQueue::run(ddQueue,
	                       channels.processingUnhealthy,
	                       channels.processingWiggle,
	                       channels.getUnhealthyRelocationCount.getFuture(),
	                       enabled),
	          "DDQueue");

	if (self->ddTenantCache.present()) {
		supervise(self->ddTenantCache.get()->monitorTenantMap(), "DDTenantCacheMonitor");
	}
	if (self->ddTenantCache.present() && SERVER_KNOBS->STORAGE_QUOTA_ENABLED) {
		supervise(self->ddTenantCache.get()->monitorStorageQuota(), "StorageQuotaTracker");
		supervise(self->ddTenantCache.get()->monitorStorageUsage(), "StorageUsageTracker");
	}

	auto openTeams = [&](const std::vector<Optional<Key>>& included,
	                     const Optional<std::vector<Optional<Key>>>& others,
	                     Future<Void> readyToStart,
	                     Reference<AsyncVar<bool>> zeroHealthy,
	                     IsPrimary primary) {
		return makeReference<DDTeamCollection>(DDTeamCollectionInitParams{ self->txnProcessor,
		                                                                   self->ddId,
		                                                                   self->lock,
		                                                                   self->relocationProducer,
		                                                                   self->shardsAffectedByTeamFailure,
		                                                                   configuration,
		                                                                   included,
		                                                                   others,
		                                                                   readyToStart,
		                                                                   zeroHealthy,
		                                                                   primary,
		                                                                   channels.processingUnhealthy,
		                                                                   channels.processingWiggle,
		                                                                   channels.getShardMetrics,
		                                                                   realm->removeFailedServer,
		                                                                   channels.getUnhealthyRelocationCount,
		                                                                   channels.getAverageShardBytes,
		                                                                   channels.triggerStorageQueueRebalance });
	};
	realm->primaryTeamCollection = openTeams(self->primaryDcId,
	                                         remote ? self->remoteDcIds : std::vector<Optional<Key>>(),
	                                         self->initialized.getFuture(),
	                                         zeroHealthyTeams[0],
	                                         IsPrimary::True);
	std::vector<DDTeamCollection*> collections{ realm->primaryTeamCollection.getPtr() };
	auto recruitStorage = IAsyncListener<RequestStream<RecruitStorageRequest>>::create(
	    self->dbInfo, [](auto const& info) { return info.clusterInterface.recruitStorage; });
	if (remote) {
		realm->remoteTeamCollection = openTeams(self->remoteDcIds,
		                                        Optional<std::vector<Optional<Key>>>(),
		                                        self->initialized.getFuture() && remoteRecovered(self->dbInfo),
		                                        zeroHealthyTeams[1],
		                                        IsPrimary::False);
		collections.push_back(realm->remoteTeamCollection.getPtr());
		realm->remoteTeamCollection->teamCollections = collections;
		supervise(DDTeamCollection::run(
		              realm->remoteTeamCollection, self->initData, teams[1], recruitStorage, *enabled),
		          "DDTeamCollectionSecondary");
		actors.push_back(DDTeamCollection::printSnapshotTeamsInfo(realm->remoteTeamCollection));
	}
	realm->primaryTeamCollection->teamCollections = collections;
	self->teamCollection = realm->primaryTeamCollection.getPtr();
	supervise(
	    DDTeamCollection::run(realm->primaryTeamCollection, self->initData, teams[0], recruitStorage, *enabled),
	    "DDTeamCollectionPrimary");
	actors.push_back(DDTeamCollection::printSnapshotTeamsInfo(realm->primaryTeamCollection));
	actors.push_back(yieldPromiseStream(self->relocationProducer.getFuture(), self->relocationConsumer));
	if (SERVER_KNOBS->SHARD_ENCODE_LOCATION_METADATA && SERVER_KNOBS->ENABLE_DD_PHYSICAL_SHARD) {
		actors.push_back(monitorPhysicalShardStatus(self->physicalShardCollection));
	}
	Future<Void> government = waitForAll(actors);
	if (government.isReady()) {
		realm->stillborn = government;
	}
	return government;
}

} // namespace

extern "C" {

void crustacean_realm_close(CrustaceanMoveRealm* realm) {
	delete realm;
}
CrustaceanId crustacean_realm_id(CrustaceanMoveRealm* realm) {
	return toCrustacean(realm->self->ddId);
}
CrustaceanRealmRules crustacean_realm_rules() {
	return { SERVER_KNOBS->SHARD_ENCODE_LOCATION_METADATA,
		     SERVER_KNOBS->ENABLE_DD_PHYSICAL_SHARD,
		     ddLargeTeamEnabled(),
		     SERVER_KNOBS->DD_TENANT_AWARENESS_ENABLED || SERVER_KNOBS->STORAGE_QUOTA_ENABLED,
		     SERVER_KNOBS->DD_MAX_SHARDS_ON_LARGE_TEAMS };
}
CrustaceanScale crustacean_realm_scale(CrustaceanMoveRealm* realm) {
	return { realm->self->configuration.usableRegions, realm->self->configuration.storageTeamSize };
}
CrustaceanMover* crustacean_realm_mover(CrustaceanMoveRealm* realm) {
	return openMover(realm->cx, realm->self->ddId, realm->self->context->ddEnabledState.get());
}
DatabaseContext* crustacean_realm_open_database(CrustaceanMoveRealm* realm) {
	return openDBOnServer(realm->self->dbInfo, TaskPriority::DefaultEndpoint, LockAware::True).extractPtr();
}
void crustacean_realm_enlist(CrustaceanMoveRealm* realm, CrustaceanWork* work) {
	realm->self->addActor.send(
	    CrustaceanActor<Void>::run([&](CrustaceanCompletion c) { return crustacean_move_work_start(work, c); }));
}

void crustacean_realm_hold(CrustaceanMoveRealm* realm, CrustaceanLease lease) {
	realm->self->lock = toMoveKeysLock(lease);
	realm->self->audits->hold(realm->self->lock);
}
void crustacean_realm_resume_audits(CrustaceanMoveRealm* realm) {
	realm->self->audits->resumeOnce();
}
CrustaceanOperation* crustacean_realm_watch_configuration(CrustaceanMoveRealm* realm) {
	Promise<Version> watching;
	realm->onConfigChange =
	    map(DDConfiguration().trigger.onChange(SystemDBWriteLockedNow(realm->cx.getReference()), {}, watching),
	        [](Version v) {
		        CODE_PROBE(true, "DataDistribution change detected");
		        TraceEvent("DataDistributionConfigChanged").detail("ChangeVersion", v);
		        throw dd_config_changed();
		        return Void();
	        });
	return toOperation(success(watching.getFuture()));
}
CrustaceanOperation* crustacean_realm_load_configuration(CrustaceanMoveRealm* realm) {
	return toOperation(store(realm->self->configuration, realm->self->txnProcessor->getDatabaseConfiguration()));
}
void crustacean_realm_blueprint(CrustaceanMoveRealm* realm,
                                void* context,
                                void (*visit)(void* context, const CrustaceanBlueprint*)) {
	DataDistributor& self = *realm->self;
	const std::vector<RegionInfo>& regions = self.configuration.regions;
	std::vector<CrustaceanKey> datacenters;
	for (const auto& region : regions) {
		datacenters.push_back(toCrustacean(region.dcId));
	}
	self.primaryDcId.clear();
	self.remoteDcIds.clear();
	if (regions.size() > 0) {
		self.primaryDcId.push_back(regions[0].dcId);
	}
	if (regions.size() > 1) {
		self.remoteDcIds.push_back(regions[1].dcId);
	}
	std::string description = self.configuration.toString();
	CrustaceanBlueprint blueprint{ self.configuration.storageServerStoreType == KeyValueStoreType::SSD_SHARDED_ROCKSDB,
		                           { datacenters.data(), datacenters.size() },
		                           toCrustacean(StringRef(description)) };
	visit(context, &blueprint);
}
CrustaceanOperation* crustacean_realm_load_survey(CrustaceanMoveRealm* realm, CrustaceanMoveKeys remote) {
	std::vector<Optional<Key>> datacenters;
	for (size_t i = 0; i < remote.count; i++) {
		datacenters.push_back(Key(toRef(remote.first[i])));
	}
	Reference<DataDistributor> self = realm->self;
	return toOperation(store(self->initData,
	                         self->txnProcessor->getInitialDataDistribution(self->ddId,
	                                                                        self->lock,
	                                                                        datacenters,
	                                                                        self->context->ddEnabledState.get(),
	                                                                        SkipDDModeCheck::False)));
}
void crustacean_realm_survey(CrustaceanMoveRealm* realm,
                             void* context,
                             void (*visit)(void* context, const CrustaceanMoveSurvey*)) {
	InitialDataDistribution& found = *realm->self->initData;
	realm->relics.clear();
	for (auto range : found.dataMoveMap.ranges()) {
		realm->relics.emplace_back(KeyRange(range.range()), range.value());
	}
	std::vector<KeyRange> ranges;
	std::vector<std::string> descriptions;
	std::vector<int32_t> replicas;
	for (auto it : found.userRangeConfig->ranges()) {
		auto range = it->range();
		ranges.push_back(KeyRangeRef(range.begin, range.end));
		descriptions.push_back(Traceable<DDRangeConfig>::toString(it->value()));
		replicas.push_back(it->value().replicationFactor.orDefault(0));
	}
	std::vector<CrustaceanCustom> customs;
	for (size_t i = 0; i < ranges.size(); i++) {
		customs.push_back({ toCrustacean(ranges[i]), replicas[i], toCrustacean(StringRef(descriptions[i])) });
	}
	CrustaceanMoveSurvey survey{ found.mode,
		                     found.shards.size(),
		                     realm->relics.size(),
		                     { customs.data(), customs.size() },
		                     toCrustacean(found.toCleanDataMoveTombstone) };
	visit(context, &survey);
}
void crustacean_realm_home(CrustaceanMoveRealm* realm,
                           size_t index,
                           void* context,
                           void (*visit)(void* context, const CrustaceanHome*)) {
	const DDShardInfo& shard = realm->self->initData->shards[index];
	CrustaceanHome home{ toCrustacean(shard.key),
		                 { toCrustacean(shard.primarySrc), toCrustacean(shard.remoteSrc) },
		                 { toCrustacean(shard.primaryDest), toCrustacean(shard.remoteDest) },
		                 shard.hasDest,
		                 toCrustacean(shard.srcId),
		                 toCrustacean(shard.destId) };
	visit(context, &home);
}
void crustacean_realm_relic(CrustaceanMoveRealm* realm,
                            size_t index,
                            void* context,
                            void (*visit)(void* context, const CrustaceanRelic*)) {
	const auto& [keys, move] = realm->relics[index];
	std::vector<CrustaceanSpan> covered;
	for (const auto& range : move->meta.ranges) {
		covered.push_back(toCrustacean(range));
	}
	std::string description = move->meta.toString();
	CrustaceanRelic relic{ toCrustacean(keys),
		                   { covered.data(), covered.size() },
		                   int32_t(conditionOf(*move)),
		                   { toCrustacean(move->primaryDest), toCrustacean(move->remoteDest) },
		                   toCrustacean(StringRef(description)) };
	visit(context, &relic);
}

void crustacean_realm_renew(CrustaceanMoveRealm* realm) {
	realm->trackerCancelled = false;
	realm->self->initialized = Promise<Void>();
	realm->shards = std::make_unique<KeyRangeMap<ShardTrackedData>>();
	realm->removeFailedServer = Promise<UID>();
}
CrustaceanOperation* crustacean_realm_load_tenants(CrustaceanMoveRealm* realm) {
	realm->self->ddTenantCache = makeReference<TenantCache>(realm->cx, realm->self->ddId);
	return toOperation(realm->self->ddTenantCache.get()->build());
}
void crustacean_realm_found(CrustaceanMoveRealm* realm) {
	realm->self->shardsAffectedByTeamFailure = makeReference<ShardsAffectedByTeamFailure>();
	realm->self->physicalShardCollection = makeReference<PhysicalShardCollection>(realm->self->txnProcessor);
}
void crustacean_realm_found_physical(CrustaceanMoveRealm* realm,
                                     CrustaceanSpan keys,
                                     CrustaceanTeams teams,
                                     uint64_t shard) {
	realm->self->physicalShardCollection->initPhysicalShardCollection(toRef(keys), fromCrustacean(teams), shard, 0);
}
void crustacean_realm_define(CrustaceanMoveRealm* realm, CrustaceanSpan keys) {
	realm->self->shardsAffectedByTeamFailure->defineShard(toRef(keys));
}
void crustacean_realm_assign(CrustaceanMoveRealm* realm, CrustaceanSpan keys, CrustaceanTeams teams) {
	realm->self->shardsAffectedByTeamFailure->moveShard(toRef(keys), fromCrustacean(teams));
}
void crustacean_realm_track_again(CrustaceanMoveRealm* realm, CrustaceanSpan keys) {
	realm->self->shardsAffectedByTeamFailure->restartShardTracker.send(toRange(keys));
}
void crustacean_realm_relocate(CrustaceanMoveRealm* realm, CrustaceanSpan keys, int32_t motive, int32_t cause) {
	realm->self->relocationProducer.send(
	    RelocateShard(toRange(keys), DataMovementReason(motive), RelocateReason(cause)));
}
void crustacean_realm_abandon(CrustaceanMoveRealm* realm, size_t index) {
	RelocateShard relocation = recovery(*realm->relics[index].second);
	relocation.cancelled = true;
	realm->self->relocationProducer.send(relocation);
}
void crustacean_realm_restore(CrustaceanMoveRealm* realm, size_t index) {
	RelocateShard relocation = recovery(*realm->relics[index].second);
	relocation.dataMove = realm->relics[index].second;
	realm->self->relocationProducer.send(relocation);
}

CrustaceanOperation* crustacean_realm_govern(CrustaceanMoveRealm* realm) {
	try {
		return toOperation(govern(realm));
	} catch (Error& error) {
		return toOperation(Future<Void>(error));
	}
}

void crustacean_realm_withdraw_tracker(CrustaceanMoveRealm* realm) {
	realm->trackerCancelled = true;
}
CrustaceanId crustacean_realm_failed_server(CrustaceanMoveRealm* realm) {
	Future<UID> failed = realm->removeFailedServer.getFuture();
	return toCrustacean(failed.isReady() && !failed.isError() ? failed.get() : UID());
}
void crustacean_realm_heirs(CrustaceanMoveRealm* realm,
                            CrustaceanId failed,
                            void* context,
                            void (*visit)(void* context, CrustaceanId)) {
	std::vector<UID> heirs = realm->primaryTeamCollection->getRandomHealthyTeam(toId(failed));
	if (realm->isRemote()) {
		std::vector<UID> remote = realm->remoteTeamCollection->getRandomHealthyTeam(toId(failed));
		heirs.insert(heirs.end(), remote.begin(), remote.end());
	}
	for (const auto& heir : heirs) {
		visit(context, toCrustacean(heir));
	}
}
void crustacean_realm_release_government(CrustaceanMoveRealm* realm) {
	realm->stillborn = Future<Void>();
}
void crustacean_realm_dissolve_teams(CrustaceanMoveRealm* realm) {
	realm->self->teamCollection = nullptr;
	realm->primaryTeamCollection = Reference<DDTeamCollection>();
	realm->remoteTeamCollection = Reference<DDTeamCollection>();
}
void crustacean_realm_clear_shards(CrustaceanMoveRealm* realm) {
	realm->shards->clear();
}
CrustaceanOperation* crustacean_realm_clear_shards_slowly(CrustaceanMoveRealm* realm) {
	return toOperation(realm->shards->clearAsync());
}
}

DataDistributor::DataDistributor(Reference<AsyncVar<ServerDBInfo> const> const& db,
                                 UID id,
                                 Reference<DDSharedContext> context)
  : dbInfo(db), context(context), ddId(id) {
	for (const char* name : { "InitialDD", "MovingData", "TotalDataInFlight", "TotalDataInFlightRemote" }) {
		cachedEvents.push_back(makeReference<EventCacheHolder>(name));
	}
}

Future<Void> DataDistributor::resumeFromShards(Reference<DataDistributor> self, bool traceShard) {
	auto realm = new CrustaceanMoveRealm();
	realm->self = self;
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion c) { return crustacean_realm_resume_shards(realm, traceShard, c); });
}

Future<Void> dataDistribution(Reference<DataDistributor> self,
                              PromiseStream<GetMetricsListRequest> getShardMetricsList) {
	auto realm = new CrustaceanMoveRealm();
	realm->self = self;
	realm->cx = openDBOnServer(self->dbInfo, TaskPriority::DataDistributionLaunch, LockAware::True);
	realm->cx->locationCacheSize = SERVER_KNOBS->DD_LOCATION_CACHE_SIZE;
	realm->getShardMetricsList = getShardMetricsList;
	self->txnProcessor = Reference<IDDTxnProcessor>(new DDTxnProcessor(realm->cx));
	self->audits = std::make_unique<CrustaceanAudits>(self->ddId, self->txnProcessor, self->context, self->addActor);
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion c) { return crustacean_realm_reign(realm, c); });
}
