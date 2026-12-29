#pragma once
#include "CrustaceanChore.h"
#include "CrustaceanDistributor.h"
#include "CrustaceanRoster.h"
#include "CrustaceanSnapshots.h"

struct CrustaceanDistributorOffice;
struct CrustaceanExclusionDesk;
struct CrustaceanDistributorMetrics;

enum class CrustaceanDistributorCall : uint32_t {
	Failure,
	Halt,
	Metrics,
	Snapshot,
	Exclusion,
	WigglerState,
	Audit,
	TenantsOverQuota
};
enum class CrustaceanExclusionProgress : uint32_t { Begun, WithoutTeams, TooFewTeams, Finished };
struct CrustaceanWiggleCandidate {
	double created;
	int32_t isOutdated;
};
struct CrustaceanWigglePeriod {
	double start, finish;
};
struct CrustaceanWiggleProgress {
	CrustaceanWigglePeriod round, wiggle;
};
struct CrustaceanWiggleDemand {
	double now, leastAge;
	int32_t isNecessary;
};
struct CrustaceanSafety {
	CrustaceanOutcome outcome;
	int32_t isSafe;
};
struct CrustaceanSizeVisitor {
	void* context;
	void (*visit)(void* context, int64_t size);
};

extern "C" {
uint64_t crustacean_distributor_office_hold(CrustaceanDistributorOffice*, CrustaceanCompletion);
uint64_t crustacean_exclusion_desk_hold(CrustaceanExclusionDesk*, CrustaceanCompletion);
uint64_t crustacean_distributor_metrics_hold(CrustaceanDistributorMetrics*, CrustaceanCompletion);
void crustacean_distributor_expected_ends(void* context, void (*visit)(void* context, int32_t code));

CrustaceanWiggleLine* crustacean_wiggle_line_open();
void crustacean_wiggle_line_close(CrustaceanWiggleLine*);
int32_t crustacean_wiggle_line_is_empty(const CrustaceanWiggleLine*);
int32_t crustacean_wiggle_line_contains(const CrustaceanWiggleLine*, CrustaceanServer);
void crustacean_wiggle_line_add(CrustaceanWiggleLine*, CrustaceanServer, CrustaceanWiggleCandidate);
void crustacean_wiggle_line_update(CrustaceanWiggleLine*, CrustaceanServer, CrustaceanWiggleCandidate);
void crustacean_wiggle_line_remove(CrustaceanWiggleLine*, CrustaceanServer);
int32_t crustacean_wiggle_line_next(CrustaceanWiggleLine*, CrustaceanWiggleDemand, CrustaceanServer* next);
void crustacean_wiggle_progress_begin(CrustaceanWiggleProgress*, double now);
int32_t crustacean_wiggle_progress_finish(CrustaceanWiggleProgress*, double now, const CrustaceanWiggleLine*);
}

ShardSizeBounds ShardSizeBounds::shardSizeBoundsBeforeTrack() {
	const auto everywhere = [](int64_t rate) {
		return StorageMetrics{ .bytes = -1,
			                   .bytesWrittenPerKSecond = rate,
			                   .iosPerKSecond = rate,
			                   .bytesReadPerKSecond = rate,
			                   .opsReadPerKSecond = rate };
	};
	return ShardSizeBounds{ .max = everywhere(StorageMetrics::infinity),
		                    .min = everywhere(0),
		                    .permittedError = everywhere(StorageMetrics::infinity) };
}

static CrustaceanWiggleCandidate candidateOf(const StorageMetadataType& metadata) {
	return { metadata.createdTime, metadata.wrongConfiguredForWiggle };
}
static CrustaceanWiggleProgress progressOf(const StorageWiggleMetrics& metrics) {
	return { { metrics.last_round_start, metrics.last_round_finish },
		     { metrics.last_wiggle_start, metrics.last_wiggle_finish } };
}
static void adoptProgress(StorageWiggleMetrics& metrics, const CrustaceanWiggleProgress& progress) {
	metrics.last_round_start = progress.round.start;
	metrics.last_round_finish = progress.round.finish;
	metrics.last_wiggle_start = progress.wiggle.start;
	metrics.last_wiggle_finish = progress.wiggle.finish;
}

void CrustaceanWiggleLineRelease::operator()(CrustaceanWiggleLine* line) const {
	crustacean_wiggle_line_close(line);
}
StorageWiggler::StorageWiggler(DDTeamCollection* collection)
  : teamCollection(collection), stopWiggleSignal(true), line(crustacean_wiggle_line_open()) {}

Future<Void> StorageWiggler::onCheck() const {
	return delay(MIN_ON_CHECK_DELAY_SEC);
}
bool StorageWiggler::contains(const UID& serverId) const {
	return crustacean_wiggle_line_contains(line.get(), crustaceanServer(serverId));
}
bool StorageWiggler::empty() const {
	return crustacean_wiggle_line_is_empty(line.get());
}
void StorageWiggler::addServer(const UID& serverId, const StorageMetadataType& metadata) {
	crustacean_wiggle_line_add(line.get(), crustaceanServer(serverId), candidateOf(metadata));
}
void StorageWiggler::removeServer(const UID& serverId) {
	crustacean_wiggle_line_remove(line.get(), crustaceanServer(serverId));
}
void StorageWiggler::updateMetadata(const UID& serverId, const StorageMetadataType& metadata) {
	crustacean_wiggle_line_update(line.get(), crustaceanServer(serverId), candidateOf(metadata));
}
Optional<UID> StorageWiggler::getNextServerId(bool necessaryOnly) {
	CrustaceanServer next;
	const CrustaceanWiggleDemand demand{ now(),
		                                 double(SERVER_KNOBS->DD_STORAGE_WIGGLE_MIN_SS_AGE_SEC),
		                                 necessaryOnly };
	return crustacean_wiggle_line_next(line.get(), demand, &next) ? UID(next.high, next.low) : Optional<UID>();
}
Future<Void> StorageWiggler::resetStats() {
	metrics.reset();
	return runRYWTransaction(
	    teamCollection->dbContext(), [this](Reference<ReadYourWritesTransaction> transaction) -> Future<Void> {
		    return wiggleData.resetStorageWiggleMetrics(
		        transaction, PrimaryRegion(teamCollection->isPrimary()), metrics);
	    });
}
Future<Void> StorageWiggler::restoreStats() {
	return store(metrics,
	             wiggleData.storageWiggleMetrics(PrimaryRegion(teamCollection->isPrimary()))
	                 .getD(teamCollection->dbContext().getReference(), Snapshot::False, metrics));
}
static Future<Void> recordWiggle(StorageWiggler* wiggler) {
	return runRYWTransaction(
	    wiggler->teamCollection->dbContext(),
	    [wiggler](Reference<ReadYourWritesTransaction> transaction) -> Future<Void> {
		    return wiggler->wiggleData.updateStorageWiggleMetrics(
		        transaction, wiggler->metrics, PrimaryRegion(wiggler->teamCollection->isPrimary()));
	    });
}
Future<Void> StorageWiggler::startWiggle() {
	CrustaceanWiggleProgress progress = progressOf(metrics);
	crustacean_wiggle_progress_begin(&progress, StorageMetadataType::currentTime());
	adoptProgress(metrics, progress);
	return recordWiggle(this);
}
Future<Void> StorageWiggler::finishWiggle() {
	CrustaceanWiggleProgress progress = progressOf(metrics);
	const bool isRoundComplete =
	    crustacean_wiggle_progress_finish(&progress, StorageMetadataType::currentTime(), line.get());
	adoptProgress(metrics, progress);
	metrics.finished_wiggle += 1;
	metrics.smoothed_wiggle_duration.setTotal(progress.wiggle.finish - progress.wiggle.start);
	if (isRoundComplete) {
		metrics.finished_round += 1;
		metrics.smoothed_round_duration.setTotal(progress.round.finish - progress.round.start);
	}
	return recordWiggle(this);
}

Future<Void> remoteRecovered(Reference<AsyncVar<ServerDBInfo> const> const& db) {
	const auto isAwaited = [db]() {
		const RecoveryState state = db->get().recoveryState;
		const bool awaited = state < RecoveryState::ALL_LOGS_RECRUITED;
		if (awaited) {
			TraceEvent("DDTrackerStarting").detail("RecoveryState", (int)state);
		}
		return awaited;
	};
	TraceEvent("DDTrackerStarting").log();
	return isAwaited() ? crustaceanRounds([db]() { return db->onChange(); }, isAwaited) : Future<Void>(Void());
}

Future<Void> monitorPhysicalShardStatus(Reference<PhysicalShardCollection> const& shards) {
	const auto review = [shards]() {
		shards->cleanUpPhysicalShardCollection();
		shards->logPhysicalShardCollection();
		return true;
	};
	ASSERT(SERVER_KNOBS->SHARD_ENCODE_LOCATION_METADATA);
	ASSERT(SERVER_KNOBS->ENABLE_DD_PHYSICAL_SHARD);
	review();
	return crustaceanRounds([]() { return delay(SERVER_KNOBS->PHYSICAL_SHARD_METRICS_DELAY); }, review);
}

static std::set<int> const& expectedDistributorEnds() {
	static const std::set<int> codes = [] {
		std::set<int> collected;
		crustacean_distributor_expected_ends(&collected, [](void* codes, int32_t code) {
			static_cast<std::set<int>*>(codes)->insert(code);
		});
		return collected;
	}();
	return codes;
}

struct CrustaceanExclusionDesk : NonCopyable {
	CrustaceanExclusionDesk(const DistributorExclusionSafetyCheckRequest& request,
	                        Reference<DataDistributor> distributor,
	                        Database database)
	  : request(request), distributor(distributor), database(database) {}

	const DistributorExclusionSafetyCheckRequest request;
	const Reference<DataDistributor> distributor;
	const Database database;
	std::vector<StorageServerInterface> servers;
};

extern "C" {
void crustacean_exclusion_desk_drop(CrustaceanExclusionDesk* desk) {
	delete desk;
}
void crustacean_exclusion_desk_report(CrustaceanExclusionDesk* desk, CrustaceanExclusionProgress progress) {
	const char* event = progress == CrustaceanExclusionProgress::Begun ? "DDExclusionSafetyCheckBegin"
	                    : progress == CrustaceanExclusionProgress::WithoutTeams
	                        ? "DDExclusionSafetyCheckTeamCollectionInvalid"
	                    : progress == CrustaceanExclusionProgress::TooFewTeams
	                        ? "DDExclusionSafetyCheckNotEnoughTeams"
	                        : "DDExclusionSafetyCheckFinish";
	TraceEvent(event, desk->distributor->ddId).log();
}
CrustaceanOperation* crustacean_exclusion_desk_find_servers(CrustaceanExclusionDesk* desk) {
	return awaited(store(desk->servers, getStorageServers(desk->database)));
}
int64_t crustacean_exclusion_desk_teams(CrustaceanExclusionDesk* desk) {
	const DDTeamCollection* teams = desk->distributor->teamCollection;
	return teams ? int64_t(teams->teams.size()) : -1;
}
CrustaceanSafety crustacean_exclusion_desk_weigh(CrustaceanExclusionDesk* desk) {
	CrustaceanSafety safety{ {}, 0 };
	safety.outcome = attempted([&] {
		std::vector<UID> excluded;
		for (const AddressExclusion& exclusion : desk->request.exclusions) {
			for (const StorageServerInterface& server : desk->servers) {
				if (exclusion.excludes(server.address()) ||
				    (server.secondaryAddress().present() && exclusion.excludes(server.secondaryAddress().get()))) {
					excluded.push_back(server.id());
				}
			}
		}
		safety.isSafe = desk->distributor->teamCollection->exclusionSafetyCheck(excluded);
	});
	return safety;
}
void crustacean_exclusion_desk_answer(CrustaceanExclusionDesk* desk, uint32_t isSafe) {
	desk->request.reply.send(DistributorExclusionSafetyCheckReply(isSafe));
}
}

struct CrustaceanDistributorMetrics : NonCopyable {
	CrustaceanDistributorMetrics(const GetDataDistributorMetricsRequest& request,
	                      const PromiseStream<GetMetricsListRequest>& lists)
	  : request(request), lists(lists) {}

	const GetDataDistributorMetricsRequest request;
	PromiseStream<GetMetricsListRequest> lists;
	Standalone<VectorRef<DDMetricsRef>> found;
};

extern "C" {
void crustacean_distributor_metrics_drop(CrustaceanDistributorMetrics* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_distributor_metrics_ask(CrustaceanDistributorMetrics* desk) {
	return awaited(store(desk->found,
	                     brokenPromiseToNever(desk->lists.getReply(
	                         GetMetricsListRequest(desk->request.keys, desk->request.shardLimit)))));
}
int32_t crustacean_distributor_metrics_wants_middle(CrustaceanDistributorMetrics* desk) {
	return desk->request.midOnly;
}
void crustacean_distributor_metrics_sizes(CrustaceanDistributorMetrics* desk, CrustaceanSizeVisitor visitor) {
	for (const DDMetricsRef& metrics : desk->found) {
		visitor.visit(visitor.context, metrics.shardBytes);
	}
}
void crustacean_distributor_metrics_answer(CrustaceanDistributorMetrics* desk) {
	GetDataDistributorMetricsReply reply;
	reply.storageMetricsList = desk->found;
	desk->request.reply.send(reply);
}
void crustacean_distributor_metrics_answer_middle(CrustaceanDistributorMetrics* desk, int64_t size) {
	GetDataDistributorMetricsReply reply;
	reply.midShardSize = size;
	desk->request.reply.send(reply);
}
void crustacean_distributor_metrics_refuse(CrustaceanDistributorMetrics* desk, CrustaceanOutcome fault) {
	desk->request.reply.sendError(toError(fault));
}
}

struct CrustaceanDistributorOffice : NonCopyable {
	CrustaceanDistributorOffice(const DataDistributorInterface& interf, Reference<AsyncVar<ServerDBInfo> const> db)
	  : interf(interf), db(db) {
		self->addActor.send(actors.getResult());
		self->addActor.send(traceRole(Role::DATA_DISTRIBUTOR, interf.id()));
	}

	const DataDistributorInterface interf;
	const Reference<AsyncVar<ServerDBInfo> const> db;
	const Reference<DDSharedContext> context{ new DDSharedContext(interf.id()) };
	const Reference<DataDistributor> self{ new DataDistributor(db, interf.id(), context) };
	Future<Void> collection = actorCollection(self->addActor.getFuture());
	PromiseStream<GetMetricsListRequest> lists;
	Database database = openDBOnServer(db, TaskPriority::DefaultDelay, LockAware::True);
	ActorCollection actors{ false };
	CrustaceanSnapshots snapshots{ db, context->ddEnabledState.get() };
	Future<Void> distribution;

	Optional<HaltDataDistributorRequest> halt;
	Optional<GetDataDistributorMetricsRequest> metrics;
	Optional<DistributorSnapRequest> snapshot;
	Optional<DistributorExclusionSafetyCheckRequest> exclusion;
	Optional<GetStorageWigglerStateRequest> wigglerState;
	Optional<TriggerAuditRequest> audit;
	Optional<TenantsOverStorageQuotaRequest> tenants;
};

template <class Request>
static Request distributorTaken(Optional<Request>& slot) {
	return std::exchange(slot, Optional<Request>()).get();
}
template <class Request>
static CrustaceanOperation* distributorNext(const RequestStream<Request>& stream, Optional<Request>& slot) {
	return new CrustaceanIncoming<Request>(stream.getFuture(), slot);
}
static GetStorageWigglerStateReply wigglerStates(const DDTeamCollection* primary) {
	GetStorageWigglerStateReply reply;
	if (primary) {
		std::tie(reply.primary, reply.lastStateChangePrimary) = primary->getStorageWigglerState();
	}
	if (primary && primary->teamCollections.size() > 1) {
		std::tie(reply.remote, reply.lastStateChangeRemote) = primary->teamCollections[1]->getStorageWigglerState();
	}
	return reply;
}

extern "C" {
void crustacean_distributor_office_drop(CrustaceanDistributorOffice* office) {
	delete office;
}
CrustaceanOutcome crustacean_distributor_office_open(CrustaceanDistributorOffice* office) {
	return attempted([&] {
		const UID id = office->interf.id();
		TraceEvent("DataDistributorRunning", id);
		office->self->addActor.send(waitFailureServer(office->interf.waitFailure.getFuture()));
		office->self->addActor.send(cacheServerWatcher(&office->database));
		office->distribution = reportErrorsExcept(
		    dataDistribution(office->self, office->lists), "DataDistribution", id, &expectedDistributorEnds());
	});
}
CrustaceanOperation* crustacean_distributor_office_listen(CrustaceanDistributorOffice* office,
                                                          CrustaceanDistributorCall call) {
	const DataDistributorInterface& interf = office->interf;
	switch (call) {
	case CrustaceanDistributorCall::Failure:
		return awaited(office->distribution || office->collection);
	case CrustaceanDistributorCall::Halt:
		return distributorNext(interf.haltDataDistributor, office->halt);
	case CrustaceanDistributorCall::Metrics:
		return distributorNext(interf.dataDistributorMetrics, office->metrics);
	case CrustaceanDistributorCall::Snapshot:
		return distributorNext(interf.distributorSnapReq, office->snapshot);
	case CrustaceanDistributorCall::Exclusion:
		return distributorNext(interf.distributorExclCheckReq, office->exclusion);
	case CrustaceanDistributorCall::WigglerState:
		return distributorNext(interf.storageWigglerState, office->wigglerState);
	case CrustaceanDistributorCall::Audit:
		return distributorNext(interf.triggerAudit, office->audit);
	case CrustaceanDistributorCall::TenantsOverQuota:
		return distributorNext(interf.tenantsOverStorageQuota, office->tenants);
	}
	UNREACHABLE();
}
void crustacean_distributor_office_halt(CrustaceanDistributorOffice* office) {
	const HaltDataDistributorRequest request = distributorTaken(office->halt);
	request.reply.send(Void());
	TraceEvent("DataDistributorHalted", office->interf.id()).detail("ReqID", request.requesterID);
}
}

static void answerDistributor(CrustaceanDistributorOffice& office, CrustaceanDistributorCall call) {
	switch (call) {
	case CrustaceanDistributorCall::Failure:
	case CrustaceanDistributorCall::Halt:
		break;
	case CrustaceanDistributorCall::Metrics:
		office.actors.add(CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_distributor_metrics_hold(
			    new CrustaceanDistributorMetrics(distributorTaken(office.metrics), office.lists), completion);
		}));
		break;
	case CrustaceanDistributorCall::Snapshot:
		office.actors.add(office.snapshots.handle(distributorTaken(office.snapshot)));
		break;
	case CrustaceanDistributorCall::Exclusion:
		office.actors.add(CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_exclusion_desk_hold(
			    new CrustaceanExclusionDesk(distributorTaken(office.exclusion), office.self, office.database),
			    completion);
		}));
		break;
	case CrustaceanDistributorCall::WigglerState:
		distributorTaken(office.wigglerState).reply.send(wigglerStates(office.self->teamCollection));
		break;
	case CrustaceanDistributorCall::Audit:
		office.actors.add(office.self->audits->handle(distributorTaken(office.audit)));
		break;
	case CrustaceanDistributorCall::TenantsOverQuota: {
		TenantsOverStorageQuotaReply reply;
		if (office.self->ddTenantCache.present() && SERVER_KNOBS->STORAGE_QUOTA_ENABLED) {
			reply.tenants = office.self->ddTenantCache.get()->getTenantsOverQuota();
		}
		distributorTaken(office.tenants).reply.send(reply);
	}
	}
}

extern "C" {
CrustaceanOutcome crustacean_distributor_office_answer(CrustaceanDistributorOffice* office,
                                                       CrustaceanDistributorCall call) {
	return attempted([&] { answerDistributor(*office, call); });
}
void crustacean_distributor_office_report_death(CrustaceanDistributorOffice* office, CrustaceanOutcome fault) {
	TraceEvent("DataDistributorDied", office->interf.id()).errorUnsuppressed(toError(fault));
}
void crustacean_distributor_office_report_error(CrustaceanDistributorOffice* office, CrustaceanOutcome fault) {
	TraceEvent("DataDistributorError", office->interf.id()).errorUnsuppressed(toError(fault));
}
}

Future<Void> dataDistributor(DataDistributorInterface const& interf,
                             Reference<AsyncVar<ServerDBInfo> const> const& db) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_distributor_office_hold(new CrustaceanDistributorOffice(interf, db), completion);
	});
}
