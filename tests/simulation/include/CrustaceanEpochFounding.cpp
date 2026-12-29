#include "CrustaceanAttempt.h"
#include "CrustaceanRecovery.h"
#include "fdbrpc/simulator.h"
#include "fdbserver/TagPartitionedLogSystem.actor.h"
#include "fdbserver/WaitFailure.h"
#include "flow/genericactors.actor.h"

using System = TagPartitionedLogSystem;
using CrustaceanEpochLog = Reference<AsyncVar<OptionalInterface<TLogInterface>>>;

struct CrustaceanEpochOrder {
	size_t logs;
	int32_t desiredRouters, severalRegions, backupWorkers, satellites;
};
struct CrustaceanEpochBlueprint {
	size_t routerTags, logSets;
	CrustaceanItems<int8_t> sharing;
};
struct CrustaceanEpochHorizon {
	Version start, epochEnd;
	int32_t oldRouterTags;
	int8_t locality;
};
struct CrustaceanEpochWorkforce {
	size_t logs, routers;
};
struct CrustaceanEpochBridgehead {
	Version start, localStart;
	int32_t routerTags;
};

namespace {

constexpr int64_t NO_LOCK = -1;

template <class T>
Future<T> reached(const Future<ErrorOr<T>>& reply) {
	return transformErrors(throwErrorOr(reply), cluster_recovery_failed());
}

template <class Service, class Request>
auto call(const Service& service, const Request& request) {
	return reached(service.getReplyUnlessFailedFor(
	    request, SERVER_KNOBS->TLOG_TIMEOUT, SERVER_KNOBS->MASTER_FAILURE_SLOPE_DURING_RECOVERY));
}

CrustaceanEpochLog present(const Future<TLogInterface>& recruit) {
	return makeReference<AsyncVar<OptionalInterface<TLogInterface>>>(OptionalInterface<TLogInterface>(recruit.get()));
}

std::vector<LocalityData> localitiesOf(const std::vector<WorkerInterface>& workers) {
	std::vector<LocalityData> localities;
	for (const auto& worker : workers) {
		localities.push_back(worker.locality);
	}
	return localities;
}

CrustaceanLocked durableOf(const UID& id, const LogLockInfo& lock) {
	const auto versions = System::getDurableVersion(id, lock);
	return versions.present() ? CrustaceanLocked{ std::get<1>(versions.get()), std::get<0>(versions.get()) }
	                          : CrustaceanLocked{ invalidVersion, invalidVersion };
}

void startAfter(LogSet& logs, const LogLockInfo& lock, Version knownCommitted) {
	logs.startVersion = std::min(std::min(knownCommitted + 1, lock.epochEnd), logs.startVersion);
}

void finishRecovery(const LogSet& logs, std::vector<Future<Void>>& finished, std::vector<CrustaceanEpochLog>& tracked) {
	for (const auto& log : logs.logServers) {
		finished.push_back(call(log->get().interf().recoveryFinished, TLogRecoveryFinishedRequest()));
		tracked.push_back(log);
	}
}

struct Commission {
	const DatabaseConfiguration& configuration;
	const System& next;
	const System& old;
	const LogSystemConfig& former;
	LogEpoch recoveryCount;
	Version recoveryTransactionVersion;
	const std::vector<Version>& points;

	void write(InitializeTLogRequest& request) const {
		request.recruitmentID = next.recruitmentID;
		request.logVersion = configuration.tLogVersion;
		request.storeType = configuration.tLogDataStoreType;
		request.spillType = configuration.tLogSpillType;
		request.recoverFrom = former;
		request.recoverAt = old.recoverAt.get();
		request.knownCommittedVersion = old.knownCommittedVersion;
		request.epoch = recoveryCount;
		request.txsTags = next.txsTags;
		request.recoveryTransactionVersion = recoveryTransactionVersion;
		request.oldGenerationRecoverAtVersions = points;
	}
};

} // namespace

struct CrustaceanEpochDepot {
	const std::vector<Reference<LogSet>>& setsOf(const CrustaceanStage& stage) const {
		return stage.generation ? system->oldLogData[stage.generation - 1].tLogs : system->tLogs;
	}

	int routerTagsOf(const CrustaceanStage& stage) const {
		return stage.generation ? system->oldLogData[stage.generation - 1].logRouterTags : system->logRouterTags;
	}

	void prepare(const CrustaceanStage& stage) const {
		auto& sets = stage.generation ? system->oldLogData[stage.generation - 1].tLogs : system->tLogs;
		bool found = false;
		for (const auto& set : sets) {
			found = found || set->locality == locality;
			set->logRouters.clear();
		}
		if (!found) {
			TraceEvent("RecruitingOldLogRoutersAddingLocality")
			    .detail("Locality", locality)
			    .detail("LastStart", stage.start);
			auto added = makeReference<LogSet>();
			added->locality = locality;
			added->startVersion = stage.start;
			added->isLocal = stage.generation > 0;
			sets.push_back(added);
		}
	}

	void recruit() {
		for (const auto& stage : CrustaceanStage::all(*system, start, recruiter)) {
			prepare(stage);
			for (const auto& set : setsOf(stage)) {
				for (int tag = 0; set->locality == locality && tag < routerTagsOf(stage); tag++) {
					InitializeLogRouterRequest request;
					request.recoveryCount = recoveryCount;
					request.routerTag = Tag(tagLocalityLogRouter, tag);
					request.startVersion = stage.start;
					request.tLogLocalities = localities;
					request.tLogPolicy = policy;
					request.locality = locality;
					recruits.push_back(call(workers[recruits.size() % workers.size()].logRouter, request));
				}
			}
		}
	}

	void seat() {
		size_t next = 0;
		for (const auto& stage : CrustaceanStage::all(*system, start, recruiter)) {
			for (const auto& set : setsOf(stage)) {
				for (int tag = 0; set->locality == locality && tag < routerTagsOf(stage); tag++) {
					set->logRouters.push_back(present(recruits[next]));
					if (recruiter == CrustaceanRecruiter::Primary) {
						losses.push_back(waitFailureClient(recruits[next].get().waitFailure,
						                                   SERVER_KNOBS->TLOG_TIMEOUT,
						                                   -SERVER_KNOBS->TLOG_TIMEOUT /
						                                       SERVER_KNOBS->SECONDS_BEFORE_NO_FAILURE_DELAY,
						                                   true));
					}
					next++;
				}
			}
		}
	}

	System* system;
	std::vector<WorkerInterface> workers;
	LogEpoch recoveryCount;
	int8_t locality;
	Version start;
	std::vector<LocalityData> localities;
	Reference<IReplicationPolicy> policy;
	CrustaceanRecruiter recruiter;
	std::vector<Future<TLogInterface>> recruits{};
	std::vector<Future<Void>> losses{};
};

struct CrustaceanEpochCradle {
	LogSet& primarySet() const { return *next->tLogs[0]; }
	LogSet& satelliteSet() const { return *next->tLogs[1]; }

	bool wantsSatellites() const { return region.satelliteTLogReplicationFactor > 0 && configuration.usableRegions > 1; }

	void create() {
		next = makeReference<System>(old->getDebugID(), old->locality, recoveryCount);
		next->logSystemType = LogSystemType::tagPartitioned;
		next->recoveredAt = old->recoverAt;
		next->repopulateRegionAntiQuorum = configuration.repopulateRegionAntiQuorum;
		next->recruitmentID = deterministicRandom()->randomUniqueID();
		next->txsTags = configuration.tLogVersion >= TLogVersion::V4 ? recruits.tLogs.size() : 0;
		old->recruitmentID = next->recruitmentID;
		region = configuration.getRegion(recruits.dcId);
	}

	void layOutPrimary() const {
		next->tLogs.push_back(makeReference<LogSet>());
		LogSet& logs = primarySet();
		logs.tLogVersion = configuration.tLogVersion;
		logs.tLogWriteAntiQuorum = configuration.tLogWriteAntiQuorum;
		logs.tLogReplicationFactor = configuration.tLogReplicationFactor;
		logs.tLogPolicy = configuration.tLogPolicy;
		logs.isLocal = true;
		logs.locality = primaryLocality;
	}

	void layOutSatellites() const {
		next->tLogs.push_back(makeReference<LogSet>());
		LogSet& logs = satelliteSet();
		const bool fallback = recruits.satelliteFallback;
		logs.tLogWriteAntiQuorum =
		    fallback ? region.satelliteTLogWriteAntiQuorumFallback : region.satelliteTLogWriteAntiQuorum;
		logs.tLogReplicationFactor =
		    fallback ? region.satelliteTLogReplicationFactorFallback : region.satelliteTLogReplicationFactor;
		logs.tLogPolicy = fallback ? region.satelliteTLogPolicyFallback : region.satelliteTLogPolicy;
		logs.isLocal = true;
		logs.locality = tagLocalitySatellite;
		logs.tLogVersion = configuration.tLogVersion;
		logs.startVersion = old->knownCommittedVersion + 1;
		logs.tLogLocalities = localitiesOf(recruits.satelliteTLogs);
		filterLocalityDataForPolicy(logs.tLogPolicy, &logs.tLogLocalities);
		logs.logServers.resize(recruits.satelliteTLogs.size());
		logs.updateLocalitySet(logs.tLogLocalities);
		int inheritedTags = old->txsTags;
		for (const auto& generation : old->oldLogData) {
			inheritedTags = std::max<int>(inheritedTags, generation.txsTags);
		}
		logs.populateSatelliteTagLocations(next->logRouterTags, old->logRouterTags, next->txsTags, inheritedTags);
	}

	void inheritGenerations() const {
		if (old->tLogs.size()) {
			next->oldLogData.emplace_back();
			OldLogData& latest = next->oldLogData[0];
			latest.tLogs = old->tLogs;
			latest.epochBegin = old->tLogs[0]->startVersion;
			latest.epochEnd = old->knownCommittedVersion + 1;
			latest.recoverAt = old->recoverAt.get();
			latest.logRouterTags = old->logRouterTags;
			latest.txsTags = old->txsTags;
			latest.pseudoLocalities = old->pseudoLocalities;
			latest.epoch = old->epoch;
		}
		next->oldLogData.insert(next->oldLogData.end(), old->oldLogData.begin(), old->oldLogData.end());
	}

	void layOut(const CrustaceanEpochBlueprint& blueprint) const {
		next->expectedLogSets = blueprint.logSets;
		next->logRouterTags = blueprint.routerTags;
		std::for_each(blueprint.sharing.first, blueprint.sharing.first + blueprint.sharing.count, [&](int8_t locality) {
			next->addPseudoLocality(locality);
		});
		layOutPrimary();
		if (wantsSatellites()) {
			layOutSatellites();
		}
		inheritGenerations();
		primarySet().startVersion = old->knownCommittedVersion + 1;
		next->backupStartVersion = old->knownCommittedVersion + 1;
	}

	int64_t staleLock() const {
		const auto& locks = old->lockResults;
		const auto lock = std::find_if(
		    locks.begin(), locks.end(), [&](const LogLockInfo& lock) { return lock.logSet->locality == primaryLocality; });
		return lock == locks.end() || (lock->isCurrent && lock->logSet->isLocal) ? NO_LOCK : lock - locks.begin();
	}

	void recruitOldRouters() {
		oldRouters = System::recruitOldLogRouters(old.getPtr(),
		                                          recruits.oldLogRouters,
		                                          recoveryCount,
		                                          primaryLocality,
		                                          primarySet().startVersion,
		                                          localitiesOf(recruits.tLogs),
		                                          primarySet().tLogPolicy,
		                                          false);
	}

	void noteUnreachableRegion() const {
		if (old->knownCommittedVersion - primarySet().startVersion > SERVER_KNOBS->MAX_RECOVERY_VERSIONS) {
			for (const auto& lock : old->lockResults) {
				if (lock.logSet->locality == remoteLocality && System::getDurableVersion(next->dbgid, lock).present()) {
					recruitmentStalled->set(true);
				}
			}
		}
	}

	void choosePrimaryTags() {
		former = old->getLogSystemConfig();
		LogSet& logs = primarySet();
		requests.resize(recruits.tLogs.size());
		logs.tLogLocalities.resize(recruits.tLogs.size());
		logs.logServers.resize(recruits.tLogs.size());
		logs.updateLocalitySet(localitiesOf(recruits.tLogs));
		const CrustaceanSuccession succession(*old, *next, allTags, primaryLocality);
		succession.bequeath(CrustaceanHeir::Primary, logs, requests);
		primaryTags = succession.stored(CrustaceanHeir::Primary);
	}

	Commission commission(const std::vector<Version>& points) const {
		return { configuration, *next, *old, former, recoveryCount, recoveryTransactionVersion, points };
	}

	void recruitPrimary(const std::vector<Version>& points) {
		for (size_t log = 0; log < requests.size(); log++) {
			InitializeTLogRequest& request = requests[log];
			commission(points).write(request);
			request.locality = primaryLocality;
			request.remoteTag = Tag(tagLocalityRemoteLog, log);
			request.isPrimary = true;
			request.allTags = primaryTags;
			request.startVersion = primarySet().startVersion;
			request.logRouterTags = next->logRouterTags;
		}
		for (size_t log = 0; log < requests.size(); log++) {
			TraceEvent("PrimaryTLogReplies", next->getDebugID()).detail("WorkerID", recruits.tLogs[log].id());
			primaries.push_back(call(recruits.tLogs[log].tLog, requests[log]));
		}
		requests = std::vector<InitializeTLogRequest>();
	}

	void recruitSatellites(const std::vector<Version>& points) {
		std::vector<InitializeTLogRequest> requests(recruits.satelliteTLogs.size());
		const CrustaceanSuccession succession(*old, *next, {}, tagLocalitySatellite);
		succession.bequeath(CrustaceanHeir::Satellite, satelliteSet(), requests);
		const std::vector<Tag> tags = succession.stored(CrustaceanHeir::Satellite);
		for (auto& request : requests) {
			commission(points).write(request);
			request.locality = tagLocalitySatellite;
			request.remoteTag = Tag();
			request.isPrimary = true;
			request.allTags = tags;
			request.startVersion = old->knownCommittedVersion + 1;
			request.logRouterTags = next->logRouterTags;
		}
		for (size_t log = 0; log < requests.size(); log++) {
			TraceEvent("PrimarySatelliteTLogReplies", next->getDebugID())
			    .detail("WorkerID", recruits.satelliteTLogs[log].id());
			satellites.push_back(call(recruits.satelliteTLogs[log].tLog, requests[log]));
		}
	}

	void seatSatellites() {
		for (size_t log = 0; log < satellites.size(); log++) {
			satelliteSet().logServers[log] = present(satellites[log]);
		}
		finishRecovery(satelliteSet(), finished, tracked);
	}

	void seatPrimary() const {
		LogSet& logs = primarySet();
		for (size_t log = 0; log < primaries.size(); log++) {
			logs.logServers[log] = present(primaries[log]);
			logs.tLogLocalities[log] = recruits.tLogs[log].locality;
		}
		filterLocalityDataForPolicy(logs.tLogPolicy, &logs.tLogLocalities);
	}

	void trackPrimary() {
		finishRecovery(primarySet(), finished, tracked);
		next->trackTLogRecovery = System::trackTLogRecoveryActor(tracked, next->recoveredVersion);
		next->recoveryComplete = waitForAll(finished);
	}

	bool foundRemote(const std::vector<Version>& points) const {
		next->hasRemoteServers = true;
		next->remoteRecovery = System::newRemoteEpoch(next.getPtr(),
		                                              old,
		                                              remoteWorkers,
		                                              configuration,
		                                              recoveryCount,
		                                              recoveryTransactionVersion,
		                                              remoteLocality,
		                                              allTags,
		                                              points);
		return old->tLogs.size() > 0 && old->tLogs[0]->locality == tagLocalitySpecial;
	}

	void stayAlone() const {
		next->hasRemoteServers = false;
		next->remoteRecovery = next->recoveryComplete;
		next->remoteRecoveryComplete = next->recoveryComplete;
		next->remoteRecoveredVersion->set(MAX_VERSION);
	}

	Reference<System> old;
	RecruitFromConfigurationReply recruits;
	Future<RecruitRemoteFromConfigurationReply> remoteWorkers;
	DatabaseConfiguration configuration;
	LogEpoch recoveryCount;
	Version recoveryTransactionVersion;
	int8_t primaryLocality, remoteLocality;
	std::vector<Tag> allTags;
	Reference<AsyncVar<bool>> recruitmentStalled;
	Reference<System> next{};
	RegionInfo region{};
	Future<Void> oldRouters = Never();
	LogSystemConfig former{};
	std::vector<InitializeTLogRequest> requests{};
	std::vector<Tag> primaryTags{};
	std::vector<Future<TLogInterface>> primaries{};
	std::vector<Future<Void>> finished{};
	std::vector<CrustaceanEpochLog> tracked{};
	std::vector<Future<TLogInterface>> satellites{};
};

struct CrustaceanEpochOutpost {
	int64_t lock() const {
		const auto& locks = old->lockResults;
		const auto lock = std::find_if(
		    locks.begin(), locks.end(), [&](const LogLockInfo& lock) { return lock.logSet->locality == locality; });
		return lock == locks.end() ? NO_LOCK : lock - locks.begin();
	}

	void layOut() {
		logs = makeReference<LogSet>();
		logs->tLogReplicationFactor = configuration.getRemoteTLogReplicationFactor();
		logs->tLogVersion = configuration.tLogVersion;
		logs->tLogPolicy = configuration.getRemoteTLogPolicy();
		logs->isLocal = false;
		logs->locality = locality;
		logs->startVersion = old->knownCommittedVersion + 1;
	}

	void recruitRouters(const std::vector<LocalityData>& localities) {
		if (logs->startVersion < old->knownCommittedVersion + 1) {
			ASSERT(old->logRouterTags > 0);
			oldRouters = System::recruitOldLogRouters(next,
			                                          workers.logRouters,
			                                          recoveryCount,
			                                          locality,
			                                          logs->startVersion,
			                                          localities,
			                                          logs->tLogPolicy,
			                                          true);
		}
		const Version start = old->logRouterTags == 0 ? old->recoverAt.get() + 1
		                                              : std::max(next->tLogs[0]->startVersion, logs->startVersion);
		for (int tag = 0; tag < next->logRouterTags; tag++) {
			const WorkerInterface& worker = workers.logRouters[tag % workers.logRouters.size()];
			InitializeLogRouterRequest request;
			request.recoveryCount = recoveryCount;
			request.routerTag = Tag(tagLocalityLogRouter, tag);
			request.startVersion = start;
			request.tLogLocalities = localities;
			request.tLogPolicy = logs->tLogPolicy;
			request.locality = locality;
			TraceEvent("RemoteTLogRouterReplies", next->dbgid).detail("WorkerID", worker.id());
			routers.push_back(call(worker.logRouter, request));
		}
	}

	void recruitLogs(const std::vector<LocalityData>& localities) {
		const LogSystemConfig former = old->getLogSystemConfig();
		const auto& recruits = workers.remoteTLogs;
		logs->tLogLocalities.resize(recruits.size());
		logs->logServers.resize(recruits.size());
		logs->updateLocalitySet(localities);
		std::vector<InitializeTLogRequest> requests(recruits.size());
		const CrustaceanSuccession succession(*old, *next, allTags, locality);
		succession.bequeath(CrustaceanHeir::Remote, *logs, requests);
		const std::vector<Tag> tags = succession.stored(CrustaceanHeir::Remote);
		const Commission commission{ configuration, *next, *old, former, recoveryCount, recoveryTransactionVersion, points };
		for (size_t log = 0; log < requests.size(); log++) {
			InitializeTLogRequest& request = requests[log];
			commission.write(request);
			request.remoteTag = Tag(tagLocalityRemoteLog, log);
			request.locality = locality;
			request.isPrimary = false;
			request.allTags = tags;
			request.startVersion = logs->startVersion;
			request.logRouterTags = 0;
		}
		for (size_t log = 0; log < requests.size(); log++) {
			TraceEvent("RemoteTLogReplies", next->dbgid).detail("WorkerID", recruits[log].id());
			servers.push_back(call(recruits[log].tLog, requests[log]));
		}
	}

	void seat() {
		for (const auto& router : routers) {
			logs->logRouters.push_back(present(router));
		}
		for (size_t log = 0; log < servers.size(); log++) {
			logs->logServers[log] = present(servers[log]);
			logs->tLogLocalities[log] = workers.remoteTLogs[log].locality;
		}
		filterLocalityDataForPolicy(logs->tLogPolicy, &logs->tLogLocalities);
		std::vector<Future<Void>> finished;
		finishRecovery(*logs, finished, tracked);
		next->remoteRecoveryComplete = waitForAll(finished);
		next->remoteTrackTLogRecovery = System::trackTLogRecoveryActor(tracked, next->remoteRecoveredVersion);
		next->tLogs.push_back(logs);
	}

	System* next;
	Reference<System> old;
	Future<RecruitRemoteFromConfigurationReply> recruitment;
	DatabaseConfiguration configuration;
	LogEpoch recoveryCount;
	Version recoveryTransactionVersion;
	int8_t locality;
	std::vector<Tag> allTags;
	std::vector<Version> points;
	RecruitRemoteFromConfigurationReply workers{};
	Reference<LogSet> logs{};
	Future<Void> oldRouters = Void();
	std::vector<Future<TLogInterface>> routers{};
	std::vector<Future<TLogInterface>> servers{};
	std::vector<CrustaceanEpochLog> tracked{};
};

extern "C" {
uint64_t crustacean_epoch_found(CrustaceanEpochCradle*, uint64_t first, uint64_t second, CrustaceanCompletion);
uint64_t crustacean_epoch_found_remote(CrustaceanEpochOutpost*, CrustaceanCompletion);
uint64_t crustacean_epoch_route(CrustaceanEpochDepot*, int32_t remote, CrustaceanCompletion);

void crustacean_cradle_close(CrustaceanEpochCradle* cradle) {
	delete cradle;
}
void crustacean_cradle_create(CrustaceanEpochCradle* cradle) {
	cradle->create();
}
CrustaceanEpochOrder crustacean_cradle_order(CrustaceanEpochCradle* cradle) {
	const auto& configuration = cradle->configuration;
	return { cradle->recruits.tLogs.size(),
		     configuration.desiredLogRouterCount,
		     configuration.usableRegions > 1,
		     configuration.backupWorkerEnabled,
		     cradle->wantsSatellites() };
}
CrustaceanOutcome crustacean_cradle_lay_out(CrustaceanEpochCradle* cradle, CrustaceanEpochBlueprint blueprint) {
	return attempted([&] { cradle->layOut(blueprint); });
}
int64_t crustacean_cradle_stale_lock(CrustaceanEpochCradle* cradle) {
	return cradle->staleLock();
}
CrustaceanLocked crustacean_cradle_durable(CrustaceanEpochCradle* cradle, size_t lock) {
	return durableOf(cradle->next->dbgid, cradle->old->lockResults[lock]);
}
CrustaceanOperation* crustacean_cradle_durable_change(CrustaceanEpochCradle* cradle, size_t lock) {
	return toOperation(System::getDurableVersionChanged(cradle->old->lockResults[lock]));
}
void crustacean_cradle_start_after(CrustaceanEpochCradle* cradle, size_t lock, Version knownCommitted) {
	startAfter(cradle->primarySet(), cradle->old->lockResults[lock], knownCommitted);
}
CrustaceanOperation* crustacean_cradle_expect_stall(CrustaceanEpochCradle* cradle) {
	return toOperation(setAfter(cradle->recruitmentStalled, SERVER_KNOBS->MAX_RECOVERY_TIME, true));
}
CrustaceanEpochHorizon crustacean_cradle_horizon(CrustaceanEpochCradle* cradle) {
	return { cradle->primarySet().startVersion,
		     cradle->old->knownCommittedVersion + 1,
		     cradle->old->logRouterTags,
		     cradle->primaryLocality };
}
void crustacean_cradle_recruit_old_routers(CrustaceanEpochCradle* cradle) {
	cradle->recruitOldRouters();
}
void crustacean_cradle_note_unreachable_region(CrustaceanEpochCradle* cradle) {
	cradle->noteUnreachableRegion();
}
void crustacean_cradle_announce_change(CrustaceanEpochCradle* cradle) {
	cradle->old->logSystemConfigChanged.trigger();
}
void crustacean_cradle_recover_points(CrustaceanEpochCradle* cradle, CrustaceanCollector<Version> collect) {
	for (const auto& generation : cradle->next->oldLogData) {
		collect(generation.recoverAt);
	}
}
CrustaceanOutcome crustacean_cradle_choose_primary_tags(CrustaceanEpochCradle* cradle) {
	return attempted([&] { cradle->choosePrimaryTags(); });
}
void crustacean_cradle_recruit_primary(CrustaceanEpochCradle* cradle, CrustaceanItems<Version> points) {
	cradle->recruitPrimary(std::vector<Version>(points.first, points.first + points.count));
}
CrustaceanOutcome crustacean_cradle_recruit_satellites(CrustaceanEpochCradle* cradle, CrustaceanItems<Version> points) {
	return attempted(
	    [&] { cradle->recruitSatellites(std::vector<Version>(points.first, points.first + points.count)); });
}
CrustaceanOperation* crustacean_cradle_satellites(CrustaceanEpochCradle* cradle) {
	return toOperation(waitForAll(cradle->satellites) || cradle->oldRouters);
}
CrustaceanOutcome crustacean_cradle_seat_satellites(CrustaceanEpochCradle* cradle) {
	return attempted([&] { cradle->seatSatellites(); });
}
CrustaceanOperation* crustacean_cradle_primary(CrustaceanEpochCradle* cradle) {
	return toOperation(waitForAll(cradle->primaries) || cradle->oldRouters);
}
CrustaceanOutcome crustacean_cradle_seat_primary(CrustaceanEpochCradle* cradle) {
	return attempted([&] { cradle->seatPrimary(); });
}
int32_t crustacean_cradle_hurries() {
	return g_simulator->speedUpSimulation;
}
void crustacean_cradle_track_primary(CrustaceanEpochCradle* cradle) {
	cradle->trackPrimary();
}
int32_t crustacean_cradle_found_remote(CrustaceanEpochCradle* cradle, CrustaceanItems<Version> points) {
	return cradle->foundRemote(std::vector<Version>(points.first, points.first + points.count));
}
CrustaceanOperation* crustacean_cradle_remote_recovery(CrustaceanEpochCradle* cradle) {
	return toOperation(cradle->next->remoteRecovery);
}
void crustacean_cradle_stay_alone(CrustaceanEpochCradle* cradle) {
	cradle->stayAlone();
}
ILogSystem* crustacean_cradle_hand_over(CrustaceanEpochCradle* cradle) {
	return Reference<ILogSystem>(cradle->next).extractPtr();
}

void crustacean_outpost_close(CrustaceanEpochOutpost* outpost) {
	delete outpost;
}
CrustaceanOperation* crustacean_outpost_workers(CrustaceanEpochOutpost* outpost) {
	return toOperation(map(outpost->recruitment, [outpost](const RecruitRemoteFromConfigurationReply& workers) {
		outpost->workers = workers;
		return Void();
	}));
}
CrustaceanEpochWorkforce crustacean_outpost_workforce(CrustaceanEpochOutpost* outpost) {
	return { outpost->workers.remoteTLogs.size(), outpost->workers.logRouters.size() };
}
void crustacean_outpost_lay_out(CrustaceanEpochOutpost* outpost) {
	outpost->layOut();
}
int64_t crustacean_outpost_lock(CrustaceanEpochOutpost* outpost) {
	return outpost->lock();
}
CrustaceanLocked crustacean_outpost_durable(CrustaceanEpochOutpost* outpost, size_t lock) {
	return durableOf(outpost->next->dbgid, outpost->old->lockResults[lock]);
}
CrustaceanOperation* crustacean_outpost_durable_change(CrustaceanEpochOutpost* outpost, size_t lock) {
	return toOperation(System::getDurableVersionChanged(outpost->old->lockResults[lock]));
}
void crustacean_outpost_start_after(CrustaceanEpochOutpost* outpost, size_t lock, Version knownCommitted) {
	startAfter(*outpost->logs, outpost->old->lockResults[lock], knownCommitted);
}
CrustaceanOutcome crustacean_outpost_recruit(CrustaceanEpochOutpost* outpost) {
	return attempted([&] {
		const std::vector<LocalityData> localities = localitiesOf(outpost->workers.remoteTLogs);
		outpost->recruitRouters(localities);
		outpost->recruitLogs(localities);
	});
}
CrustaceanEpochBridgehead crustacean_outpost_bridgehead(CrustaceanEpochOutpost* outpost) {
	return { outpost->logs->startVersion, outpost->next->tLogs[0]->startVersion, outpost->next->logRouterTags };
}
CrustaceanOperation* crustacean_outpost_recruits(CrustaceanEpochOutpost* outpost) {
	return toOperation(waitForAll(outpost->servers) && waitForAll(outpost->routers) && outpost->oldRouters);
}
CrustaceanOutcome crustacean_outpost_seat(CrustaceanEpochOutpost* outpost) {
	return attempted([&] { outpost->seat(); });
}

void crustacean_depot_close(CrustaceanEpochDepot* depot) {
	delete depot;
}
int32_t crustacean_depot_routes(CrustaceanEpochDepot* depot) {
	return depot->system->logRouterTags != 0;
}
CrustaceanOutcome crustacean_depot_idle(CrustaceanEpochDepot* depot) {
	return attempted([&] {
		ASSERT_WE_THINK(false);
		depot->system->logSystemConfigChanged.trigger();
	});
}
void crustacean_depot_recruit(CrustaceanEpochDepot* depot) {
	depot->recruit();
}
CrustaceanOperation* crustacean_depot_recruits(CrustaceanEpochDepot* depot) {
	return toOperation(waitForAll(depot->recruits));
}
void crustacean_depot_seat(CrustaceanEpochDepot* depot) {
	depot->seat();
}
void crustacean_depot_announce_change(CrustaceanEpochDepot* depot) {
	depot->system->logSystemConfigChanged.trigger();
}
CrustaceanOperation* crustacean_depot_loss(CrustaceanEpochDepot* depot) {
	return toOperation(depot->losses.size() ? quorum(std::exchange(depot->losses, {}), 1) : Future<Void>(Never()));
}
}

Future<Reference<ILogSystem>> System::newEpoch(Reference<System> const& old,
                                               RecruitFromConfigurationReply const& recruits,
                                               Future<RecruitRemoteFromConfigurationReply> const& remoteWorkers,
                                               DatabaseConfiguration const& configuration,
                                               LogEpoch const& recoveryCount,
                                               Version const& recoveryTransactionVersion,
                                               int8_t const& primaryLocality,
                                               int8_t const& remoteLocality,
                                               std::vector<Tag> const& allTags,
                                               Reference<AsyncVar<bool>> const& recruitmentStalled) {
	const UID id = old->getDebugID();
	return CrustaceanActor<Reference<ILogSystem>>::run([&](CrustaceanCompletion completion) {
		const auto cradle = new CrustaceanEpochCradle{ old,
			                                           recruits,
			                                           remoteWorkers,
			                                           configuration,
			                                           recoveryCount,
			                                           recoveryTransactionVersion,
			                                           primaryLocality,
			                                           remoteLocality,
			                                           allTags,
			                                           recruitmentStalled };
		return crustacean_epoch_found(cradle, id.first(), id.second(), completion);
	});
}

Future<Void> System::newRemoteEpoch(System* const& next,
                                    Reference<System> const& old,
                                    Future<RecruitRemoteFromConfigurationReply> const& remoteWorkers,
                                    DatabaseConfiguration const& configuration,
                                    LogEpoch const& recoveryCount,
                                    Version const& recoveryTransactionVersion,
                                    int8_t const& locality,
                                    std::vector<Tag> const& allTags,
                                    std::vector<Version> const& points) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		const auto outpost = new CrustaceanEpochOutpost{ next,
			                                             old,
			                                             remoteWorkers,
			                                             configuration,
			                                             recoveryCount,
			                                             recoveryTransactionVersion,
			                                             locality,
			                                             allTags,
			                                             points };
		return crustacean_epoch_found_remote(outpost, completion);
	});
}

Future<Void> System::recruitOldLogRouters(System* const& system,
                                          std::vector<WorkerInterface> const& workers,
                                          LogEpoch const& recoveryCount,
                                          int8_t const& locality,
                                          Version const& start,
                                          std::vector<LocalityData> const& localities,
                                          Reference<IReplicationPolicy> const& policy,
                                          bool const& remote) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		const auto depot =
		    new CrustaceanEpochDepot{ system,
			                          workers,
			                          recoveryCount,
			                          locality,
			                          start,
			                          localities,
			                          policy,
			                          remote ? CrustaceanRecruiter::Remote : CrustaceanRecruiter::Primary };
		return crustacean_epoch_route(depot, remote, completion);
	});
}
