#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanIncoming.h"

struct CrustaceanSharedLog;
struct CrustaceanIdleLog;
struct CrustaceanLogFollower;
struct CrustaceanLogRejoiner;
struct CrustaceanLogService;
struct CrustaceanLogRecovery;
struct CrustaceanLogTracking;
struct CrustaceanLogRecruit;
struct CrustaceanLogReception;
struct CrustaceanLogEncryption;

struct CrustaceanLogSighting {
	int32_t isOurs, isNext, isSame, acceptsCommits;
};
struct CrustaceanLogRoll {
	int32_t isPrimary, isListed, phase;
	uint64_t recruited, published;
};
struct CrustaceanLogInheritance {
	int32_t isPrimary, isSatellite, isStopped;
	size_t sourceRouters, wantedTags;
	Version unrecoveredBefore, recoverAt, knownCommitted;
};
enum class CrustaceanLogView : uint32_t { Nothing, OldGenerations, SourceGeneration, CurrentGeneration };
enum class CrustaceanLogReach : uint32_t { Unrecovered, Recovered };
enum class CrustaceanLogRoute : uint32_t { Nothing, Routers, Logs };
enum class CrustaceanLogFate : uint32_t { Kept, Destroyed };
enum class CrustaceanSharedLogCall : uint32_t { Recruitment, Failure, Activity };
enum class CrustaceanLogCall : uint32_t {
	News,
	PeekStream,
	Peek,
	Pop,
	Commit,
	Lock,
	QueuingMetrics,
	Confirmation,
	PopsDisabled,
	PopsEnabled,
	RecoveryVersion
};

extern "C" {
uint64_t crustacean_shared_log_hold(CrustaceanSharedLog*, const uint64_t log[2], CrustaceanCompletion);
uint64_t crustacean_idle_log_hold(CrustaceanIdleLog*, const uint64_t log[2], CrustaceanCompletion);
uint64_t crustacean_log_follower_hold(CrustaceanLogFollower*, CrustaceanCompletion);
uint64_t crustacean_log_rejoiner_hold(CrustaceanLogRejoiner*, const uint64_t log[2], CrustaceanCompletion);
uint64_t crustacean_log_service_hold(CrustaceanLogService*,
                                     const uint64_t log[2],
                                     CrustaceanCompletion,
                                     CrustaceanLogReach);
uint64_t crustacean_log_recovery_hold(CrustaceanLogRecovery*, const uint64_t log[2], CrustaceanCompletion);
uint64_t crustacean_log_tracking_hold(CrustaceanLogTracking*, CrustaceanCompletion);
uint64_t crustacean_log_recruit_hold(CrustaceanLogRecruit*, const uint64_t log[2], CrustaceanCompletion);
uint64_t crustacean_log_reception_hold(CrustaceanLogReception*, CrustaceanCompletion);
uint64_t crustacean_log_encryption_hold(CrustaceanLogEncryption*, CrustaceanCompletion);
}

template <class Request>
CrustaceanOperation* crustaceanNext(const RequestStream<Request>& stream, Optional<Request>& slot) {
	return new CrustaceanIncoming<Request>(stream.getFuture(), slot);
}
template <class Request>
Request crustaceanTaken(Optional<Request>& slot) {
	return std::exchange(slot, Optional<Request>()).get();
}

template <class Run>
Future<Void> crustaceanLogActor(const UID& id, Run run) {
	const uint64_t server[2] = { id.first(), id.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) { return run(server, completion); });
}

struct CrustaceanLogRejoiner : NonCopyable {
	CrustaceanLogRejoiner(TLogData* self,
	                      const TLogInterface& interf,
	                      DBRecoveryCount recoveryCount,
	                      LogSignal stopped,
	                      Future<Void> permission,
	                      bool isPrimary)
	  : self(self), interf(interf), recoveryCount(recoveryCount), stopped(stopped), permission(permission),
	    isPrimary(isPrimary) {}

	TLogData* const self;
	const TLogInterface interf;
	const DBRecoveryCount recoveryCount;
	LogSignal stopped;
	const Future<Void> permission;
	const bool isPrimary;
	LifetimeToken introducedTo;
};

extern "C" {
void crustacean_log_rejoiner_drop(CrustaceanLogRejoiner* log) {
	delete log;
}
CrustaceanLogRoll crustacean_log_rejoiner_roll(CrustaceanLogRejoiner* log) {
	const ServerDBInfo& info = log->self->dbInfo->get();
	const auto& prior = info.priorCommittedLogServers;
	return { log->isPrimary,
		     std::count(prior.begin(), prior.end(), log->interf.id()) != 0 ||
		         info.logSystemConfig.hasTLog(log->interf.id()),
		     info.recoveryState == RecoveryState::UNINITIALIZED     ? 0
		     : info.recoveryState == RecoveryState::FULLY_RECOVERED ? 2
		                                                            : 1,
		     log->recoveryCount,
		     info.recoveryCount };
}
void crustacean_log_rejoiner_report_displaced(CrustaceanLogRejoiner* log) {
	const ServerDBInfo& info = log->self->dbInfo->get();
	TraceEvent("TLogDisplaced", log->interf.id())
	    .detail("Reason", "DBInfoDoesNotContain")
	    .detail("RecoveryCount", log->recoveryCount)
	    .detail("InfRecoveryCount", info.recoveryCount)
	    .detail("RecoveryState", (int)info.recoveryState)
	    .detail("LogSysConf", describe(info.logSystemConfig.tLogs))
	    .detail("PriorLogs", describe(info.priorCommittedLogServers))
	    .detail("OldLogGens", info.logSystemConfig.oldTLogs.size());
}
double crustacean_log_rejoiner_longest_lag(CrustaceanLogRejoiner*) {
	return SERVER_KNOBS->BUGGIFY_WORKER_REMOVED_MAX_LAG;
}
void crustacean_log_rejoiner_stop(CrustaceanLogRejoiner* log) {
	if (log->stopped.canBeSet()) {
		TraceEvent("StoppingTLog", log->self->dbgid)
		    .detail("LogId", log->interf.id())
		    .detail("NewRecoveryCount", log->self->dbInfo->get().recoveryCount)
		    .detail("MyRecoveryCount", log->recoveryCount);
		log->stopped.send(Void());
	}
}
int32_t crustacean_log_rejoiner_is_terminated(CrustaceanLogRejoiner* log) {
	return log->self->terminated.isSet();
}
int32_t crustacean_log_rejoiner_introduction(CrustaceanLogRejoiner* log) {
	return !log->permission.isReady()                                                  ? 0
	       : !log->introducedTo.isEqual(log->self->dbInfo->get().masterLifetime) ? 1
	                                                                                   : 2;
}
void crustacean_log_rejoiner_report_rejoining(CrustaceanLogRejoiner* log) {
	const ServerDBInfo& info = log->self->dbInfo->get();
	TraceEvent("TLogRejoining", log->interf.id())
	    .detail("ClusterController", info.clusterInterface.id())
	    .detail("DbInfoMasterLifeTime", info.masterLifetime.toString())
	    .detail("LastMasterLifeTime", log->introducedTo.toString());
}
CrustaceanOperation* crustacean_log_rejoiner_introduce(CrustaceanLogRejoiner* log) {
	return awaited(
	    map(brokenPromiseToNever(
	            log->self->dbInfo->get().clusterInterface.tlogRejoin.getReply(TLogRejoinRequest(log->interf))),
	        [log](const TLogRejoinReply& reply) {
		        if (reply.masterIsRecovered) {
			        log->introducedTo = log->self->dbInfo->get().masterLifetime;
		        }
		        return Void();
	        }));
}
CrustaceanOperation* crustacean_log_rejoiner_news(CrustaceanLogRejoiner* log) {
	return awaited(log->self->dbInfo->onChange());
}
CrustaceanOperation* crustacean_log_rejoiner_permission_or_news(CrustaceanLogRejoiner* log) {
	return awaited(log->permission || log->self->dbInfo->onChange());
}
}

Future<Void> rejoinClusterController(TLogData* self,
                                     TLogInterface interf,
                                     DBRecoveryCount recoveryCount,
                                     LogSignal stopped,
                                     Future<Void> permission,
                                     bool isPrimary) {
	return crustaceanLogActor(interf.id(), [&](const uint64_t id[2], CrustaceanCompletion completion) {
		return crustacean_log_rejoiner_hold(
		    new CrustaceanLogRejoiner(self, interf, recoveryCount, stopped, permission, isPrimary), id, completion);
	});
}

struct CrustaceanLogRecovery : NonCopyable {
	CrustaceanLogRecovery(const TLogInterface& interf, LogSignal complete) : interf(interf), complete(complete) {}

	const TLogInterface interf;
	LogSignal complete;
	Optional<TLogRecoveryFinishedRequest> request;
};

extern "C" {
void crustacean_log_recovery_drop(CrustaceanLogRecovery* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_log_recovery_recovered(CrustaceanLogRecovery* desk) {
	return awaited(desk->complete.getFuture());
}
int32_t crustacean_log_recovery_is_withheld(CrustaceanLogRecovery*) {
	return g_network->isSimulated() && g_simulator->disableTLogRecoveryFinish;
}
void crustacean_log_recovery_report_withheld(CrustaceanLogRecovery* desk) {
	TraceEvent("WaitingToBeUnblocked", desk->interf.id());
}
void crustacean_log_recovery_report(CrustaceanLogRecovery* desk, uint32_t finished) {
	TraceEvent("TLogRespondToRecovered", desk->interf.id()).detail("Finished", finished != 0);
}
CrustaceanOperation* crustacean_log_recovery_completion_request(CrustaceanLogRecovery* desk) {
	return crustaceanNext(desk->interf.recoveryFinished, desk->request);
}
void crustacean_log_recovery_answer_completion(CrustaceanLogRecovery* desk, uint32_t finished) {
	const TLogRecoveryFinishedRequest request = crustaceanTaken(desk->request);
	if (finished) {
		request.reply.send(Void());
	} else {
		request.reply.send(Never());
	}
}
}

struct CrustaceanLogTracking : NonCopyable {
	CrustaceanLogTracking(const TLogInterface& interf, Reference<LogData> log) : interf(interf), log(log) {}

	const TLogInterface interf;
	const Reference<LogData> log;
	Optional<TrackTLogRecoveryRequest> request;
};

extern "C" {
void crustacean_log_tracking_drop(CrustaceanLogTracking* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_log_tracking_tracking_request(CrustaceanLogTracking* desk) {
	return crustaceanNext(desk->interf.trackRecovery, desk->request);
}
void crustacean_log_tracking_track(CrustaceanLogTracking* desk) {
	desk->log->addActor.send(trackRecoveryReq(desk->interf, crustaceanTaken(desk->request), desk->log));
}
}

struct CrustaceanLogEncryption : NonCopyable {
	explicit CrustaceanLogEncryption(TLogData* self) : self(self) {}

	TLogData* const self;
	Optional<GetEncryptionAtRestModeRequest> request;
	EncryptionAtRestMode mode;
};

extern "C" {
void crustacean_log_encryption_drop(CrustaceanLogEncryption* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_log_encryption_news(CrustaceanLogEncryption* desk) {
	return awaited(desk->self->dbInfo->onChange());
}
void crustacean_log_encryption_prepare(CrustaceanLogEncryption* desk) {
	desk->request = GetEncryptionAtRestModeRequest(desk->self->dbgid);
}
CrustaceanOperation* crustacean_log_encryption_ask(CrustaceanLogEncryption* desk) {
	return awaited(map(brokenPromiseToNever(desk->self->dbInfo->get().clusterInterface.getEncryptionAtRestMode.getReply(
	                       desk->request.get())),
	                   [desk](const GetEncryptionAtRestModeResponse& reply) {
		                   desk->mode = EncryptionAtRestMode::Mode(reply.mode);
		                   return Void();
	                   }));
}
void crustacean_log_encryption_report_answer(CrustaceanLogEncryption* desk) {
	TraceEvent("GetEncryptionAtRestMode", desk->self->dbgid).detail("Mode", uint32_t(desk->mode.mode));
	desk->request = Optional<GetEncryptionAtRestModeRequest>();
}
void crustacean_log_encryption_report_failure(CrustaceanLogEncryption* desk, CrustaceanOutcome fault) {
	TraceEvent("GetEncryptionAtRestError", desk->self->dbgid).error(toError(fault));
}
int32_t crustacean_log_encryption_agreement(CrustaceanLogEncryption* desk) {
	const Optional<EncryptionAtRestMode>& held = desk->self->encryptionAtRestMode;
	return !held.present() ? 0 : held.get() == desk->mode ? 1 : 2;
}
void crustacean_log_encryption_report_contradiction(CrustaceanLogEncryption* desk) {
	TraceEvent("EncryptionAtRestMismatch", desk->self->dbgid)
	    .detail("Expected", desk->mode.toString())
	    .detail("Present", desk->self->encryptionAtRestMode.get().toString());
}
CrustaceanOperation* crustacean_log_encryption_adopt(CrustaceanLogEncryption* desk) {
	desk->self->encryptionAtRestMode = desk->mode;
	return awaited(persistEncryptionAtRestMode(desk->self, desk->mode.toValue()));
}
void crustacean_log_encryption_report_adopted(CrustaceanLogEncryption* desk) {
	TraceEvent("PersistEncryptionAtRestMode", desk->self->dbgid)
	    .detail("Mode", desk->self->encryptionAtRestMode.get().toString());
}
}

struct CrustaceanLogReception : NonCopyable {
	CrustaceanLogReception(TLogData* self,
	                       const TLogInterface& interf,
	                       Reference<LogData> log,
	                       PromiseStream<Void> warnings)
	  : self(self), interf(interf), log(log), warnings(warnings) {}

	TLogData* const self;
	const TLogInterface interf;
	const Reference<LogData> log;
	const PromiseStream<Void> warnings;
	Future<Void> news = Void();
	Optional<TLogPeekStreamRequest> peekStream;
	Optional<TLogPeekRequest> peek;
	Optional<TLogPopRequest> pop;
	Optional<TLogCommitRequest> commit;
	Optional<ReplyPromise<TLogLockResult>> lock;
	Optional<TLogQueuingMetricsRequest> queuingMetrics;
	Optional<TLogConfirmRunningRequest> confirmation;
	Optional<TLogDisablePopRequest> disablePops;
	Optional<TLogEnablePopRequest> enablePops;
	Optional<setClusterRecoveryVersionRequest> recoveryVersion;
};

extern "C" {
void crustacean_log_reception_drop(CrustaceanLogReception* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_log_reception_listen(CrustaceanLogReception* desk, CrustaceanLogCall call) {
	const TLogInterface& interf = desk->interf;
	switch (call) {
	case CrustaceanLogCall::News:
		return awaited(desk->news);
	case CrustaceanLogCall::PeekStream:
		return crustaceanNext(interf.peekStreamMessages, desk->peekStream);
	case CrustaceanLogCall::Peek:
		return crustaceanNext(interf.peekMessages, desk->peek);
	case CrustaceanLogCall::Pop:
		return crustaceanNext(interf.popMessages, desk->pop);
	case CrustaceanLogCall::Commit:
		return crustaceanNext(interf.commit, desk->commit);
	case CrustaceanLogCall::Lock:
		return crustaceanNext(interf.lock, desk->lock);
	case CrustaceanLogCall::QueuingMetrics:
		return crustaceanNext(interf.getQueuingMetrics, desk->queuingMetrics);
	case CrustaceanLogCall::Confirmation:
		return crustaceanNext(interf.confirmRunning, desk->confirmation);
	case CrustaceanLogCall::PopsDisabled:
		return crustaceanNext(interf.disablePopRequest, desk->disablePops);
	case CrustaceanLogCall::PopsEnabled:
		return crustaceanNext(interf.enablePopRequest, desk->enablePops);
	case CrustaceanLogCall::RecoveryVersion:
		return crustaceanNext(interf.setClusterRecoveryVersion, desk->recoveryVersion);
	}
	UNREACHABLE();
}
int32_t crustacean_log_reception_is_primary(CrustaceanLogReception* desk) {
	return desk->log->isPrimary;
}
int32_t crustacean_log_reception_is_stopped(CrustaceanLogReception* desk) {
	return desk->log->stopped();
}
void crustacean_log_reception_follow_news(CrustaceanLogReception* desk) {
	desk->news = desk->self->dbInfo->onChange();
}
int32_t crustacean_log_reception_is_enrolled(CrustaceanLogReception* desk) {
	const ServerDBInfo& info = desk->self->dbInfo->get();
	const UID& id = desk->log->logId;
	const auto& sets = info.logSystemConfig.tLogs;
	return info.recoveryState >= RecoveryState::ACCEPTING_COMMITS &&
	       std::any_of(sets.begin(),
	                   sets.end(),
	                   [&](const auto& logs) { return std::count(logs.tLogs.begin(), logs.tLogs.end(), id) != 0; }) &&
	       info.logSystemConfig.recruitmentID == desk->log->recruitmentID;
}
CrustaceanOutcome crustacean_log_reception_join_log_system(CrustaceanLogReception* desk) {
	return attempted([&] {
		desk->log->logSystem->set(ILogSystem::fromServerDBInfo(desk->self->dbgid, desk->self->dbInfo->get()));
	});
}
void crustacean_log_reception_leave_log_system(CrustaceanLogReception* desk) {
	desk->log->logSystem->set(Reference<ILogSystem>());
}
void crustacean_log_reception_pop_routers(CrustaceanLogReception* desk) {
	const LogData& log = *desk->log;
	log.logSystem->get()->pop(
	    log.logRouterPoppedVersion, log.remoteTag, log.durableKnownCommittedVersion, log.locality);
}
void crustacean_log_reception_end_epoch(CrustaceanLogReception* desk) {
	LogData& log = *desk->log;
	TraceEvent("TLogAlreadyStopped", desk->self->dbgid).detail("LogId", log.logId);
	log.removed = log.removed && log.logSystem->get()->endEpoch();
}
void crustacean_log_reception_stream(CrustaceanLogReception* desk) {
	TraceEvent(SevDebug, "TLogPeekStream", desk->log->logId)
	    .detail("Token", desk->interf.peekStreamMessages.getEndpoint().token);
	desk->log->addActor.send(tLogPeekStream(desk->self, crustaceanTaken(desk->peekStream), desk->log));
}
void crustacean_log_reception_peek(CrustaceanLogReception* desk) {
	const TLogPeekRequest request = crustaceanTaken(desk->peek);
	desk->log->addActor.send(tLogPeekMessages(request.reply,
	                                          desk->self,
	                                          desk->log,
	                                          request.begin,
	                                          request.tag,
	                                          request.returnIfBlocked,
	                                          request.onlySpilled,
	                                          request.sequence));
}
void crustacean_log_reception_pop(CrustaceanLogReception* desk) {
	desk->log->addActor.send(tLogPop(desk->self, crustaceanTaken(desk->pop), desk->log));
}
void crustacean_log_reception_commit(CrustaceanLogReception* desk) {
	desk->log->addActor.send(tLogCommit(desk->self, crustaceanTaken(desk->commit), desk->log, desk->warnings));
}
void crustacean_log_reception_refuse_commit(CrustaceanLogReception* desk) {
	crustaceanTaken(desk->commit).reply.sendError(tlog_stopped());
}
void crustacean_log_reception_lock(CrustaceanLogReception* desk) {
	desk->log->addActor.send(tLogLock(desk->self, crustaceanTaken(desk->lock), desk->log));
}
void crustacean_log_reception_measure_queue(CrustaceanLogReception* desk) {
	getQueuingMetrics(desk->self, desk->log, crustaceanTaken(desk->queuingMetrics));
}
void crustacean_log_reception_confirm(CrustaceanLogReception* desk, uint32_t stopped) {
	const TLogConfirmRunningRequest request = crustaceanTaken(desk->confirmation);
	if (request.debugID.present()) {
		const UID id = nondeterministicRandom()->randomUniqueID();
		g_traceBatch.addAttach("TransactionAttachID", request.debugID.get().first(), id.first());
		g_traceBatch.addEvent("TransactionDebug", id.first(), "TLogServer.TLogConfirmRunningRequest");
	}
	if (stopped) {
		request.reply.sendError(tlog_stopped());
	} else {
		request.reply.send(Void());
	}
}
void crustacean_log_reception_disable_pops(CrustaceanLogReception* desk) {
	const TLogDisablePopRequest request = crustaceanTaken(desk->disablePops);
	if (closePops(desk->self, desk->log, request.snapUID)) {
		request.reply.send(Void());
	} else {
		request.reply.sendError(operation_failed());
	}
}
void crustacean_log_reception_enable_pops(CrustaceanLogReception* desk) {
	desk->log->addActor.send(tLogEnablePopReq(crustaceanTaken(desk->enablePops), desk->self, desk->log));
}
void crustacean_log_reception_set_recovery_version(CrustaceanLogReception* desk) {
	const setClusterRecoveryVersionRequest request = crustaceanTaken(desk->recoveryVersion);
	setRecoveryVersion(desk->self, request.recoveryVersion);
	request.reply.send(Void());
}
}

struct CrustaceanLogFollower : NonCopyable {
	CrustaceanLogFollower(TLogData* self, Reference<LogData> log, const LogSystemConfig& source)
	  : self(self), log(log), source(source) {}

	TLogData* const self;
	const Reference<LogData> log;
	const LogSystemConfig source;
};

extern "C" {
void crustacean_log_follower_drop(CrustaceanLogFollower* follower) {
	delete follower;
}
CrustaceanLogSighting crustacean_log_follower_sighting(CrustaceanLogFollower* follower) {
	const ServerDBInfo& info = follower->self->dbInfo->get();
	const LogSystemConfig& config = info.logSystemConfig;
	return { config.recruitmentID == follower->log->recruitmentID,
		     config.isNextGenerationOf(follower->source),
		     config.isEqualIds(follower->source),
		     info.recoveryState >= RecoveryState::ACCEPTING_COMMITS };
}
void crustacean_log_follower_adopt(CrustaceanLogFollower* follower, CrustaceanLogView view) {
	const LogData& log = *follower->log;
	const UID& self = follower->self->dbgid;
	const ServerDBInfo& info = follower->self->dbInfo->get();
	const LogSystemConfig& config = info.logSystemConfig;
	const LocalityData& locality = info.myLocality;
	const bool found = view != CrustaceanLogView::Nothing;
	switch (view) {
	case CrustaceanLogView::Nothing:
		log.logSystem->set(Reference<ILogSystem>());
		break;
	case CrustaceanLogView::OldGenerations:
		log.logSystem->set(ILogSystem::fromOldLogSystemConfig(log.logId, locality, config));
		break;
	case CrustaceanLogView::SourceGeneration:
		log.logSystem->set(ILogSystem::fromLogSystemConfig(log.logId, locality, config, false, true));
		break;
	case CrustaceanLogView::CurrentGeneration:
		log.logSystem->set(ILogSystem::fromLogSystemConfig(log.logId, locality, config, true));
		break;
	}
	if (found) {
		log.logSystem->get()->pop(
		    log.logRouterPoppedVersion, log.remoteTag, log.durableKnownCommittedVersion, log.locality);
	}
	TraceEvent("TLogUpdate", self)
	    .detail("LogId", log.logId)
	    .detail("RecruitmentID", log.recruitmentID)
	    .detail("DbRecruitmentID", config.recruitmentID)
	    .detail("RecoverFrom", follower->source.toString())
	    .detail("DbInfo", config.toString())
	    .detail("Found", found)
	    .detail("LogSystem", (bool)log.logSystem->get())
	    .detail("RecoveryState", (int)info.recoveryState);
	for (const auto& old : config.oldTLogs) {
		TraceEvent("TLogUpdateOld", self).detail("LogId", log.logId).detail("DbInfo", old.toString());
	}
}
CrustaceanOperation* crustacean_log_follower_news(CrustaceanLogFollower* follower) {
	return awaited(follower->self->dbInfo->onChange());
}
}

struct CrustaceanLogService : NonCopyable {
	CrustaceanLogService(TLogData* self, Reference<LogData> log, const TLogInterface& interf)
	  : self(self), log(log), interf(interf) {}

	TLogData* const self;
	const Reference<LogData> log;
	const TLogInterface interf;
	PromiseStream<Void> warnings;
	Future<Void> warningCollector;
	Future<Void> error;
};

extern "C" {
void crustacean_log_service_drop(CrustaceanLogService* service) {
	delete service;
}
int32_t crustacean_log_service_is_removed(CrustaceanLogService* service) {
	return service->log->removed.isReady();
}
CrustaceanOutcome crustacean_log_service_removal(CrustaceanLogService* service) {
	return attempted([&] {
		ASSERT(service->log->removed.isError());
		throw service->log->removed.getError();
	});
}
void crustacean_log_service_open(CrustaceanLogService* service, CrustaceanLogReach reach) {
	TLogData* self = service->self;
	const Reference<LogData>& log = service->log;
	service->warningCollector =
	    timeoutWarningCollector(service->warnings.getFuture(), 1.0, "TLogQueueCommitSlow", self->dbgid);
	service->error = actorCollection(log->addActor.getFuture());
	log->addActor.send(waitFailureServer(service->interf.waitFailure.getFuture()));
	log->addActor.send(log->removed);
	log->addActor.send(log->cc.traceCounters(
	    "TLogMetrics",
	    log->logId,
	    SERVER_KNOBS->STORAGE_LOGGING_DELAY,
	    log->logId.toString() + "/TLogMetrics",
	    [self](TraceEvent& event) {
		    const StorageBytes store = self->persistentData->getStorageBytes();
		    event.detail("KvstoreBytesUsed", store.used);
		    event.detail("KvstoreBytesFree", store.free);
		    event.detail("KvstoreBytesAvailable", store.available);
		    event.detail("KvstoreBytesTotal", store.total);
		    event.detail("KvstoreBytesTemp", store.temp);
		    const StorageBytes queue = self->rawPersistentQueue->getStorageBytes();
		    event.detail("QueueDiskBytesUsed", queue.used);
		    event.detail("QueueDiskBytesFree", queue.free);
		    event.detail("QueueDiskBytesAvailable", queue.available);
		    event.detail("QueueDiskBytesTotal", queue.total);
		    event.detail("QueueDiskBytesTemp", queue.temp);
	    }));
	log->addActor.send(CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_log_reception_hold(
		    new CrustaceanLogReception(self, service->interf, log, service->warnings), completion);
	}));
	log->addActor.send(cleanupPeekTrackers(log.getPtr()));
	log->addActor.send(logPeekTrackers(log.getPtr()));
	if (!log->isPrimary) {
		const Version begin =
		    reach == CrustaceanLogReach::Recovered ? log->recoveredAt + 1 : log->unrecoveredBefore;
		log->addActor.send(pullAsyncData(self, log, { log->remoteTag }, begin, Optional<Version>(), true));
	}
}
CrustaceanOperation* crustacean_log_service_work(CrustaceanLogService* service) {
	return awaited(service->error);
}
CrustaceanOutcome crustacean_log_service_remove(CrustaceanLogService* service) {
	return attempted([&] { removeLog(service->self, service->log); });
}
}

Future<Void> serveLog(TLogData* self, Reference<LogData> log, const TLogInterface& interf, CrustaceanLogReach reach) {
	return crustaceanLogActor(log->logId, [&](const uint64_t id[2], CrustaceanCompletion completion) {
		return crustacean_log_service_hold(new CrustaceanLogService(self, log, interf), id, completion, reach);
	});
}

Future<Void> resumeLog(TLogData* self, Reference<LogData> log, const TLogInterface& interf) {
	return serveLog(self, log, interf, CrustaceanLogReach::Unrecovered);
}

struct CrustaceanLogRecruit : NonCopyable {
	CrustaceanLogRecruit(TLogData* self, const InitializeTLogRequest& request, const LocalityData& locality)
	  : self(self), request(request), interf(self->dbgid, locality) {}

	bool isInherited() const { return request.recoverFrom.logSystemType == LogSystemType::tagPartitioned; }
	void demandHealthChecks(bool demanded) const { self->enablePrimaryTxnSystemHealthCheck->set(demanded); }

	TLogData* const self;
	const InitializeTLogRequest request;
	TLogInterface interf;
	Reference<LogData> log;
	Future<Void> updater;
};

extern "C" {
void crustacean_log_recruit_drop(CrustaceanLogRecruit* recruit) {
	delete recruit;
}
void crustacean_log_recruit_begin(CrustaceanLogRecruit* recruit) {
	TLogData* self = recruit->self;
	const InitializeTLogRequest& request = recruit->request;
	TLogInterface& recruited = recruit->interf;
	recruited.initEndpoints();
	DUMPTOKEN(recruited.peekMessages);
	DUMPTOKEN(recruited.peekStreamMessages);
	DUMPTOKEN(recruited.popMessages);
	DUMPTOKEN(recruited.commit);
	DUMPTOKEN(recruited.lock);
	DUMPTOKEN(recruited.getQueuingMetrics);
	DUMPTOKEN(recruited.confirmRunning);
	DUMPTOKEN(recruited.waitFailure);
	DUMPTOKEN(recruited.recoveryFinished);
	DUMPTOKEN(recruited.disablePopRequest);
	DUMPTOKEN(recruited.enablePopRequest);
	DUMPTOKEN(recruited.snapRequest);
	DUMPTOKEN(recruited.trackRecovery);
	stopAllTLogs(self, recruited.id());
	recruit->log = makeReference<LogData>(self,
	                                      recruited,
	                                      request.remoteTag,
	                                      request.isPrimary,
	                                      request.logRouterTags,
	                                      request.txsTags,
	                                      request.recruitmentID,
	                                      g_network->protocolVersion(),
	                                      request.spillType,
	                                      request.allTags,
	                                      recruit->isInherited() ? "Recovered" : "Recruited");
	LogData& log = *recruit->log;
	enrollLog(self, recruited.id(), recruit->log);
	log.locality = request.locality;
	log.recoveryCount = request.epoch;
	log.recoveryTxnVersion = request.recoveryTransactionVersion;
	log.removed = rejoinClusterController(
	    self, recruited, request.epoch, log.stoppedPromise, Future<Void>(Void()), request.isPrimary);
	appendToPopOrder(self, recruited.id());
	appendToSpillOrder(self, recruited.id());
	TraceEvent("TLogStart", log.logId)
	    .detail("RecoveryCount", log.recoveryCount)
	    .detail("RecoveryTxnVersion", log.recoveryTxnVersion)
	    .detail("IsPrimary", request.isPrimary);
}
int32_t crustacean_log_recruit_is_inherited(CrustaceanLogRecruit* recruit) {
	return recruit->isInherited();
}
CrustaceanOutcome crustacean_log_recruit_check_removal(CrustaceanLogRecruit* recruit) {
	return attempted([&] {
		if (recruit->log->removed.isReady()) {
			throw recruit->log->removed.getError();
		}
	});
}
void crustacean_log_recruit_inherit(CrustaceanLogRecruit* recruit) {
	inheritLog(recruit->log, recruit->request);
}
CrustaceanOperation* crustacean_log_recruit_found(CrustaceanLogRecruit* recruit) {
	return awaited(ioTimeoutError(initPersistentState(recruit->self, recruit->log) || recruit->log->removed,
	                              SERVER_KNOBS->TLOG_MAX_CREATE_DURATION,
	                              "TLogInit"));
}
void crustacean_log_recruit_report_recovery(CrustaceanLogRecruit* recruit) {
	const InitializeTLogRequest& request = recruit->request;
	TraceEvent("TLogRecover", recruit->self->dbgid)
	    .detail("LogId", recruit->log->logId)
	    .detail("At", request.recoverAt)
	    .detail("Known", request.knownCommittedVersion)
	    .detail("Unrecovered", recruit->log->unrecoveredBefore)
	    .detail("Tags", describe(request.recoverTags))
	    .detail("Locality", request.locality)
	    .detail("LogRouterTags", recruit->log->logRouterTags)
	    .detail("OldGenerationRecoverAtVersions", describe(request.oldGenerationRecoverAtVersions));
}
int32_t crustacean_log_recruit_is_complete(CrustaceanLogRecruit* recruit) {
	return recruit->log->recoveryComplete.isSet();
}
void crustacean_log_recruit_follow_log_system(CrustaceanLogRecruit* recruit) {
	recruit->updater = CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_log_follower_hold(
		    new CrustaceanLogFollower(recruit->self, recruit->log, recruit->request.recoverFrom), completion);
	});
}
void crustacean_log_recruit_open(CrustaceanLogRecruit* recruit) {
	recruit->log->initialized = true;
	announceLog(recruit->self);
}
CrustaceanLogInheritance crustacean_log_recruit_inheritance(CrustaceanLogRecruit* recruit) {
	const InitializeTLogRequest& request = recruit->request;
	return { request.isPrimary,
		     request.locality == tagLocalitySatellite,
		     recruit->log->stopped(),
		     size_t(request.recoverFrom.logRouterTags),
		     request.recoverTags.size(),
		     recruit->log->unrecoveredBefore,
		     request.recoverAt,
		     request.knownCommittedVersion };
}
void crustacean_log_recruit_demand_health_checks(CrustaceanLogRecruit* recruit) {
	if (SERVER_KNOBS->GRAY_FAILURE_ENABLE_TLOG_RECOVERY_MONITORING) {
		recruit->demandHealthChecks(true);
	}
}
void crustacean_log_recruit_release_health_checks(CrustaceanLogRecruit* recruit) {
	recruit->demandHealthChecks(false);
}
CrustaceanOperation* crustacean_log_recruit_pull(CrustaceanLogRecruit* recruit, CrustaceanLogRoute route) {
	return awaited(guarded([&]() -> Future<Void> {
		const InitializeTLogRequest& request = recruit->request;
		LogData& log = *recruit->log;
		const bool throughRouters = route == CrustaceanLogRoute::Routers;
		if (throughRouters) {
			log.logRouterPopToVersion = request.recoverAt;
		}
		return pullAsyncData(recruit->self,
		                     recruit->log,
		                     throughRouters ? std::vector<Tag>{ log.remoteTag } : request.recoverTags,
		                     throughRouters ? log.unrecoveredBefore : request.knownCommittedVersion + 1,
		                     request.recoverAt,
		                     throughRouters) ||
		       log.removed || log.stopCommit.onTrigger();
	}));
}
void crustacean_log_recruit_adopt_recovery_version(CrustaceanLogRecruit* recruit) {
	recruit->log->knownCommittedVersion = recruit->request.recoverAt;
}
void crustacean_log_recruit_catch_up(CrustaceanLogRecruit* recruit) {
	catchUp(recruit->self, recruit->log, recruit->request.recoverAt);
}
void crustacean_log_recruit_answer_recovery(CrustaceanLogRecruit* recruit) {
	const Reference<LogData>& log = recruit->log;
	log->addActor.send(
	    crustaceanLogActor(recruit->interf.id(), [&](const uint64_t id[2], CrustaceanCompletion completion) {
		    return crustacean_log_recovery_hold(
		        new CrustaceanLogRecovery(recruit->interf, log->recoveryComplete), id, completion);
	    }));
	log->addActor.send(CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_log_tracking_hold(new CrustaceanLogTracking(recruit->interf, log), completion);
	}));
}
void crustacean_log_recruit_complete(CrustaceanLogRecruit* recruit) {
	recruit->log->recoveryComplete.send(Void());
}
CrustaceanOperation* crustacean_log_recruit_duty(CrustaceanLogRecruit* recruit) {
	return awaited(recruit->log->committingQueue.getFuture() || recruit->log->removed);
}
void crustacean_log_recruit_refuse(CrustaceanLogRecruit* recruit) {
	recruit->request.reply.sendError(recruitment_failed());
}
void crustacean_log_recruit_accept(CrustaceanLogRecruit* recruit) {
	recruit->request.reply.send(recruit->interf);
	TraceEvent("TLogReady", recruit->log->logId)
	    .detail("Locality", recruit->log->locality)
	    .setMaxEventLength(11000)
	    .setMaxFieldLength(10000)
	    .detail("AllTags", describe(recruit->request.allTags));
	recruit->updater = Void();
}
CrustaceanOutcome crustacean_log_recruit_remove(CrustaceanLogRecruit* recruit) {
	return attempted([&] { removeLog(recruit->self, recruit->log); });
}
CrustaceanOperation* crustacean_log_recruit_serve(CrustaceanLogRecruit* recruit, CrustaceanLogReach reach) {
	return awaited(serveLog(recruit->self, recruit->log, recruit->interf, reach));
}
}

struct CrustaceanIdleLog : NonCopyable {
	CrustaceanIdleLog(TLogData* self, const UID& id, Reference<AsyncVar<UID>> active)
	  : self(self), id(id), active(active) {}

	TLogData* const self;
	const UID id;
	const Reference<AsyncVar<UID>> active;
};

extern "C" {
void crustacean_idle_log_drop(CrustaceanIdleLog* log) {
	delete log;
}
int32_t crustacean_idle_log_is_active(CrustaceanIdleLog* log) {
	return log->active->get() == log->id;
}
void crustacean_idle_log_spill(CrustaceanIdleLog* log) {
	TraceEvent("SharedTLogBeginSpilling", log->self->dbgid).detail("NowActive", log->active->get());
	log->self->targetVolatileBytes = SERVER_KNOBS->REFERENCE_SPILL_UPDATE_STORAGE_BYTE_LIMIT * 2;
}
void crustacean_idle_log_report_active(CrustaceanIdleLog* log) {
	TraceEvent("SharedTLogSkipSpilling", log->self->dbgid).detail("NowActive", log->active->get());
}
}

struct CrustaceanSharedLog : NonCopyable {
	CrustaceanSharedLog(IKeyValueStore* store,
	                    IDiskQueue* queue,
	                    const Reference<AsyncVar<ServerDBInfo> const>& db,
	                    const LocalityData& locality,
	                    const PromiseStream<InitializeTLogRequest>& requests,
	                    const UID& id,
	                    const UID& worker,
	                    bool restores,
	                    const Promise<Void>& oldLog,
	                    const Promise<Void>& recovered,
	                    const std::string& folder,
	                    const Reference<AsyncVar<bool>>& degraded,
	                    const Reference<AsyncVar<UID>>& active,
	                    const Reference<AsyncVar<bool>>& healthCheck)
	  : store(store), locality(locality), requests(requests), id(id), restores(restores), oldLog(oldLog),
	    recovered(recovered), active(active), log(id, worker, store, queue, db, degraded, folder, healthCheck),
	    error(actorCollection(log.sharedActors.getFuture())) {
		TraceEvent("SharedTlog", id);
	}

	IKeyValueStore* const store;
	const LocalityData locality;
	PromiseStream<InitializeTLogRequest> requests;
	const UID id;
	const bool restores;
	const Promise<Void> oldLog;
	Promise<Void> recovered;
	const Reference<AsyncVar<UID>> active;
	TLogData log;
	Future<Void> error;
	Future<Void> activeChange = Void();
	Optional<InitializeTLogRequest> request, latest;
};

extern "C" {
void crustacean_shared_log_drop(CrustaceanSharedLog* office) {
	delete office;
}
CrustaceanOperation* crustacean_shared_log_open_storage(CrustaceanSharedLog* office) {
	return awaited(ioTimeoutError(office->store->init(), SERVER_KNOBS->TLOG_MAX_CREATE_DURATION, "TLogInit"));
}
int32_t crustacean_shared_log_is_restored(CrustaceanSharedLog* office) {
	return office->restores;
}
CrustaceanOperation* crustacean_shared_log_restore(CrustaceanSharedLog* office) {
	return awaited(restorePersistentState(
	    &office->log, office->locality, office->oldLog, office->recovered, office->requests));
}
CrustaceanOperation* crustacean_shared_log_found(CrustaceanSharedLog* office) {
	return awaited(ioTimeoutError(checkEmptyQueue(&office->log) && initPersistentStorage(&office->log),
	                              SERVER_KNOBS->TLOG_MAX_CREATE_DURATION,
	                              "TLogInit"));
}
void crustacean_shared_log_announce_recovery(CrustaceanSharedLog* office) {
	if (office->recovered.canBeSet()) {
		office->recovered.send(Void());
	}
}
void crustacean_shared_log_begin_work(CrustaceanSharedLog* office) {
	PromiseStream<Future<Void>>& actors = office->log.sharedActors;
	actors.send(commitQueue(&office->log));
	actors.send(updateStorageLoop(&office->log));
	actors.send(CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_log_encryption_hold(new CrustaceanLogEncryption(&office->log), completion);
	}));
	actors.send(traceRole(Role::SHARED_TRANSACTION_LOG, office->id));
}
CrustaceanOperation* crustacean_shared_log_listen(CrustaceanSharedLog* office, CrustaceanSharedLogCall call) {
	switch (call) {
	case CrustaceanSharedLogCall::Recruitment:
		return new CrustaceanIncoming<InitializeTLogRequest>(office->requests.getFuture(), office->request);
	case CrustaceanSharedLogCall::Failure:
		return awaited(office->error);
	case CrustaceanSharedLogCall::Activity:
		return awaited(office->activeChange);
	}
	UNREACHABLE();
}
CrustaceanOutcome crustacean_shared_log_recruit(CrustaceanSharedLog* office) {
	return attempted([&] {
		TLogData& log = office->log;
		office->latest = crustaceanTaken(office->request);
		const InitializeTLogRequest& request = office->latest.get();
		if (log.tlogCache.exists(request.recruitmentID)) {
			forwardPromise(request.reply, log.tlogCache.get(request.recruitmentID));
		} else {
			log.tlogCache.set(request.recruitmentID, request.reply.getFuture());
			log.sharedActors.send(log.tlogCache.removeOnReady(
			    request.recruitmentID,
			    crustaceanLogActor(log.dbgid, [&](const uint64_t id[2], CrustaceanCompletion completion) {
				    return crustacean_log_recruit_hold(
				        new CrustaceanLogRecruit(&log, request, office->locality), id, completion);
			    })));
		}
	});
}
int32_t crustacean_shared_log_is_active(CrustaceanSharedLog* office) {
	return office->active->get() == office->id;
}
void crustacean_shared_log_take_over(CrustaceanSharedLog* office) {
	TraceEvent("SharedTLogNowActive", office->log.dbgid).detail("NowActive", office->active->get());
	office->log.targetVolatileBytes = SERVER_KNOBS->TLOG_SPILL_THRESHOLD;
}
void crustacean_shared_log_step_back(CrustaceanSharedLog* office) {
	stopAllTLogs(&office->log, office->id);
	TraceEvent("SharedTLogQueueSpilling", office->log.dbgid).detail("NowActive", office->active->get());
	office->log.sharedActors.send(
	    crustaceanLogActor(office->log.dbgid, [&](const uint64_t id[2], CrustaceanCompletion completion) {
		    return crustacean_idle_log_hold(
		        new CrustaceanIdleLog(&office->log, office->id, office->active), id, completion);
	    }));
}
void crustacean_shared_log_follow_activity(CrustaceanSharedLog* office) {
	office->activeChange = office->active->onChange();
}
void crustacean_shared_log_terminate(CrustaceanSharedLog* office, CrustaceanOutcome fault) {
	terminateLog(&office->log);
	TraceEvent("TLogError", office->id).errorUnsuppressed(toError(fault));
}
void crustacean_shared_log_refuse_recruits(CrustaceanSharedLog* office) {
	while (!office->requests.isEmpty()) {
		office->requests.getFuture().pop().reply.sendError(recruitment_failed());
	}
}
void crustacean_shared_log_abandon_recoveries(CrustaceanSharedLog* office) {
	for (auto& [id, log] : office->log.id_data) {
		if (!log->recoveryComplete.isSet()) {
			log->recoveryComplete.sendError(end_of_stream());
		}
	}
}
void crustacean_shared_log_close_storage(CrustaceanSharedLog* office, CrustaceanLogFate fate) {
	switch (fate) {
	case CrustaceanLogFate::Kept:
		office->store->close();
		office->log.persistentQueue->close();
		break;
	case CrustaceanLogFate::Destroyed:
		office->store->dispose();
		office->log.persistentQueue->dispose();
		break;
	}
}
void crustacean_shared_log_report_end(CrustaceanSharedLog* office, CrustaceanOutcome fault) {
	TraceEvent("TLogTerminated", office->log.dbgid).errorUnsuppressed(toError(fault));
}
}

Future<Void> tLog(IKeyValueStore* const& store,
                  IDiskQueue* const& queue,
                  Reference<AsyncVar<ServerDBInfo> const> const& db,
                  LocalityData const& locality,
                  PromiseStream<InitializeTLogRequest> const& requests,
                  UID const& id,
                  UID const& worker,
                  bool const& restores,
                  Promise<Void> const& oldLog,
                  Promise<Void> const& recovered,
                  std::string const& folder,
                  Reference<AsyncVar<bool>> const& degraded,
                  Reference<AsyncVar<UID>> const& active,
                  Reference<AsyncVar<bool>> const& healthCheck) {
	return crustaceanLogActor(id, [&](const uint64_t server[2], CrustaceanCompletion completion) {
		return crustacean_shared_log_hold(new CrustaceanSharedLog(store,
		                                                          queue,
		                                                          db,
		                                                          locality,
		                                                          requests,
		                                                          id,
		                                                          worker,
		                                                          restores,
		                                                          oldLog,
		                                                          recovered,
		                                                          folder,
		                                                          degraded,
		                                                          active,
		                                                          healthCheck),
		                                  server,
		                                  completion);
	});
}
