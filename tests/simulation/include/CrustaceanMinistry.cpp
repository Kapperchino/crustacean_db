#include "CrustaceanMinistry.h"
#include "CrustaceanBackup.h"
#include "CrustaceanGeneration.h"
#include "fdbclient/SystemData.h"
#include "fdbserver/BackupInterface.h"
#include "flow/genericactors.actor.h"

struct CrustaceanMinistry {
	Reference<ClusterRecoveryData> recovery;
	Reference<ILogSystem> predecessor{};
	ChangeCoordinatorsRequest petition{};
	DatabaseConfiguration proposal{};
};
using CrustaceanBackupRecruit = Future<InitializeBackupReply>;

struct CrustaceanCharter {
	CrustaceanMinistry* ministry;
	uint64_t id[2];
	DatabaseContext* database;
	int32_t rowLimit;
	double preparation;
	uint64_t protocol;
};
struct CrustaceanCharterRow {
	CrustaceanKey key, value;
};
struct CrustaceanBackupPosting {
	uint64_t id[2];
	uint64_t epoch, backupEpoch;
	CrustaceanBackupTag tag;
	int32_t totalTags;
	int64_t start;
	const int64_t* end;
};

extern "C" {
uint64_t crustacean_relay_disturbances(CrustaceanMinistry*, CrustaceanCompletion);
uint64_t crustacean_relocate_coordinators(CrustaceanCharter, CrustaceanCompletion);
uint64_t crustacean_watch_configuration(CrustaceanCharter, CrustaceanCompletion);
uint64_t crustacean_recruit_backup_workers(CrustaceanCharter, CrustaceanCompletion);
uint64_t crustacean_publish_logs(CrustaceanCharter, CrustaceanCompletion);
CrustaceanKey crustacean_recovery_announcement(int32_t type);

void crustacean_ministry_close(CrustaceanMinistry* ministry) {
	delete ministry;
}
CrustaceanOperation* crustacean_ministry_disturbance(CrustaceanMinistry* ministry) {
	const auto& recovery = *ministry->recovery;
	return toOperation(ministry->predecessor->onLogSystemConfigChange() || recovery.cstate.fullyRecovered.getFuture() ||
	                   recovery.recruitmentStalled->onChange());
}
int32_t crustacean_ministry_recovered(CrustaceanMinistry* ministry) {
	return ministry->recovery->cstate.fullyRecovered.isSet();
}
void crustacean_ministry_register(CrustaceanMinistry* ministry) {
	ministry->recovery->registrationTrigger.trigger();
}
int32_t crustacean_ministry_resigning(CrustaceanMinistry* ministry) {
	return ministry->recovery->controllerData->shouldCommitSuicide;
}
void crustacean_ministry_resign(CrustaceanMinistry* ministry) {
	ministry->recovery->controllerData->shouldCommitSuicide = true;
}
CrustaceanOperation* crustacean_ministry_petition(CrustaceanMinistry* ministry) {
	auto petitions = ministry->recovery->clusterController.changeCoordinators.getFuture();
	return toOperation(map(waitAndForward(petitions), [ministry](const ChangeCoordinatorsRequest& received) {
		ministry->petition = received;
		return Void();
	}));
}
int32_t crustacean_ministry_admit(CrustaceanMinistry* ministry) {
	auto& recovery = *ministry->recovery;
	TraceEvent("ChangeCoordinators", recovery.dbgid).log();
	++recovery.changeCoordinatorsRequests;
	return recovery.masterInterface.id() == ministry->petition.masterId;
}
CrustaceanOperation* crustacean_ministry_unfinished_write(CrustaceanMinistry* ministry) {
	const Future<Void> write = ministry->recovery->cstate.previousWrite;
	return write.isReady() ? nullptr : toOperation(write);
}
CrustaceanOperation* crustacean_ministry_write_final(CrustaceanMinistry* ministry) {
	auto& state = ministry->recovery->cstate;
	return toOperation(crustaceanWriteGeneration(state, state.myDBState, CrustaceanFinality::Final));
}
CrustaceanOperation* crustacean_ministry_relocate(CrustaceanMinistry* ministry) {
	return toOperation(guarded([&]() -> Future<Void> {
		const ClusterConnectionString destination(ministry->petition.newConnectionString.toString());
		return ministry->recovery->cstate.move(destination);
	}));
}
void crustacean_ministry_refuse(CrustaceanMinistry* ministry, CrustaceanOutcome fault) {
	ministry->petition.reply.sendError(toError(fault));
}
CrustaceanOutcome crustacean_ministry_propose(CrustaceanMinistry* ministry,
                                              const CrustaceanCharterRow* rows,
                                              size_t count) {
	return attempted([&]() -> int64_t {
		Standalone<VectorRef<KeyValueRef>> stored;
		std::for_each(rows, rows + count, [&](const CrustaceanCharterRow& row) {
			stored.push_back_deep(stored.arena(), KeyValueRef(toRef(row.key), toRef(row.value)));
		});
		const auto& recovery = *ministry->recovery;
		ministry->proposal = DatabaseConfiguration();
		ministry->proposal.fromKeyValues(stored);
		TraceEvent("ConfigurationMonitor", recovery.dbgid)
		    .detail(getRecoveryEventName(ClusterRecoveryEventType::CLUSTER_RECOVERY_STATE_EVENT_NAME).c_str(),
		            recovery.recoveryState);
		return ministry->proposal != recovery.configuration;
	});
}
int32_t crustacean_ministry_stage(CrustaceanMinistry* ministry) {
	return int32_t(ministry->recovery->recoveryState);
}
void crustacean_ministry_amend(CrustaceanMinistry* ministry) {
	ministry->recovery->configuration = ministry->proposal;
	ministry->recovery->registrationTrigger.trigger();
}
size_t crustacean_ministry_workers(CrustaceanMinistry* ministry) {
	return ministry->recovery->backupWorkers.size();
}
uint64_t crustacean_ministry_epoch(CrustaceanMinistry* ministry) {
	return ministry->recovery->cstate.myDBState.recoveryCount;
}
void crustacean_ministry_old_epochs(CrustaceanMinistry* ministry, CrustaceanCollector<CrustaceanEpoch> collect) {
	for (const auto& [epoch, info] : ministry->recovery->logSystem->getOldEpochTagsVersionsInfo()) {
		collect({ epoch, info.epochBegin, info.epochEnd, info.logRouterTags });
	}
}
int32_t crustacean_ministry_router_tags(CrustaceanMinistry* ministry) {
	return ministry->recovery->logSystem->getLogRouterTags();
}
CrustaceanOutcome crustacean_ministry_backup_start(CrustaceanMinistry* ministry) {
	return attempted([&] { return ministry->recovery->logSystem->getBackupStartVersion(); });
}
CrustaceanBackupRecruit* crustacean_ministry_post(CrustaceanMinistry* ministry,
                                                  size_t worker,
                                                  const CrustaceanBackupPosting* posting) {
	InitializeBackupRequest request(UID(posting->id[0], posting->id[1]));
	request.recruitedEpoch = posting->epoch;
	request.backupEpoch = posting->backupEpoch;
	request.routerTag = toTag(posting->tag);
	request.totalTags = posting->totalTags;
	request.startVersion = posting->start;
	if (posting->end) {
		request.endVersion = *posting->end;
	}
	return new CrustaceanBackupRecruit(
	    transformErrors(throwErrorOr(ministry->recovery->backupWorkers[worker].backup.getReplyUnlessFailedFor(
	                        request, SERVER_KNOBS->BACKUP_TIMEOUT, SERVER_KNOBS->MASTER_FAILURE_SLOPE_DURING_RECOVERY)),
	                    backup_worker_failed()));
}
void crustacean_ministry_dismiss(CrustaceanBackupRecruit* recruit) {
	delete recruit;
}
CrustaceanOperation* crustacean_ministry_enlist(CrustaceanMinistry* ministry,
                                                CrustaceanBackupRecruit* const* recruits,
                                                size_t count) {
	std::vector<CrustaceanBackupRecruit> replies;
	std::transform(recruits, recruits + count, std::back_inserter(replies), [](const auto* reply) { return *reply; });
	return toOperation(map(getAll(replies), [ministry](const std::vector<InitializeBackupReply>& workers) {
		ministry->recovery->logSystem->setBackupWorkers(workers);
		return Void();
	}));
}
CrustaceanOutcome crustacean_ministry_edition(CrustaceanMinistry* ministry, CrustaceanKey published) {
	return attempted([&]() -> int64_t {
		std::set<UID> known;
		for (const auto& [id, address] : decodeLogsValue(toRef(published)).first) {
			known.insert(id);
		}
		const auto sets = ministry->recovery->logSystem->getLogSystemConfig().tLogs;
		return std::any_of(sets.begin(), sets.end(), [&](const TLogSet& set) {
			return std::any_of(
			    set.tLogs.begin(), set.tLogs.end(), [&](const auto& log) { return known.count(log.id()) > 0; });
		});
	});
}
Standalone<StringRef>* crustacean_ministry_logs(CrustaceanMinistry* ministry) {
	return new Standalone<StringRef>(ministry->recovery->logSystem->getLogsValue());
}
}

namespace {

using Service = uint64_t (*)(CrustaceanCharter, CrustaceanCompletion);

Future<Void> serve(Service service, Reference<ClusterRecoveryData> recovery, const Database& database) {
	const CrustaceanCharter charter{ new CrustaceanMinistry{ .recovery = recovery },
		                             { recovery->dbgid.first(), recovery->dbgid.second() },
		                             database.getPtr(),
		                             CLIENT_KNOBS->TOO_MANY,
		                             SERVER_KNOBS->SECONDS_BEFORE_RECRUIT_BACKUP_WORKER,
		                             currentProtocolVersion().version() };
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return service(charter, completion); });
}

} // namespace

Future<Void> crustaceanRelayDisturbances(Reference<ClusterRecoveryData> recovery, Reference<ILogSystem> predecessor) {
	const auto ministry = new CrustaceanMinistry{ .recovery = recovery, .predecessor = predecessor };
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_relay_disturbances(ministry, completion); });
}

Future<Void> crustaceanRelocateCoordinators(Reference<ClusterRecoveryData> recovery) {
	return serve(crustacean_relocate_coordinators, recovery, Database());
}

Future<Void> crustaceanWatchConfiguration(Reference<ClusterRecoveryData> recovery, Database database) {
	return serve(crustacean_watch_configuration, recovery, database);
}

Future<Void> crustaceanRecruitBackupWorkers(Reference<ClusterRecoveryData> recovery, Database database) {
	return serve(crustacean_recruit_backup_workers, recovery, database);
}

Future<Void> crustaceanPublishLogs(Reference<ClusterRecoveryData> recovery, Database database) {
	return serve(crustacean_publish_logs, recovery, database);
}

std::string& getRecoveryEventName(ClusterRecoveryEventType type) {
	static std::map<ClusterRecoveryEventType, std::string> names;
	auto known = names.find(type);
	if (known == names.end()) {
		const std::string name = toRef(crustacean_recovery_announcement(type)).toString();
		known = names.emplace(type, SERVER_KNOBS->CLUSTER_RECOVERY_EVENT_NAME_PREFIX + name).first;
	}
	return known->second;
}
