#include "CrustaceanRegistrar.h"
#include "CrustaceanMinistry.h"
#include "flow/genericactors.actor.h"

namespace {

enum Standing : int32_t { Unrecorded, Recorded, Serving };
enum class Proxies : int32_t { Provisional, Permanent };

struct Registry {
	static Registry& of(void* context) { return *static_cast<Registry*>(context); }

	void announce() const {
		const LogSystemConfig config = logSystem->getLogSystemConfig();
		TraceEvent("UpdateRegistration", recovery->dbgid)
		    .detail("RecoveryCount", recovery->cstate.myDBState.recoveryCount)
		    .detail("OldestBackupEpoch", config.oldestBackupEpoch)
		    .detail("Logs", describe(config.tLogs))
		    .detail("OldGenerations", config.oldTLogs.size())
		    .detail("CStateUpdated", recovery->cstateUpdated.isSet())
		    .detail("RecoveryTxnVersion", recovery->recoveryTransactionVersion)
		    .detail("LastEpochEnd", recovery->lastEpochEnd);
	}

	int32_t standing() const {
		const bool serving = recovery->recoveryState >= RecoveryState::ACCEPTING_COMMITS;
		return !recovery->cstateUpdated.isSet() ? Unrecorded : serving ? Serving : Recorded;
	}

	CrustaceanOperation* enroll(Proxies proxies) const {
		const bool permanent = proxies == Proxies::Permanent;
		auto& state = recovery->cstate;
		RegisterMasterRequest request;
		request.id = recovery->masterInterface.id();
		request.mi = recovery->masterInterface.locality;
		request.logSystemConfig = logSystem->getLogSystemConfig();
		request.commitProxies = permanent ? recovery->commitProxies : recovery->provisionalCommitProxies;
		request.grvProxies = permanent ? recovery->grvProxies : recovery->provisionalGrvProxies;
		request.resolvers = recovery->resolvers;
		request.recoveryCount = state.myDBState.recoveryCount;
		if (recovery->hasConfiguration) {
			request.configuration = recovery->configuration;
		}
		request.registrationCount = ++recovery->registrationCount;
		request.priorCommittedLogServers =
		    permanent ? std::vector<UID>() : state.prevDBState.getPriorCommittedLogServers();
		request.recoveryState = recovery->recoveryState;
		request.recoveryStalled = recovery->recruitmentStalled->get();
		return toOperation(brokenPromiseToNever(recovery->clusterController.registerMaster.getReply(request)));
	}

	Reference<ClusterRecoveryData> recovery;
	Reference<ILogSystem> logSystem;
	Database database;
	Future<Void> summons{}, logsKey{};
};

} // namespace

Future<Void> crustaceanKeepRegistered(Reference<ClusterRecoveryData> recovery, Reference<ILogSystem> logSystem) {
	const CrustaceanReignRegistry registry{
		new Registry{ recovery, logSystem, openDBOnServer(recovery->dbInfo, TaskPriority::DefaultEndpoint, LockAware::True) },
		[](void* context) {
		    Registry& registry = Registry::of(context);
		    registry.summons = registry.recovery->registrationTrigger.onTrigger();
		},
		[](void* context) { return toOperation(Registry::of(context).summons); },
		[](void* context) { return crustaceanAttempt([&] { Registry::of(context).announce(); }); },
		[](void* context) { return Registry::of(context).standing(); },
		[](void* context) {
		    Registry& registry = Registry::of(context);
		    registry.logsKey = crustaceanPublishLogs(registry.recovery, registry.database);
		},
		[](void* context, int32_t proxies) {
		    return crustaceanBegin([&] { return Registry::of(context).enroll(Proxies(proxies)); });
		},
		[](void* context) { delete &Registry::of(context); },
	};
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_keep_registered(registry, completion); });
}
