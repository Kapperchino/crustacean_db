#include "CrustaceanRegistrar.h"
#include "flow/genericactors.actor.h"

Future<Void> updateLogsValue(Reference<ClusterRecoveryData> const&, Database const&);
Future<Void> sendMasterRegistration(ClusterRecoveryData*,
                                    LogSystemConfig const&,
                                    std::vector<CommitProxyInterface>,
                                    std::vector<GrvProxyInterface>,
                                    std::vector<ResolverInterface>,
                                    DBRecoveryCount,
                                    std::vector<UID>);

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
		return toOperation(sendMasterRegistration(
		    recovery.getPtr(),
		    logSystem->getLogSystemConfig(),
		    permanent ? recovery->commitProxies : recovery->provisionalCommitProxies,
		    permanent ? recovery->grvProxies : recovery->provisionalGrvProxies,
		    recovery->resolvers,
		    state.myDBState.recoveryCount,
		    permanent ? std::vector<UID>() : state.prevDBState.getPriorCommittedLogServers()));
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
		    registry.logsKey = updateLogsValue(registry.recovery, registry.database);
		},
		[](void* context, int32_t proxies) {
		    return crustaceanBegin([&] { return Registry::of(context).enroll(Proxies(proxies)); });
		},
		[](void* context) { delete &Registry::of(context); },
	};
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_keep_registered(registry, completion); });
}
