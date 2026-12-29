#include "CrustaceanGeneration.h"
#include "CrustaceanLogRecovery.h"

namespace {

class LogKeeper : NonCopyable {
public:
	LogKeeper(Reference<ClusterRecoveryData> recovery,
	          Reference<AsyncVar<Reference<ILogSystem>>> oldLogSystems,
	          Future<Void> minimum)
	  : recovery(recovery), oldLogSystems(oldLogSystems), minimum(minimum),
	    recoveryCount(recovery->cstate.myDBState.recoveryCount + 1),
	    encryption(recovery->configuration.encryptionAtRestMode), configuration(recovery->configuration) {
		TraceEvent(SevDebug, "CREncryptionAtRestMode").detail("Mode", encryption.toString());
	}

	CrustaceanSurvey survey() {
		state = DBCoreState();
		recovery->logSystem->purgeOldRecoveredGenerations();
		recovery->logSystem->toCoreState(state);
		state.recoveryCount = recoveryCount;
		state.encryptionAtRestMode = encryption;
		Future<Void> changed = recovery->logSystem->onCoreStateChanged();
		ASSERT(state.tLogs[0].tLogWriteAntiQuorum == configuration.tLogWriteAntiQuorum &&
		       state.tLogs[0].tLogReplicationFactor == configuration.tLogReplicationFactor);
		return { error_code_success,
			     { state.tLogs.size(), uint64_t(expectedLogSets()), state.oldTLogData.size() },
			     toOperation(changed) };
	}

	CrustaceanOperation* write(CrustaceanFinality finality) {
		TraceEvent("TrackTlogRecovery")
		    .detail("FinalUpdate", finality == CrustaceanFinality::Final)
		    .detail("NewState.tlogs", state.tLogs.size())
		    .detail("NewState.OldTLogs", state.oldTLogData.size())
		    .detail("NewState.EncryptionAtRestMode", state.encryptionAtRestMode.toString())
		    .detail("Expected.tlogs", expectedLogSets())
		    .detail("RecoveryCount", state.recoveryCount);
		return toOperation(crustaceanWriteGeneration(recovery->cstate, state, finality));
	}

	void declareDurable() {
		if (recovery->cstateUpdated.canBeSet()) {
			recovery->cstateUpdated.send(Void());
		}
	}

	CrustaceanOperation* minimumDuration() { return toOperation(minimum); }

	void releaseOldLogs() {
		recovery->logSystem->coreStateWritten(state);
		if (recovery->recoveryReadyForCommits.canBeSet()) {
			recovery->recoveryReadyForCommits.send(Void());
		}
	}

	int32_t stage() const { return int32_t(recovery->recoveryState); }

	void advance(RecoveryState stage) {
		recovery->recoveryState = stage;
		announce(stage);
		if (stage == RecoveryState::FULLY_RECOVERED) {
			TraceEvent(getRecoveryEventName(ClusterRecoveryEventType::CLUSTER_RECOVERY_GENERATION_EVENT_NAME).c_str(),
			           recovery->dbgid)
			    .detail("ActiveGenerations", 1)
			    .trackLatest(recovery->clusterRecoveryGenerationsEventHolder->trackingKey);
		}
	}

	void registerRecovery() { recovery->registrationTrigger.trigger(); }

	void retire() {
		oldLogSystems->get()->stopRejoins();
		auto rejoins = recovery->clusterController.tlogRejoin.getFuture();
		while (rejoins.isReady()) {
			const TLogRejoinRequest request = rejoins.pop();
			TraceEvent(SevDebug, "TLogRejoinRequestHandler")
			    .detail("MasterLifeTime", recovery->dbInfo->get().masterLifetime.toString());
			request.reply.send(true);
		}
	}

private:
	int expectedLogSets() const {
		return configuration.expectedLogSets(recovery->primaryDcId.size() ? recovery->primaryDcId[0] : Optional<Key>());
	}

	static RecoveryStatus::RecoveryStatus status(RecoveryState stage) {
		switch (stage) {
		case RecoveryState::FULLY_RECOVERED:
			return RecoveryStatus::fully_recovered;
		case RecoveryState::STORAGE_RECOVERED:
			return RecoveryStatus::storage_recovered;
		default:
			return RecoveryStatus::all_logs_recruited;
		}
	}

	void announce(RecoveryState stage) {
		TraceEvent(getRecoveryEventName(ClusterRecoveryEventType::CLUSTER_RECOVERY_STATE_EVENT_NAME).c_str(),
		           recovery->dbgid)
		    .detail("StatusCode", status(stage))
		    .detail("Status", RecoveryStatus::names[status(stage)])
		    .trackLatest(recovery->clusterRecoveryStateEventHolder->trackingKey);
	}

	Reference<ClusterRecoveryData> recovery;
	Reference<AsyncVar<Reference<ILogSystem>>> oldLogSystems;
	Future<Void> minimum;
	DBRecoveryCount recoveryCount;
	EncryptionAtRestMode encryption;
	DatabaseConfiguration configuration;
	DBCoreState state;
};

LogKeeper& keeper(void* context) {
	return *static_cast<LogKeeper*>(context);
}

} // namespace

Future<Void> crustaceanTrackLogRecovery(Reference<ClusterRecoveryData> recovery,
                                        Reference<AsyncVar<Reference<ILogSystem>>> oldLogSystems,
                                        Future<Void> minimumDuration) {
	const CrustaceanLogKeeper raw{
		new LogKeeper(recovery, oldLogSystems, minimumDuration),
		[](void* context) {
		    CrustaceanSurvey survey{};
		    survey.code = crustaceanAttempt([&] { survey = keeper(context).survey(); });
		    return survey;
		},
		[](void* context, int32_t finality) { return keeper(context).write(CrustaceanFinality(finality)); },
		[](void* context) { keeper(context).declareDurable(); },
		[](void* context) { return keeper(context).minimumDuration(); },
		[](void* context) { return crustaceanAttempt([&] { keeper(context).releaseOldLogs(); }); },
		[](void* context) { return keeper(context).stage(); },
		[](void* context, int32_t stage) { keeper(context).advance(RecoveryState(stage)); },
		[](void* context) { keeper(context).registerRecovery(); },
		[](void* context) { keeper(context).retire(); },
		[](void* context) { delete &keeper(context); },
	};
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_track_log_recovery(raw, completion); });
}
