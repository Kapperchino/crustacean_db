#include "CrustaceanClusterRecovery.h"
#include "CrustaceanMinistry.h"
#include "CrustaceanEpoch.h"
#include "CrustaceanFounding.h"
#include "CrustaceanGeneration.h"
#include "CrustaceanInduction.h"
#include "CrustaceanLogRecovery.h"
#include "CrustaceanRebuild.h"
#include "CrustaceanRegistrar.h"
#include "fdbrpc/sim_validation.h"
#include "fdbserver/WaitFailure.h"
#include "flow/ProtocolVersion.h"
#include "flow/genericactors.actor.h"

namespace {

template <class Interface>
Future<Void> loss(const std::vector<Interface>& members, const Error& error) {
	ASSERT(members.size() >= 1);
	std::vector<Future<Void>> failures;
	for (const auto& member : members) {
		failures.push_back(waitFailureClient(member.waitFailure,
		                                     SERVER_KNOBS->TLOG_TIMEOUT,
		                                     -SERVER_KNOBS->TLOG_TIMEOUT / SERVER_KNOBS->SECONDS_BEFORE_NO_FAILURE_DELAY,
		                                     true));
	}
	return tagError<Void>(quorum(failures, 1), error);
}

struct Realm {
	explicit Realm(Reference<ClusterRecoveryData> recovery) : recovery(recovery) {
		recovery->addActor.send(waitFailureServer(recovery->masterInterface.waitFailure.getFuture()));
		TraceEvent(interval.begin(), recovery->dbgid).log();
	}

	static Realm& of(void* context) { return *static_cast<Realm*>(context); }

	TraceEvent event(ClusterRecoveryEventType type) const {
		return TraceEvent(getRecoveryEventName(type).c_str(), recovery->dbgid);
	}

	TraceEvent announcement(RecoveryStatus::RecoveryStatus status) const {
		TraceEvent announcement = event(ClusterRecoveryEventType::CLUSTER_RECOVERY_STATE_EVENT_NAME);
		announcement.detail("StatusCode", status).detail("Status", RecoveryStatus::names[status]);
		return announcement;
	}

	void startReading() const {
		announcement(RecoveryStatus::reading_coordinated_state)
		    .trackLatest(recovery->clusterRecoveryStateEventHolder->trackingKey);
	}

	void startLocking() const {
		const auto& state = recovery->cstate;
		announcement(RecoveryStatus::locking_coordinated_state)
		    .detail("TLogs", state.prevDBState.tLogs.size())
		    .detail("ActiveGenerations", state.myDBState.oldTLogData.size() + 1)
		    .detail("MyRecoveryCount", state.prevDBState.recoveryCount + 2)
		    .detail("ForceRecovery", recovery->forceRecovery)
		    .trackLatest(recovery->clusterRecoveryStateEventHolder->trackingKey);
		event(ClusterRecoveryEventType::CLUSTER_RECOVERY_GENERATION_EVENT_NAME)
		    .detail("ActiveGenerations", state.myDBState.oldTLogData.size() + 1)
		    .trackLatest(recovery->clusterRecoveryGenerationsEventHolder->trackingKey);
	}

	void startRecruiting() const {
		const auto& state = recovery->cstate.myDBState;
		TraceEvent("ProtocolVersionCompatibilityChecked", recovery->dbgid)
		    .detail("NewestProtocolVersion", state.newestProtocolVersion)
		    .detail("LowestCompatibleProtocolVersion", state.lowestCompatibleProtocolVersion)
		    .trackLatest(recovery->swVersionCheckedEventHolder->trackingKey);
	}

	void startCommitting() const {
		announcement(RecoveryStatus::recovery_transaction)
		    .detail("PrimaryLocality", recovery->primaryLocality)
		    .detail("DcId", recovery->masterInterface.locality.dcId())
		    .trackLatest(recovery->clusterRecoveryStateEventHolder->trackingKey);
	}

	void startWriting() const {
		ASSERT(recovery->recoveryTransactionVersion != 0);
		announcement(RecoveryStatus::writing_coordinated_state)
		    .detail("TLogList", recovery->logSystem->describe())
		    .trackLatest(recovery->clusterRecoveryStateEventHolder->trackingKey);
	}

	void startAccepting() const {
		debug_advanceMinCommittedVersion(UID(), recovery->recoveryTransactionVersion);
		if (rolledBack) {
			TraceEvent(recovery->forceRecovery ? SevWarn : SevError, "DBRecoveryDurabilityError").log();
		}
		event(ClusterRecoveryEventType::CLUSTER_RECOVERY_COMMIT_EVENT_NAME)
		    .detail("TLogs", recovery->logSystem->describe())
		    .detail("RecoveryCount", recovery->cstate.myDBState.recoveryCount)
		    .detail("RecoveryTransactionVersion", recovery->recoveryTransactionVersion);
		TraceEvent(TraceInterval(interval).end(), recovery->dbgid)
		    .detail("RecoveryTransactionVersion", recovery->recoveryTransactionVersion);
	}

	void enter(int32_t stage) const {
		static constexpr void (Realm::*announcements[])() const = {
			&Realm::startReading,   &Realm::startLocking, &Realm::startRecruiting,
			&Realm::startCommitting, &Realm::startWriting, &Realm::startAccepting,
		};
		recovery->recoveryState = RecoveryState(stage);
		(this->*announcements[stage - int32_t(RecoveryState::READING_CSTATE)])();
	}

	void inherit() const {
		const auto& state = recovery->cstate;
		auto& encryption = recovery->controllerData->encryptionAtRestMode;
		if (!state.myDBState.tLogs.empty() && encryption.canBeSet()) {
			encryption.send(state.myDBState.encryptionAtRestMode);
		}
		if (state.prevDBState.lowestCompatibleProtocolVersion > currentProtocolVersion()) {
			TraceEvent(SevWarnAlways, "IncompatibleProtocolVersion", recovery->dbgid).log();
			throw internal_error();
		}
	}

	DBCoreState claim() const {
		const DBCoreState& former = recovery->cstate.prevDBState;
		const DBCoreState& current = recovery->cstate.myDBState;
		DBCoreState next = current;
		next.recoveryCount++;
		if (former.newestProtocolVersion.isInvalid() || former.newestProtocolVersion < currentProtocolVersion()) {
			ASSERT(current.lowestCompatibleProtocolVersion.isInvalid() || !current.newestProtocolVersion.isInvalid());
			next.newestProtocolVersion = currentProtocolVersion();
			next.lowestCompatibleProtocolVersion = minCompatibleProtocolVersion;
		}
		return next;
	}

	CrustaceanOperation* lockState() {
		epochEnd = ILogSystem::recoverAndEndEpoch(oldLogSystems,
		                                          recovery->dbgid,
		                                          recovery->cstate.prevDBState,
		                                          recovery->clusterController.tlogRejoin.getFuture(),
		                                          recovery->controllerData->db.serverInfo->get().myLocality,
		                                          std::addressof(recovery->forceRecovery));
		return toOperation(crustaceanWriteGeneration(recovery->cstate, claim(), CrustaceanFinality::Interim) || epochEnd);
	}

	void startMinimumDuration() {
		minimumDuration = delay(SERVER_KNOBS->ENFORCED_MIN_RECOVERY_DURATION);
		popped = oldLogSystems->get()->getTxsPoppedVersion();
	}

	void announce() {
		const Reference<ILogSystem> predecessor = oldLogSystems->get();
		registration = predecessor ? crustaceanKeepRegistered(recovery, predecessor) : Future<Void>(Never());
		recovery->registrationTrigger.trigger();
	}

	CrustaceanOperation* rebuild() {
		const Reference<ILogSystem> predecessor = oldLogSystems->get();
		return toOperation(predecessor ? crustaceanRebuild(recovery, predecessor, &seedServers, &changes, popped)
		                               : Future<Void>(Never()));
	}

	bool settle() {
		registration.cancel();
		epochEnd.cancel();
		ASSERT_LE(recovery->commitProxies.size(), recovery->configuration.getDesiredCommitProxies());
		ASSERT_GE(recovery->commitProxies.size(), 1);
		ASSERT_LE(recovery->grvProxies.size(), recovery->configuration.getDesiredGrvProxies());
		ASSERT_GE(recovery->grvProxies.size(), 1);
		ASSERT_LE(recovery->resolvers.size(), recovery->configuration.getDesiredResolvers());
		ASSERT_GE(recovery->resolvers.size(), 1);
		return recovery->neverCreated;
	}

	void commit() {
		rolledBack = debug_checkMinRestoredVersion(UID(), recovery->lastEpochEnd, "DBRecovery", SevWarn);
		const CommitTransactionRequest request = crustaceanFound(*recovery, seedServers, changes);
		event(ClusterRecoveryEventType::CLUSTER_RECOVERY_COMMIT_EVENT_NAME).log();
		commitment = recovery->commitProxies[0].commit.tryGetReply(request);
		auto& actors = recovery->addActor;
		actors.send(recovery->logSystem->onError());
		actors.send(loss(recovery->resolvers, resolver_failed()));
		actors.send(loss(recovery->commitProxies, commit_proxy_failed()));
		actors.send(loss(recovery->grvProxies, grv_proxy_failed()));
		actors.send(reportErrors(
		    crustaceanKeepRegistered(recovery, recovery->logSystem), "UpdateRegistration", recovery->dbgid));
		recovery->registrationTrigger.trigger();
	}

	CrustaceanOperation* rehearse() {
		message = recovery->txnStateLogAdapter->getCommitMessage();
		rehearsal = recovery->txnStateStore->commit();
		return toOperation(success(message));
	}

	bool acknowledge() {
		message.get().acknowledge.send(Void());
		const bool over = rehearsal.isReady();
		message = Future<LogSystemDiskQueueAdapter::CommitMessage>();
		rehearsal = Future<Void>();
		return over;
	}

	CrustaceanOperation* confirmation() const {
		return toOperation(map(success(commitment) && crustaceanInduct(recovery),
		                       [this](const Void&) -> int64_t { return !commitment.get().isError(); }));
	}

	void trackLogs() const {
		recovery->addActor.send(crustaceanTrackLogRecovery(recovery, oldLogSystems, minimumDuration));
		debug_advanceMaxCommittedVersion(UID(), recovery->recoveryTransactionVersion);
	}

	void serve(double duration) const {
		TraceEvent((duration > 4 && !g_network->isSimulated()) ? SevWarnAlways : SevInfo,
		           getRecoveryEventName(ClusterRecoveryEventType::CLUSTER_RECOVERY_DURATION_EVENT_NAME).c_str(),
		           recovery->dbgid)
		    .detail("RecoveryDuration", duration)
		    .trackLatest(recovery->clusterRecoveryDurationEventHolder->trackingKey);
		announcement(RecoveryStatus::accepting_commits)
		    .detail("StoreType", recovery->configuration.storageServerStoreType)
		    .detail("RecoveryDuration", duration)
		    .trackLatest(recovery->clusterRecoveryStateEventHolder->trackingKey);
		event(ClusterRecoveryEventType::CLUSTER_RECOVERY_AVAILABLE_EVENT_NAME)
		    .detail("NumOfOldGensOfLogs", recovery->cstate.myDBState.oldTLogData.size())
		    .detail("AvailableAtVersion", recovery->recoveryTransactionVersion)
		    .trackLatest(recovery->clusterRecoveryAvailableEventHolder->trackingKey);
		openServices();
	}

	void openServices() const {
		recovery->addActor.send(crustaceanRelocateCoordinators(recovery));
		const Database database = openDBOnServer(recovery->dbInfo, TaskPriority::DefaultEndpoint, LockAware::True);
		recovery->addActor.send(crustaceanWatchConfiguration(recovery, database));
		if (recovery->configuration.backupWorkerEnabled) {
			recovery->addActor.send(crustaceanRecruitBackupWorkers(recovery, database));
		} else {
			recovery->logSystem->setOldestBackupEpoch(recovery->cstate.myDBState.recoveryCount);
		}
	}

	Reference<ClusterRecoveryData> recovery;
	TraceInterval interval{ "ClusterRecovery" };
	Reference<AsyncVar<Reference<ILogSystem>>> oldLogSystems = makeReference<AsyncVar<Reference<ILogSystem>>>();
	Future<Void> epochEnd;
	std::vector<StorageServerInterface> seedServers;
	CrustaceanTransactions changes;
	Future<Void> logChanges, minimumDuration;
	Future<Version> popped;
	Future<Void> registration;
	bool rolledBack = false;
	Future<ErrorOr<CommitID>> commitment;
	Future<LogSystemDiskQueueAdapter::CommitMessage> message;
	Future<Void> rehearsal;
};

} // namespace

Future<Void> crustaceanRecover(Reference<ClusterRecoveryData> recovery) {
	const CrustaceanRealm realm{
		new Realm(recovery),
		[](void* context, int32_t stage) { return crustaceanAttempt([&] { Realm::of(context).enter(stage); }); },
		[](void* context) { return toOperation(crustaceanReadGeneration(Realm::of(context).recovery->cstate)); },
		[](void* context) { return crustaceanAttempt([&] { Realm::of(context).inherit(); }); },
		[](void* context) {
		    const auto& generations = Realm::of(context).recovery->cstate.myDBState.oldTLogData;
		    return toOperation(crustaceanHoldForOldGenerations(generations.size()));
		},
		[](void* context) { return crustaceanBegin([&] { return Realm::of(context).lockState(); }); },
		[](void* context) -> int32_t { return Realm::of(context).oldLogSystems->get().isValid(); },
		[](void* context) { return toOperation(Realm::of(context).oldLogSystems->onChange()); },
		[](void* context) {
		    return crustaceanAttempt([&] {
			    Realm& realm = Realm::of(context);
			    realm.logChanges = crustaceanRelayDisturbances(realm.recovery, realm.oldLogSystems->get());
		    });
		},
		[](void* context) { return crustaceanAttempt([&] { Realm::of(context).startMinimumDuration(); }); },
		[](void* context) { return crustaceanAttempt([&] { Realm::of(context).announce(); }); },
		[](void* context) { return crustaceanBegin([&] { return Realm::of(context).rebuild(); }); },
		[](void* context) { return toOperation(Realm::of(context).registration); },
		[](void* context) { return toOperation(Realm::of(context).epochEnd); },
		[](void* context) { return crustaceanAsk([&] { return Realm::of(context).settle(); }); },
		[](void* context) { return crustaceanAttempt([&] { Realm::of(context).commit(); }); },
		[](void* context) { return crustaceanBegin([&] { return Realm::of(context).rehearse(); }); },
		[](void* context) -> int32_t { return Realm::of(context).rehearsal.isReady(); },
		[](void* context) -> int32_t { return Realm::of(context).acknowledge(); },
		[](void* context) { return crustaceanBegin([&] { return Realm::of(context).confirmation(); }); },
		[](void* context) { return crustaceanAttempt([&] { Realm::of(context).trackLogs(); }); },
		[](void* context) { return toOperation(Realm::of(context).recovery->cstateUpdated.getFuture()); },
		[](void* context, double duration) { return crustaceanAttempt([&] { Realm::of(context).serve(duration); }); },
		[](void* context) { delete &Realm::of(context); },
	};
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_recover(realm, completion); });
}
