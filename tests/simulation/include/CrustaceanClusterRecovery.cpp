#include "CrustaceanClusterRecovery.h"
#include "CrustaceanEpoch.h"
#include "CrustaceanGeneration.h"
#include "CrustaceanLogRecovery.h"
#include "CrustaceanRebuild.h"
#include "CrustaceanRegistrar.h"
#include "fdbclient/BackupAgent.actor.h"
#include "fdbclient/SystemData.h"
#include "fdbrpc/sim_validation.h"
#include "fdbserver/ApplyMetadataMutation.h"
#include "fdbserver/WaitFailure.h"
#include "flow/ProtocolVersion.h"
#include "flow/genericactors.actor.h"

Future<Void> triggerUpdates(Reference<ClusterRecoveryData> const&, Reference<ILogSystem> const&);
Future<Void> discardCommit(IKeyValueStore* const&, LogSystemDiskQueueAdapter* const&);
Future<Void> sendInitialCommitToResolvers(Reference<ClusterRecoveryData> const&);
Future<Void> changeCoordinators(Reference<ClusterRecoveryData> const&);
Future<Void> configurationMonitor(Reference<ClusterRecoveryData> const&, Database const&);
Future<Void> recruitBackupWorkers(Reference<ClusterRecoveryData> const&, Database const&);
Future<Void> waitCommitProxyFailure(std::vector<CommitProxyInterface> const&);
Future<Void> waitGrvProxyFailure(std::vector<GrvProxyInterface> const&);
Future<Void> waitResolverFailure(std::vector<ResolverInterface> const&);

namespace {

class RecoveryTransaction : NonCopyable {
public:
	explicit RecoveryTransaction(ClusterRecoveryData& recovery)
	  : recovery(recovery), arena(request.arena), transaction(request.transaction) {
		request.flags = request.flags | CommitTransactionRequest::FLAG_IS_LOCK_AWARE;
	}

	void continueFrom(Version lastEpochEnd) {
		const Optional<Value> snapshot = recovery.txnStateStore->readValue(writeRecoveryKey).get();
		TraceEvent(getRecoveryEventName(ClusterRecoveryEventType::CLUSTER_RECOVERY_SNAPSHOT_CHECK_EVENT_NAME).c_str())
		    .detail("SnapRecoveryFlag", snapshot.present() ? snapshot.get().toString() : "N/A")
		    .detail("LastEpochEnd", lastEpochEnd);
		if (snapshot.present()) {
			TraceEvent(
			    getRecoveryEventName(ClusterRecoveryEventType::CLUSTER_RECOVERY_PAUSE_AGENT_BACKUP_EVENT_NAME).c_str())
			    .log();
			transaction.set(arena, snapshotEndVersionKey, encoded(lastEpochEnd));
			transaction.set(arena, FileBackupAgent::getPauseKey(), StringRef());
			transaction.clear(arena, singleKeyRange(writeRecoveryKey));
		}
		if (recovery.forceRecovery) {
			transaction.set(arena, killStorageKey, encoded(recovery.safeLocality));
		}
		transaction.set(arena, lastEpochEndKey, encoded(lastEpochEnd));
		if (recovery.forceRecovery) {
			transaction.set(arena, rebootWhenDurableKey, StringRef());
			transaction.set(arena, moveKeysLockOwnerKey, encoded(deterministicRandom()->randomUniqueID()));
		}
	}

	void begin(const std::vector<StorageServerInterface>& seedServers) {
		seedShardServers(arena, transaction, seedServers);
	}

	void adopt(const Standalone<CommitTransactionRef>& change) {
		transaction.mutations.append_deep(arena, change.mutations.begin(), change.mutations.size());
		transaction.write_conflict_ranges.append_deep(
		    arena, change.write_conflict_ranges.begin(), change.write_conflict_ranges.size());
	}

	void describeCluster() {
		const std::string coordinators = recovery.coordinators.ccr->getConnectionString().toString();
		transaction.set(arena, primaryLocalityKey, encoded(recovery.primaryLocality));
		transaction.set(arena, backupVersionKey, backupVersionValue);
		const Optional<Value> former = recovery.txnStateStore->readValue(coordinatorsKey).get();
		if (former.present() && former.get() != coordinators) {
			transaction.set(arena, previousCoordinatorsKey, former.get());
		}
		transaction.set(arena, coordinatorsKey, coordinators);
		transaction.set(arena, logsKey, recovery.logSystem->getLogsValue());
		const auto& home = recovery.controllerData->clusterControllerDcId;
		transaction.set(arena, primaryDatacenterKey, home.present() ? StringRef(home.get()) : StringRef());
		transaction.clear(arena, tLogDatacentersKeys);
		listDatacenters(recovery.primaryDcId);
		if (recovery.configuration.usableRegions > 1) {
			listDatacenters(recovery.remoteDcIds);
		}
	}

	CommitTransactionRequest finish() {
		applyMetadataMutations(SpanContext(),
		                       recovery.dbgid,
		                       arena,
		                       transaction.mutations.slice(0, transaction.mutations.size()),
		                       recovery.txnStateStore);
		transaction.read_snapshot = recovery.recoveryTransactionVersion;
		return request;
	}

private:
	template <class T>
	static Value encoded(const T& value) {
		return BinaryWriter::toValue(value, Unversioned());
	}

	void listDatacenters(const std::vector<Optional<Key>>& datacenters) {
		for (const auto& datacenter : datacenters) {
			transaction.set(arena, tLogDatacentersKeyFor(datacenter), StringRef());
		}
	}

	ClusterRecoveryData& recovery;
	CommitTransactionRequest request;
	Arena& arena;
	CommitTransactionRef& transaction;
};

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

	CommitTransactionRequest transaction() const {
		RecoveryTransaction transaction(*recovery);
		if (recovery->lastEpochEnd != 0) {
			transaction.continueFrom(recovery->lastEpochEnd);
		} else {
			transaction.begin(seedServers);
		}
		for (const auto& change : changes) {
			transaction.adopt(change);
		}
		transaction.describeCluster();
		return transaction.finish();
	}

	void commit() {
		rolledBack = debug_checkMinRestoredVersion(UID(), recovery->lastEpochEnd, "DBRecovery", SevWarn);
		const CommitTransactionRequest request = transaction();
		event(ClusterRecoveryEventType::CLUSTER_RECOVERY_COMMIT_EVENT_NAME).log();
		commitment = recovery->commitProxies[0].commit.tryGetReply(request);
		auto& actors = recovery->addActor;
		actors.send(recovery->logSystem->onError());
		actors.send(waitResolverFailure(recovery->resolvers));
		actors.send(waitCommitProxyFailure(recovery->commitProxies));
		actors.send(waitGrvProxyFailure(recovery->grvProxies));
		actors.send(reportErrors(
		    crustaceanKeepRegistered(recovery, recovery->logSystem), "UpdateRegistration", recovery->dbgid));
		recovery->registrationTrigger.trigger();
	}

	CrustaceanOperation* confirmation() const {
		return toOperation(map(success(commitment) && sendInitialCommitToResolvers(recovery),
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
		recovery->addActor.send(changeCoordinators(recovery));
		const Database database = openDBOnServer(recovery->dbInfo, TaskPriority::DefaultEndpoint, LockAware::True);
		recovery->addActor.send(configurationMonitor(recovery, database));
		if (recovery->configuration.backupWorkerEnabled) {
			recovery->addActor.send(recruitBackupWorkers(recovery, database));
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
			    realm.logChanges = triggerUpdates(realm.recovery, realm.oldLogSystems->get());
		    });
		},
		[](void* context) { return crustaceanAttempt([&] { Realm::of(context).startMinimumDuration(); }); },
		[](void* context) { return crustaceanAttempt([&] { Realm::of(context).announce(); }); },
		[](void* context) { return crustaceanBegin([&] { return Realm::of(context).rebuild(); }); },
		[](void* context) { return toOperation(Realm::of(context).registration); },
		[](void* context) { return toOperation(Realm::of(context).epochEnd); },
		[](void* context) { return crustaceanAsk([&] { return Realm::of(context).settle(); }); },
		[](void* context) { return crustaceanAttempt([&] { Realm::of(context).commit(); }); },
		[](void* context) {
		    const auto& data = *Realm::of(context).recovery;
		    return toOperation(discardCommit(data.txnStateStore, data.txnStateLogAdapter));
		},
		[](void* context) { return crustaceanBegin([&] { return Realm::of(context).confirmation(); }); },
		[](void* context) { return crustaceanAttempt([&] { Realm::of(context).trackLogs(); }); },
		[](void* context) { return toOperation(Realm::of(context).recovery->cstateUpdated.getFuture()); },
		[](void* context, double duration) { return crustaceanAttempt([&] { Realm::of(context).serve(duration); }); },
		[](void* context) { delete &Realm::of(context); },
	};
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_recover(realm, completion); });
}
