#include "CrustaceanRebuild.h"
#include "fdbrpc/sim_validation.h"
#include "flow/genericactors.actor.h"

Future<Void> readTransactionSystemState(Reference<ClusterRecoveryData> const&,
                                        Reference<ILogSystem> const&,
                                        Version const&);
Future<CrustaceanTransactions> recruitEverything(Reference<ClusterRecoveryData> const&,
                                                 std::vector<StorageServerInterface>* const&,
                                                 Reference<ILogSystem> const&);
Future<Standalone<CommitTransactionRef>> provisionalMaster(Reference<ClusterRecoveryData> const&, Future<Void> const&);
void updateConfigForForcedRecovery(Reference<ClusterRecoveryData>, CrustaceanTransactions*);

namespace {

struct Workshop {
	static Workshop& of(void* context) { return *static_cast<Workshop*>(context); }

	void begin() const {
		const auto status = RecoveryStatus::reading_transaction_system_state;
		TraceEvent(getRecoveryEventName(ClusterRecoveryEventType::CLUSTER_RECOVERY_STATE_EVENT_NAME).c_str(),
		           recovery->dbgid)
		    .detail("StatusCode", status)
		    .detail("Status", RecoveryStatus::names[status])
		    .trackLatest(recovery->clusterRecoveryStateEventHolder->trackingKey);
		recovery->hasConfiguration = false;
	}

	void apply(const Standalone<CommitTransactionRef>& change) const {
		for (const auto& mutation : change.mutations) {
			recovery->configuration.applyMutation(mutation);
		}
	}

	void force() const {
		if (recovery->forceRecovery) {
			updateConfigForForcedRecovery(recovery, changes);
		}
	}

	void adopt() {
		for (const auto& change : *changes) {
			apply(change);
		}
		force();
		debug_checkMaxRestoredVersion(UID(), recovery->lastEpochEnd, "DBRecovery");
		localities = recovery->dcId_locality;
	}

	void recruit() {
		recovery->dcId_locality = localities;
		recruits = recruitEverything(recovery, seedServers, oldLogSystem);
	}

	CrustaceanOperation* emergency(double seconds) {
		Future<Standalone<CommitTransactionRef>> provisional = provisionalMaster(recovery, delay(seconds));
		return toOperation(map(provisional, [this](const Standalone<CommitTransactionRef>& declared) {
			request = declared;
			return Void();
		}));
	}

	void announceEmergency() const {
		TraceEvent("EmergencyTransaction", recovery->dbgid).log();
		for (const auto& mutation : request.mutations) {
			TraceEvent("EmergencyTransactionMutation", recovery->dbgid)
			    .detail("MType", mutation.type)
			    .detail("P1", mutation.param1)
			    .detail("P2", mutation.param2);
		}
	}

	bool amend() const {
		announceEmergency();
		const DatabaseConfiguration former = recovery->configuration;
		const DatabaseConfiguration& original = recovery->originalConfiguration;
		recovery->configuration = original;
		apply(request);
		changes->clear();
		if (original.isValid() && recovery->configuration.usableRegions != original.usableRegions) {
			TraceEvent(SevWarnAlways, "CannotChangeUsableRegions", recovery->dbgid).log();
			recovery->configuration = original;
		} else {
			changes->push_back(request);
		}
		force();
		return recovery->configuration != former;
	}

	void conclude() const {
		const CrustaceanTransactions& recruited = recruits.get();
		changes->insert(changes->end(), recruited.begin(), recruited.end());
	}

	Reference<ClusterRecoveryData> recovery;
	Reference<ILogSystem> oldLogSystem;
	std::vector<StorageServerInterface>* seedServers;
	CrustaceanTransactions* changes;
	Future<Version> popped;
	std::map<Optional<Value>, int8_t> localities{};
	Future<CrustaceanTransactions> recruits{};
	Standalone<CommitTransactionRef> request{};
};

} // namespace

Future<Void> crustaceanRebuild(Reference<ClusterRecoveryData> recovery,
                               Reference<ILogSystem> oldLogSystem,
                               std::vector<StorageServerInterface>* seedServers,
                               CrustaceanTransactions* changes,
                               Future<Version> popped) {
	const CrustaceanWorkshop workshop{
		new Workshop{ recovery, oldLogSystem, seedServers, changes, popped },
		[](void* context) { return crustaceanAttempt([&] { Workshop::of(context).begin(); }); },
		[](void* context) { return toOperation(Workshop::of(context).popped); },
		[](void* context) {
		    const Workshop& shop = Workshop::of(context);
		    return toOperation(readTransactionSystemState(shop.recovery, shop.oldLogSystem, shop.popped.get()));
		},
		[](void* context) { return crustaceanAttempt([&] { Workshop::of(context).adopt(); }); },
		[](void* context) { return crustaceanAttempt([&] { Workshop::of(context).recruit(); }); },
		[](void* context) { return toOperation(success(Workshop::of(context).recruits)); },
		[](void* context, double seconds) { return Workshop::of(context).emergency(seconds); },
		[](void* context) { return crustaceanAsk([&] { return Workshop::of(context).amend(); }); },
		[](void* context) { return crustaceanAttempt([&] { Workshop::of(context).conclude(); }); },
		[](void* context) { delete &Workshop::of(context); },
		SERVER_KNOBS->PROVISIONAL_START_DELAY,
		SERVER_KNOBS->PROVISIONAL_DELAY_GROWTH,
		SERVER_KNOBS->PROVISIONAL_MAX_DELAY,
	};
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_rebuild(workshop, completion); });
}
