#include "CrustaceanRebuild.h"
#include "CrustaceanFounding.h"
#include "fdbrpc/sim_validation.h"
#include "flow/genericactors.actor.h"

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
			crustaceanForceRegions(*recovery, *changes);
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

	CrustaceanMuster muster() {
		recovery->dcId_locality = localities;
		yard = makeReference<CrustaceanMusterYard>(recovery, oldLogSystem, seedServers);
		yard->addref();
		return { yard.getPtr(), SERVER_KNOBS->STORAGE_RECRUITMENT_DELAY };
	}

	CrustaceanRegency* throne(double seconds) { return new CrustaceanRegency(recovery, delay(seconds), request); }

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

	void conclude() const { changes->insert(changes->end(), yard->changes.begin(), yard->changes.end()); }

	Reference<ClusterRecoveryData> recovery;
	Reference<ILogSystem> oldLogSystem;
	std::vector<StorageServerInterface>* seedServers;
	CrustaceanTransactions* changes;
	Future<Version> popped;
	std::map<Optional<Value>, int8_t> localities{};
	Reference<CrustaceanMusterYard> yard{};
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
		    return crustaceanAnnals(shop.recovery, shop.oldLogSystem, shop.popped.get());
		},
		[](void* context) { return crustaceanAttempt([&] { Workshop::of(context).adopt(); }); },
		[](void* context) { return Workshop::of(context).muster(); },
		[](void* context, double seconds) { return Workshop::of(context).throne(seconds); },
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
