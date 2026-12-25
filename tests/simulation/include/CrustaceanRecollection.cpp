#include "CrustaceanRecollection.h"
#include "CrustaceanBackup.h"
#include "CrustaceanFounding.h"
#include "fdbclient/MetaclusterRegistration.h"
#include "fdbclient/SystemData.h"
#include "fdbserver/ClusterController.actor.h"
#include "fdbserver/LogSystemDiskQueueAdapter.h"
#include "flow/genericactors.actor.h"

struct CrustaceanAnnalsRegions {
	int8_t primary, secondary;
};

struct CrustaceanBounds {
	int32_t hasEpoch;
	int64_t epoch, end, next;
};

class CrustaceanAnnals : NonCopyable {
public:
	CrustaceanAnnals(Reference<ClusterRecoveryData> recovery, Reference<ILogSystem> oldLogSystem, Version popped)
	  : recovery(recovery), oldLogSystem(oldLogSystem), popped(popped) {}

	CrustaceanAnnalsRegions regions() const {
		const auto locality =
		    oldLogSystem->getLogSystemConfig().getLocalityForDcId(recovery->masterInterface.locality.dcId());
		return { locality.first, locality.second };
	}

	Version committed() const { return oldLogSystem->getKnownCommittedVersion(); }

	void observe(const CrustaceanAnnalsRegions& regions, Version committed) const {
		peeked->set(PeekTxsInfo(regions.primary, regions.secondary, committed));
		TraceEvent("UpdatedLocalityForDcId")
		    .detail("DcId", recovery->masterInterface.locality.dcId())
		    .detail("Locality0", regions.primary)
		    .detail("Locality1", regions.secondary)
		    .detail("Version", committed);
	}

	Future<Void> relocation() const {
		return oldLogSystem->onLogSystemConfigChange() || oldLogSystem->onKnownCommittedVersionChange();
	}

	void open() const {
		const Future<EncryptionAtRestMode> mode = recovery->controllerData->encryptionAtRestMode.getFuture();
		const bool encrypted = mode.isReady() && mode.get().isEncryptionEnabled();
		if (recovery->txnStateStore) {
			recovery->txnStateStore->close();
		}
		recovery->txnStateLogAdapter = openDiskQueueAdapter(oldLogSystem, peeked, popped);
		recovery->txnStateStore = keyValueStoreLogSystem(recovery->txnStateLogAdapter,
		                                                 recovery->dbInfo,
		                                                 recovery->dbgid,
		                                                 recovery->memoryLimit,
		                                                 false,
		                                                 false,
		                                                 true,
		                                                 encrypted);
		recovery->versionEpoch.reset();
	}

	Version end() const { return oldLogSystem->getEnd() - 1; }

	void settle(const CrustaceanBounds& bounds) const {
		recovery->versionEpoch = bounds.hasEpoch ? Optional<int64_t>(bounds.epoch) : Optional<int64_t>();
		recovery->lastEpochEnd = bounds.end;
		recovery->recoveryTransactionVersion = bounds.next;
		TraceEvent(getRecoveryEventName(ClusterRecoveryEventType::CLUSTER_RECOVERY_RECOVERING_EVENT_NAME).c_str(),
		           recovery->dbgid)
		    .detail("LastEpochEnd", bounds.end)
		    .detail("RecoveryTransactionVersion", bounds.next);
	}

	Future<Void> configure() const {
		return map(recovery->txnStateStore->readRange(configKeys), [this](const RangeResult& rows) {
			recovery->configuration.fromKeyValues(rows.castTo<VectorRef<KeyValueRef>>());
			recovery->originalConfiguration = recovery->configuration;
			recovery->hasConfiguration = true;
			TraceEvent(getRecoveryEventName(ClusterRecoveryEventType::CLUSTER_RECOVERY_RECOVERED_EVENT_NAME).c_str(),
			           recovery->dbgid)
			    .setMaxEventLength(11000)
			    .setMaxFieldLength(10000)
			    .detail("Conf", recovery->configuration.toString())
			    .trackLatest(recovery->recoveredConfigEventHolder->trackingKey);
			return Void();
		});
	}

	void populate(const CrustaceanDomicile* domiciles, size_t count) const {
		recovery->dcId_locality.clear();
		std::for_each(domiciles, domiciles + count, [&](const CrustaceanDomicile& domicile) {
			const Optional<Value> datacenter =
			    domicile.dataCenter.first ? Optional<Value>(Value(toRef(domicile.dataCenter))) : Optional<Value>();
			recovery->dcId_locality[datacenter] = domicile.locality;
		});
	}

	CrustaceanMandate mandate() const {
		if (recovery->forceRecovery) {
			recovery->safeLocality = oldLogSystem->getLogSystemConfig().tLogs[0].locality;
		}
		return crustaceanMandate(*recovery);
	}

	void list(const CrustaceanBackupTag* tags, size_t count) const {
		recovery->allTags.clear();
		std::for_each(tags, tags + count, [&](const CrustaceanBackupTag& tag) {
			recovery->allTags.push_back(Tag(tag.locality, tag.id));
		});
	}

	Future<Void> enterMetacluster() const {
		return map(recovery->txnStateStore->readValue(metacluster::metadata::metaclusterRegistration().key),
		           [this](const Optional<Value>& stored) {
			           enlist(MetaclusterRegistrationEntry::decode(stored));
			           return Void();
		           });
	}

	void conclude() const {
		recovery->txnStateLogAdapter->setNextVersion(oldLogSystem->getEnd());
		TraceEvent("RTSSComplete", recovery->dbgid).log();
	}

	const Reference<ClusterRecoveryData> recovery;

private:
	void enlist(const Optional<MetaclusterRegistrationEntry>& registration) const {
		auto& database = recovery->controllerData->db;
		Optional<ClusterName> metaclusterName, clusterName;
		Optional<UID> metaclusterId, clusterId;
		database.metaclusterRegistration = registration;
		database.clusterType = ClusterType::STANDALONE;
		if (registration.present()) {
			database.clusterType = registration.get().clusterType;
			metaclusterName = registration.get().metaclusterName;
			metaclusterId = registration.get().metaclusterId;
		}
		if (database.clusterType == ClusterType::METACLUSTER_DATA) {
			clusterName = registration.get().name;
			clusterId = registration.get().id;
		}
		database.metaclusterName = metaclusterName;
		TraceEvent("MetaclusterMetadata")
		    .detail("ClusterType", clusterTypeToString(database.clusterType))
		    .detail("MetaclusterName", metaclusterName)
		    .detail("MetaclusterId", metaclusterId)
		    .detail("DataClusterName", clusterName)
		    .detail("DataClusterId", clusterId)
		    .trackLatest(recovery->metaclusterEventHolder->trackingKey);
	}

	const Reference<ILogSystem> oldLogSystem;
	const Version popped;
	const Reference<AsyncVar<PeekTxsInfo>> peeked = makeReference<AsyncVar<PeekTxsInfo>>(
	    PeekTxsInfo(tagLocalityInvalid, tagLocalityInvalid, invalidVersion));
};

CrustaceanAnnals* crustaceanAnnals(Reference<ClusterRecoveryData> recovery,
                                   Reference<ILogSystem> oldLogSystem,
                                   Version popped) {
	return new CrustaceanAnnals(recovery, oldLogSystem, popped);
}

extern "C" {
void crustacean_annals_drop(CrustaceanAnnals* annals) {
	delete annals;
}
CrustaceanAnnalsRegions crustacean_annals_regions(CrustaceanAnnals* annals) {
	return annals->regions();
}
int64_t crustacean_annals_committed(CrustaceanAnnals* annals) {
	return annals->committed();
}
void crustacean_annals_observe(CrustaceanAnnals* annals, CrustaceanAnnalsRegions regions, int64_t committed) {
	annals->observe(regions, committed);
}
CrustaceanOperation* crustacean_annals_relocation(CrustaceanAnnals* annals) {
	return toOperation(annals->relocation());
}
CrustaceanOutcome crustacean_annals_open(CrustaceanAnnals* annals) {
	return attempted([&] { annals->open(); });
}
IKeyValueStore* crustacean_annals_store(CrustaceanAnnals* annals) {
	return annals->recovery->txnStateStore;
}
double crustacean_annals_elapsed(CrustaceanAnnals*) {
	return g_network->timer() * SERVER_KNOBS->VERSIONS_PER_SECOND;
}
int64_t crustacean_annals_end(CrustaceanAnnals* annals) {
	return annals->end();
}
int64_t crustacean_annals_gap(CrustaceanAnnals* annals) {
	return annals->recovery->forceRecovery ? SERVER_KNOBS->MAX_VERSIONS_IN_FLIGHT_FORCED
	                                       : SERVER_KNOBS->MAX_VERSIONS_IN_FLIGHT;
}
void crustacean_annals_settle(CrustaceanAnnals* annals, CrustaceanBounds bounds) {
	annals->settle(bounds);
}
CrustaceanOperation* crustacean_annals_configure(CrustaceanAnnals* annals) {
	return toOperation(guarded([&] { return annals->configure(); }));
}
void crustacean_annals_populate(CrustaceanAnnals* annals, const CrustaceanDomicile* domiciles, size_t count) {
	annals->populate(domiciles, count);
}
CrustaceanOutcome crustacean_annals_mandate(CrustaceanAnnals* annals, CrustaceanMandate* mandate) {
	return attempted([&] { *mandate = annals->mandate(); });
}
void crustacean_annals_list(CrustaceanAnnals* annals, const CrustaceanBackupTag* tags, size_t count) {
	annals->list(tags, count);
}
CrustaceanOperation* crustacean_annals_enter_metacluster(CrustaceanAnnals* annals) {
	return toOperation(guarded([&] { return annals->enterMetacluster(); }));
}
void crustacean_annals_conclude(CrustaceanAnnals* annals) {
	annals->conclude();
}
}
