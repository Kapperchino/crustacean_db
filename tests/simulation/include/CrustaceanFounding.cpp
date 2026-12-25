#include "CrustaceanFounding.h"
#include "CrustaceanMetadata.h"
#include "fdbclient/BackupAgent.actor.h"
#include "fdbclient/ManagementAPI.actor.h"
#include "fdbclient/SystemData.h"
#include "fdbserver/ApplyMetadataMutation.h"
#include "flow/ProtocolVersion.h"

struct CrustaceanRealmDetails {
	int8_t locality;
	int32_t spansRegions;
	CrustaceanKey coordinators, logs, home;
};

struct CrustaceanProvince {
	CrustaceanKey dataCenter;
	int32_t priority;
};

struct CrustaceanProvinces {
	const CrustaceanProvince* first;
	size_t count;
};

class CrustaceanScribe;

extern "C" {
CrustaceanOutcome crustacean_found(CrustaceanScribe*, int64_t epochEnd, CrustaceanMandate);
void crustacean_coerce(CrustaceanKey home, CrustaceanProvinces, CrustaceanCollector<int32_t> priorities);
}

namespace {

CrustaceanKey toLabel(const Optional<Key>& label) {
	return label.present() ? toCrustacean(label.get()) : CrustaceanKey{ nullptr, 0 };
}

#ifdef CRUSTACEAN_SHADOW
template <class T>
Value encoded(const T& value) {
	return BinaryWriter::toValue(value, Unversioned());
}

UID ownerIn(const CommitTransactionRef& transaction) {
	for (const auto& mutation : transaction.mutations) {
		if (mutation.param1 == moveKeysLockOwnerKey) {
			return BinaryReader::fromStringRef<UID>(mutation.param2, Unversioned());
		}
	}
	return UID();
}

Standalone<CommitTransactionRef> upstreamTransaction(const ClusterRecoveryData& recovery,
                                                     const Standalone<CommitTransactionRef>& seeds,
                                                     const CrustaceanTransactions& changes,
                                                     const UID& owner) {
	Standalone<CommitTransactionRef> tr(seeds);
	Arena& arena = tr.arena();
	if (recovery.lastEpochEnd != 0) {
		if (recovery.txnStateStore->readValue(writeRecoveryKey).get().present()) {
			tr.set(arena, snapshotEndVersionKey, encoded(recovery.lastEpochEnd));
			tr.set(arena, FileBackupAgent::getPauseKey(), StringRef());
			tr.clear(arena, singleKeyRange(writeRecoveryKey));
		}
		if (recovery.forceRecovery) {
			tr.set(arena, killStorageKey, encoded(recovery.safeLocality));
		}
		tr.set(arena, lastEpochEndKey, encoded(recovery.lastEpochEnd));
		if (recovery.forceRecovery) {
			tr.set(arena, rebootWhenDurableKey, StringRef());
			tr.set(arena, moveKeysLockOwnerKey, encoded(owner));
		}
	}
	for (const auto& change : changes) {
		tr.mutations.append_deep(arena, change.mutations.begin(), change.mutations.size());
		tr.write_conflict_ranges.append_deep(
		    arena, change.write_conflict_ranges.begin(), change.write_conflict_ranges.size());
	}
	const std::string coordinators = recovery.coordinators.ccr->getConnectionString().toString();
	tr.set(arena, primaryLocalityKey, encoded(recovery.primaryLocality));
	tr.set(arena, backupVersionKey, backupVersionValue);
	const Optional<Value> former = recovery.txnStateStore->readValue(coordinatorsKey).get();
	if (former.present() && former.get() != coordinators) {
		tr.set(arena, previousCoordinatorsKey, former.get());
	}
	tr.set(arena, coordinatorsKey, coordinators);
	tr.set(arena, logsKey, recovery.logSystem->getLogsValue());
	const auto& home = recovery.controllerData->clusterControllerDcId;
	tr.set(arena, primaryDatacenterKey, home.present() ? StringRef(home.get()) : StringRef());
	tr.clear(arena, tLogDatacentersKeys);
	for (const auto& datacenter : recovery.primaryDcId) {
		tr.set(arena, tLogDatacentersKeyFor(datacenter), StringRef());
	}
	if (recovery.configuration.usableRegions > 1) {
		for (const auto& datacenter : recovery.remoteDcIds) {
			tr.set(arena, tLogDatacentersKeyFor(datacenter), StringRef());
		}
	}
	return tr;
}

void checkSame(const CommitTransactionRef& ours, const CommitTransactionRef& upstream) {
	ASSERT_EQ(ours.mutations.size(), upstream.mutations.size());
	ASSERT(std::equal(ours.mutations.begin(),
	                  ours.mutations.end(),
	                  upstream.mutations.begin(),
	                  [](const MutationRef& left, const MutationRef& right) {
		                  return left.type == right.type && left.param1 == right.param1 && left.param2 == right.param2;
	                  }));
	ASSERT(ours.write_conflict_ranges == upstream.write_conflict_ranges);
	ASSERT(ours.read_conflict_ranges == upstream.read_conflict_ranges);
}

void checkPriorities(const std::vector<RegionInfo>& regions, const Key& home, const std::vector<int32_t>& forced) {
	std::vector<int32_t> expected;
	for (const auto& region : regions) {
		const bool isHome = region.dcId == home;
		const bool changes = isHome ? region.priority < 0 : region.priority >= 0;
		expected.push_back(changes ? (isHome ? 1 : -1) : region.priority);
	}
	const bool isSame = std::equal(
	    regions.begin(), regions.end(), expected.begin(), [](const RegionInfo& region, int32_t priority) {
		    return region.priority == priority;
	    });
	ASSERT(isSame ? forced.empty() : forced == expected);
}
#endif

} // namespace

class CrustaceanScribe : NonCopyable {
public:
	CrustaceanScribe(ClusterRecoveryData& recovery,
	                 const std::vector<StorageServerInterface>& seedServers,
	                 const CrustaceanTransactions& changes)
	  : recovery(recovery), arena(request.arena), transaction(request.transaction), seedServers(seedServers),
	    changes(changes) {
		request.flags = request.flags | CommitTransactionRequest::FLAG_IS_LOCK_AWARE;
	}

	CrustaceanKey stored(const StringRef& key) {
		found = recovery.txnStateStore->readValue(key).get();
		return toLabel(found);
	}

	void seed() {
		seedShardServers(arena, transaction, seedServers);
#ifdef CRUSTACEAN_SHADOW
		seeds = Standalone<CommitTransactionRef>(transaction);
#endif
	}

	void adoptChanges() {
		for (const auto& change : changes) {
			transaction.mutations.append_deep(arena, change.mutations.begin(), change.mutations.size());
			transaction.write_conflict_ranges.append_deep(
			    arena, change.write_conflict_ranges.begin(), change.write_conflict_ranges.size());
		}
	}

	void checkSnapshot(const CrustaceanKey& flag) const {
		TraceEvent(getRecoveryEventName(ClusterRecoveryEventType::CLUSTER_RECOVERY_SNAPSHOT_CHECK_EVENT_NAME).c_str())
		    .detail("SnapRecoveryFlag", flag.first ? toRef(flag).toString() : "N/A")
		    .detail("LastEpochEnd", recovery.lastEpochEnd);
	}

	CrustaceanKey pauseBackups() {
		TraceEvent(
		    getRecoveryEventName(ClusterRecoveryEventType::CLUSTER_RECOVERY_PAUSE_AGENT_BACKUP_EVENT_NAME).c_str())
		    .log();
		pauseKey = FileBackupAgent::getPauseKey();
		return toCrustacean(pauseKey);
	}

	CrustaceanRealmDetails realm() {
		coordinators = recovery.coordinators.ccr->getConnectionString().toString();
		logs = recovery.logSystem->getLogsValue();
		return { recovery.primaryLocality,
			     recovery.configuration.usableRegions > 1,
			     toCrustacean(coordinators),
			     toCrustacean(logs),
			     toLabel(recovery.controllerData->clusterControllerDcId) };
	}

	void finish() {
#ifdef CRUSTACEAN_SHADOW
		checkSame(transaction, upstreamTransaction(recovery, seeds, changes, ownerIn(transaction)));
#endif
		applyMetadataMutations(SpanContext(),
		                       recovery.dbgid,
		                       arena,
		                       transaction.mutations.slice(0, transaction.mutations.size()),
		                       recovery.txnStateStore);
		transaction.read_snapshot = recovery.recoveryTransactionVersion;
	}

	ClusterRecoveryData& recovery;
	CommitTransactionRequest request;
	Arena& arena;
	CommitTransactionRef& transaction;

private:
	const std::vector<StorageServerInterface>& seedServers;
	const CrustaceanTransactions& changes;
#ifdef CRUSTACEAN_SHADOW
	Standalone<CommitTransactionRef> seeds;
#endif
	Optional<Value> found;
	Key pauseKey;
	Value coordinators, logs;
};

CrustaceanMandate crustaceanMandate(const ClusterRecoveryData& recovery) {
	return { recovery.forceRecovery, recovery.safeLocality };
}

CommitTransactionRequest crustaceanFound(ClusterRecoveryData& recovery,
                                         const std::vector<StorageServerInterface>& seedServers,
                                         const CrustaceanTransactions& changes) {
	CrustaceanScribe scribe(recovery, seedServers, changes);
	demand(crustacean_found(&scribe, recovery.lastEpochEnd, crustaceanMandate(recovery)));
	return scribe.request;
}

void crustaceanForceRegions(ClusterRecoveryData& recovery, CrustaceanTransactions& changes) {
	DatabaseConfiguration& configuration = recovery.configuration;
	std::vector<CrustaceanProvince> provinces;
	for (const auto& region : configuration.regions) {
		provinces.push_back({ toCrustacean(region.dcId), region.priority });
	}
	std::vector<int32_t> priorities;
	crustacean_coerce(toCrustacean(recovery.controllerData->clusterControllerDcId.get()),
	                  { provinces.data(), provinces.size() },
	                  { &priorities, [](void* collected, int32_t priority) {
		                   static_cast<std::vector<int32_t>*>(collected)->push_back(priority);
		               } });

#ifdef CRUSTACEAN_SHADOW
	checkPriorities(configuration.regions, recovery.controllerData->clusterControllerDcId.get(), priorities);
#endif

	Standalone<CommitTransactionRef> commit;
	commit.mutations.push_back_deep(
	    commit.arena(), MutationRef(MutationRef::SetValue, configKeysPrefix.toString() + "usable_regions", "1"_sr));
	configuration.applyMutation(commit.mutations.back());
	if (!priorities.empty()) {
		for (size_t index = 0; index < priorities.size(); index++) {
			configuration.regions[index].priority = priorities[index];
		}
		std::sort(configuration.regions.begin(), configuration.regions.end(), RegionInfo::sort_by_priority());
		StatusObject regions;
		regions["regions"] = configuration.getRegionJSON();
		const Value encodedRegions =
		    BinaryWriter::toValue(regions, IncludeVersion(ProtocolVersion::withRegionConfiguration()));
		commit.mutations.push_back_deep(
		    commit.arena(), MutationRef(MutationRef::SetValue, configKeysPrefix.toString() + "regions", encodedRegions));
		configuration.applyMutation(commit.mutations.back());
		TraceEvent("ForcedRecoveryConfigChange", recovery.dbgid)
		    .setMaxEventLength(11000)
		    .setMaxFieldLength(10000)
		    .detail("Conf", configuration.toString());
	}
	changes.push_back(commit);
}

extern "C" {
CrustaceanKey crustacean_scribe_stored(CrustaceanScribe* scribe, CrustaceanKey key) {
	return scribe->stored(toRef(key));
}
void crustacean_scribe_set(CrustaceanScribe* scribe, CrustaceanKey key, CrustaceanKey value) {
	scribe->transaction.set(scribe->arena, toRef(key), toRef(value));
}
void crustacean_scribe_clear(CrustaceanScribe* scribe, CrustaceanSpan range) {
	scribe->transaction.clear(scribe->arena, KeyRangeRef(toRef(range.begin), toRef(range.end)));
}
void crustacean_scribe_seed(CrustaceanScribe* scribe) {
	scribe->seed();
}
void crustacean_scribe_adopt_changes(CrustaceanScribe* scribe) {
	scribe->adoptChanges();
}
void crustacean_scribe_check_snapshot(CrustaceanScribe* scribe, CrustaceanKey flag) {
	scribe->checkSnapshot(flag);
}
CrustaceanKey crustacean_scribe_pause_backups(CrustaceanScribe* scribe) {
	return scribe->pauseBackups();
}
void crustacean_scribe_unique_id(uint64_t* id) {
	const UID drawn = deterministicRandom()->randomUniqueID();
	id[0] = drawn.first();
	id[1] = drawn.second();
}
CrustaceanRealmDetails crustacean_scribe_realm(CrustaceanScribe* scribe) {
	return scribe->realm();
}
void crustacean_scribe_primary(CrustaceanScribe* scribe, CrustaceanCollector<CrustaceanKey> labels) {
	for (const auto& datacenter : scribe->recovery.primaryDcId) {
		labels(toLabel(datacenter));
	}
}
void crustacean_scribe_remote(CrustaceanScribe* scribe, CrustaceanCollector<CrustaceanKey> labels) {
	for (const auto& datacenter : scribe->recovery.remoteDcIds) {
		labels(toLabel(datacenter));
	}
}
CrustaceanOutcome crustacean_scribe_finish(CrustaceanScribe* scribe) {
	return attempted([&] { scribe->finish(); });
}
}
