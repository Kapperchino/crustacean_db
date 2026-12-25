#include "CrustaceanInventory.h"
#include "CrustaceanMoves.h"
#include "fdbclient/ManagementAPI.actor.h"
#include "fdbclient/SystemData.h"
#include "fdbserver/Knobs.h"
#include "flow/genericactors.actor.h"

struct CrustaceanStock {
	Database cx;
	Reference<InitialDataDistribution> found;
	std::shared_ptr<ServerWorkerInfos> roster;
	std::map<Optional<Standalone<StringRef>>, ProcessData> workers;
	std::vector<std::pair<StorageServerInterface, ProcessClass>> twins;
};

struct CrustaceanMoveListing {
	CrustaceanId id;
	Standalone<StringRef>* datacenter;
	int32_t twin;
};
struct CrustaceanHomes {
	const CrustaceanHome* first;
	size_t count;
};
struct CrustaceanInventoryRestored {
	CrustaceanKey value;
	CrustaceanSplit sources, destinations;
	int32_t cancelled;
};
struct CrustaceanRestoredMoves {
	const CrustaceanInventoryRestored* first;
	size_t count;
};
struct CrustaceanServerLists {
	const CrustaceanMoveIds* first;
	size_t count;
};
struct CrustaceanMoveInventory {
	CrustaceanMoveKeys healthyZone;
	int32_t mode;
	CrustaceanServerLists primaryTeams, remoteTeams;
	CrustaceanHomes homes;
	CrustaceanMoveIds tombstones;
	CrustaceanRestoredMoves moves;
};
struct CrustaceanInventoryServers {
	StorageServerInterface* const* first;
	size_t count;
};
struct CrustaceanLocation {
	CrustaceanSpan keys;
	CrustaceanInventoryServers servers;
};
struct CrustaceanLocations {
	const CrustaceanLocation* first;
	size_t count;
};
struct CrustaceanDatacenters {
	const CrustaceanMoveKeys* first;
	size_t count;
};
struct CrustaceanMoveReplication {
	CrustaceanDatacenters primary, remote;
	int32_t regions;
	int32_t teamSize;
};

extern "C" {
uint64_t crustacean_inventory_take(CrustaceanMover*,
                                   CrustaceanStock*,
                                   CrustaceanLease,
                                   CrustaceanDatacenters remote,
                                   int32_t skipModeCheck,
                                   CrustaceanCompletion);
uint64_t crustacean_roster_take(CrustaceanMover*, CrustaceanStock*, CrustaceanCompletion);
uint64_t crustacean_sources_find(CrustaceanMover*, CrustaceanSpan, void* context, CrustaceanCompletion);
uint64_t crustacean_locations_find(CrustaceanMover*, CrustaceanSpan, void* context, CrustaceanCompletion);
uint64_t crustacean_replicas_update(CrustaceanMover*, const CrustaceanMoveReplication*, CrustaceanCompletion);
uint64_t crustacean_replicas_claim(CrustaceanMover*,
                                   CrustaceanMoveKeys datacenter,
                                   int32_t teamSize,
                                   CrustaceanCompletion);
uint64_t crustacean_distribution_wait(CrustaceanMover*, CrustaceanCompletion);
uint64_t crustacean_distribution_activity(CrustaceanMover*, CrustaceanCompletion);
uint64_t crustacean_lease_poll(CrustaceanMover*, CrustaceanLease, CrustaceanCompletion);
uint64_t crustacean_rebalance_ignored(CrustaceanMover*,
                                      void* context,
                                      void (*visit)(void* context, CrustaceanKey),
                                      CrustaceanCompletion);
uint64_t crustacean_print_signal(CrustaceanMover*, CrustaceanCompletion);
}

namespace {

std::set<std::vector<UID>> toTeams(const CrustaceanServerLists& teams) {
	std::set<std::vector<UID>> all;
	for (size_t i = 0; i < teams.count; i++) {
		all.insert(toIds(teams.first[i]));
	}
	return all;
}

class Datacenters {
public:
	explicit Datacenters(const std::vector<Optional<Key>>& ids) : ids(ids) {
		for (const auto& id : this->ids) {
			keys.push_back(id.present() ? toCrustacean(id.get()) : CrustaceanKey());
		}
		for (size_t i = 0; i < keys.size(); i++) {
			views.push_back({ &keys[i], this->ids[i].present() ? size_t(1) : size_t(0) });
		}
	}
	Datacenters(const Datacenters&) = delete;

	CrustaceanDatacenters view() const { return { views.data(), views.size() }; }

private:
	std::vector<Optional<Key>> ids;
	std::vector<CrustaceanKey> keys;
	std::vector<CrustaceanMoveKeys> views;
};

DDShardInfo toShard(const CrustaceanHome& home) {
	DDShardInfo shard(Key(toRef(home.begin)), toId(home.sourceMove), toId(home.destinationMove));
	shard.primarySrc = toIds(home.sources.primary);
	shard.remoteSrc = toIds(home.sources.remote);
	shard.primaryDest = toIds(home.destinations.primary);
	shard.remoteDest = toIds(home.destinations.remote);
	shard.hasDest = home.moving;
	return shard;
}

std::shared_ptr<DataMove> toDataMove(const CrustaceanInventoryRestored& restored) {
	auto dataMove = std::make_shared<DataMove>(decodeDataMoveValue(toRef(restored.value)), true);
	dataMove->primarySrc = toIds(restored.sources.primary);
	dataMove->remoteSrc = toIds(restored.sources.remote);
	dataMove->primaryDest = toIds(restored.destinations.primary);
	dataMove->remoteDest = toIds(restored.destinations.remote);
	dataMove->cancelled = restored.cancelled;
	return dataMove;
}

template <class T, class Start>
Future<T> collected(std::shared_ptr<T> found, Start start) {
	return map(CrustaceanActor<Void>::run(start), [found](const Void&) { return *found; });
}

void keepValue(void* context, CrustaceanKey value) {
	*static_cast<Optional<Value>*>(context) = Value(toRef(value));
}

} // namespace

extern "C" {

void crustacean_stock_close(CrustaceanStock* stock) {
	delete stock;
}
CrustaceanOperation* crustacean_stock_load_ranges(CrustaceanStock* stock) {
	return toOperation(ddLargeTeamEnabled() ? store(stock->found->userRangeConfig,
	                                                DDConfiguration().userRangeConfig().getSnapshot(
	                                                    SystemDBWriteLockedNow(stock->cx.getReference()),
	                                                    allKeys.begin,
	                                                    allKeys.end))
	                                        : Future<Void>(Void()));
}
CrustaceanOperation* crustacean_stock_load_workers(CrustaceanStock* stock, CrustaceanMoveTransaction* transaction) {
	return toOperation(map(getWorkers(transaction->native()), [stock](const std::vector<ProcessData>& workers) {
		stock->workers.clear();
		stock->twins.clear();
		stock->found->allServers.clear();
		for (const auto& worker : workers) {
			stock->workers[worker.locality.processId()] = worker;
		}
		return Void();
	}));
}
CrustaceanOperation* crustacean_stock_load_roster(CrustaceanStock* stock, CrustaceanMoveTransaction* transaction) {
	return toOperation(
	    store(stock->roster->servers, NativeAPI::getServerListAndProcessClasses(transaction->native())));
}
CrustaceanOutcome crustacean_stock_admit(CrustaceanStock* stock, CrustaceanKey listing, CrustaceanMoveListing* admitted) {
	return attempted([&] {
		StorageServerInterface server = decodeServerListValue(toRef(listing));
		Optional<Key> datacenter = server.locality.dcId();
		auto& known = server.isTss() ? stock->twins : stock->found->allServers;
		known.emplace_back(server, stock->workers[server.locality.processId()].processClass);
		*admitted = { toCrustacean(server.id()),
			          datacenter.present() ? new Standalone<StringRef>(datacenter.get()) : nullptr,
			          server.isTss() };
	});
}
void crustacean_stock_receive(CrustaceanStock* stock, const CrustaceanMoveInventory* inventory) {
	InitialDataDistribution& found = *stock->found;
	found.mode = inventory->mode;
	if (inventory->healthyZone.count) {
		found.initHealthyZoneValue = Key(toRef(*inventory->healthyZone.first));
	}
	found.allServers.insert(found.allServers.end(), stock->twins.begin(), stock->twins.end());
	found.primaryTeams = toTeams(inventory->primaryTeams);
	found.remoteTeams = toTeams(inventory->remoteTeams);
	found.shards.reserve(inventory->homes.count);
	for (size_t i = 0; i < inventory->homes.count; i++) {
		found.shards.push_back(toShard(inventory->homes.first[i]));
	}
	found.toCleanDataMoveTombstone = toIds(inventory->tombstones);
	for (size_t i = 0; i < inventory->moves.count; i++) {
		auto dataMove = toDataMove(inventory->moves.first[i]);
		found.dataMoveMap.insert(dataMove->meta.ranges.front(), dataMove);
	}
}
void crustacean_sources_receive(void* context, CrustaceanMoveIds servers, CrustaceanMoveIds complete) {
	*static_cast<IDDTxnProcessor::SourceServers*>(context) =
	    IDDTxnProcessor::SourceServers{ toIds(servers), toIds(complete) };
}
void crustacean_locations_receive(void* context, CrustaceanLocations locations) {
	auto found = static_cast<std::vector<IDDTxnProcessor::DDRangeLocations>*>(context);
	for (size_t i = 0; i < locations.count; i++) {
		const CrustaceanLocation& location = locations.first[i];
		IDDTxnProcessor::DDRangeLocations current(KeyRangeRef(toRef(location.keys.begin), toRef(location.keys.end)));
		for (size_t j = 0; j < location.servers.count; j++) {
			const StorageServerInterface& server = *location.servers.first[j];
			current.servers[server.locality.describeDcId()].push_back(server);
		}
		found->push_back(current);
	}
}
}

Future<ServerWorkerInfos> DDTxnProcessorImpl::getServerListAndProcessClasses(Database cx) {
	auto roster = std::make_shared<ServerWorkerInfos>();
	Future<Version> version = CrustaceanActor<Version>::run([&](CrustaceanCompletion c) {
		return crustacean_roster_take(openMover(cx, UID()), new CrustaceanStock{ cx, {}, roster, {}, {} }, c);
	});
	return map(version, [roster](const Version& version) {
		roster->readVersion = version;
		return *roster;
	});
}

Future<IDDTxnProcessor::SourceServers> DDTxnProcessorImpl::getSourceServersForRange(Database cx, KeyRangeRef keys) {
	auto found = std::make_shared<IDDTxnProcessor::SourceServers>();
	return collected(found, [&](CrustaceanCompletion c) {
		return crustacean_sources_find(openMover(cx, UID()), toCrustacean(keys), found.get(), c);
	});
}

Future<std::vector<IDDTxnProcessor::DDRangeLocations>> DDTxnProcessorImpl::getSourceServerInterfacesForRange(
    Database cx,
    KeyRangeRef range) {
	auto found = std::make_shared<std::vector<IDDTxnProcessor::DDRangeLocations>>();
	return collected(found, [&](CrustaceanCompletion c) {
		return crustacean_locations_find(openMover(cx, UID()), toCrustacean(range), found.get(), c);
	});
}

Future<Void> DDTxnProcessorImpl::updateReplicaKeys(Database cx,
                                                   const std::vector<Optional<Key>>& primaryDcId,
                                                   const std::vector<Optional<Key>>& remoteDcIds,
                                                   const DatabaseConfiguration& configuration) {
	Datacenters primary(primaryDcId), remote(remoteDcIds);
	CrustaceanMoveReplication wanted = {
		primary.view(), remote.view(), configuration.usableRegions, configuration.storageTeamSize
	};
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion c) { return crustacean_replicas_update(openMover(cx, UID()), &wanted, c); });
}

Future<int> DDTxnProcessorImpl::tryUpdateReplicasKeyForDc(Database cx,
                                                          const Optional<Key>& dcId,
                                                          int storageTeamSize) {
	Datacenters datacenter({ dcId });
	return CrustaceanActor<int>::run([&](CrustaceanCompletion c) {
		return crustacean_replicas_claim(openMover(cx, UID()), *datacenter.view().first, storageTeamSize, c);
	});
}

Future<Reference<InitialDataDistribution>> DDTxnProcessorImpl::getInitialDataDistribution(
    Database cx,
    const UID& distributorId,
    const MoveKeysLock& moveKeysLock,
    const std::vector<Optional<Key>>& remoteDcIds,
    const DDEnabledState* ddEnabledState,
    SkipDDModeCheck skipDDModeCheck) {
	CODE_PROBE((bool)skipDDModeCheck, "DD Mode won't prevent read initial data distribution.");
	auto found = makeReference<InitialDataDistribution>();
	Datacenters remote(remoteDcIds);
	Future<Void> taken = CrustaceanActor<Void>::run([&](CrustaceanCompletion c) {
		return crustacean_inventory_take(openMover(cx, distributorId, ddEnabledState),
		                                 new CrustaceanStock{ cx, found, {}, {}, {} },
		                                 toCrustacean(moveKeysLock),
		                                 remote.view(),
		                                 bool(skipDDModeCheck),
		                                 c);
	});
	return map(taken, [found](const Void&) { return found; });
}

Future<Void> DDTxnProcessorImpl::waitForDataDistributionEnabled(Database cx, const DDEnabledState* ddEnabledState) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion c) {
		return crustacean_distribution_wait(openMover(cx, UID(), ddEnabledState), c);
	});
}

Future<bool> DDTxnProcessorImpl::isDataDistributionEnabled(Database cx, const DDEnabledState* ddEnabledState) {
	return CrustaceanActor<bool>::run([&](CrustaceanCompletion c) {
		return crustacean_distribution_activity(openMover(cx, UID(), ddEnabledState), c);
	});
}

Future<Void> DDTxnProcessorImpl::pollMoveKeysLock(Database cx,
                                                  const MoveKeysLock& lock,
                                                  const DDEnabledState* ddEnabledState) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion c) {
		return crustacean_lease_poll(openMover(cx, UID(), ddEnabledState), toCrustacean(lock), c);
	});
}

Future<Optional<Value>> DDTxnProcessorImpl::readRebalanceDDIgnoreKey(Database cx) {
	auto found = std::make_shared<Optional<Value>>();
	return collected(found, [&](CrustaceanCompletion c) {
		return crustacean_rebalance_ignored(openMover(cx, UID()), found.get(), keepValue, c);
	});
}

Future<Void> DDTxnProcessorImpl::waitDDTeamInfoPrintSignal(Database cx) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion c) { return crustacean_print_signal(openMover(cx, UID()), c); });
}
