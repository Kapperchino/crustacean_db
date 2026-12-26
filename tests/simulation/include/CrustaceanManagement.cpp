#include "CrustaceanManagement.h"
#include "CrustaceanMarks.h"
#include "fdbclient/DataDistributionConfig.actor.h"
#include "fdbclient/DatabaseConfiguration.h"
#include "fdbclient/JsonBuilder.h"
#include "fdbclient/Knobs.h"
#include "fdbclient/MonitorLeader.h"
#include "fdbclient/StatusClient.h"
#include "fdbclient/IdempotencyId.actor.h"
#include "fdbclient/StorageServerInterface.h"
#include "fdbclient/StorageWiggleMetrics.actor.h"
#include "fdbclient/SystemData.h"
#include "fdbrpc/simulator.h"

struct CrustaceanManagementLimits {
	size_t rows;
	double versionsPerSecond;
};
struct CrustaceanManagementProxyLimits {
	int32_t usualGrv, usualCommit, mostGrv, commitPerGrv;
};
struct CrustaceanManagementSizes {
	int32_t usableRegions, teamSize;
};
struct CrustaceanManagementNumber {
	int32_t number, isGiven;

	static CrustaceanManagementNumber from(const Optional<int>& number) {
		return { number.orDefault(0), number.present() };
	}
	Optional<int> get() const { return isGiven ? Optional<int>(number) : Optional<int>(); }
};
struct CrustaceanManagementRangeSettings {
	CrustaceanManagementNumber replication, team;
};
struct CrustaceanManagementUsual {
	int32_t resolvers, commitProxies, grvProxies, logs;
};
struct CrustaceanChangeBlueprintRegion {
	CrustaceanKey datacenter;
	int32_t priority, satelliteLogs;
	CrustaceanManagementNames satellites;
};
struct CrustaceanChangeBlueprint {
	const CrustaceanChangeBlueprintRegion* regions;
	size_t regionCount;
	int32_t usableRegions, replicas, spansDatacenters, engine, migration, wiggleSpeed, tenancy;
};
struct CrustaceanManagementWorkers {
	ProcessData* const* first;
	size_t count;
};

void crustaceanKeepSetting(void* settings, CrustaceanManagementSetting setting) {
	auto& kept = *static_cast<std::map<std::string, std::string>*>(settings);
	kept[toRef(setting.key).toString()] = toRef(setting.value).toString();
}

namespace {

template <class Work>
int32_t managementCode(Work work) {
	try {
		work();
		return error_code_success;
	} catch (Error& error) {
		return error.code();
	}
}

DatabaseConfiguration configurationOf(CrustaceanManagementSettings rows) {
	std::vector<KeyValueRef> settings;
	std::transform(
	    rows.first, rows.first + rows.count, std::back_inserter(settings), [](const CrustaceanManagementSetting& row) {
		    return KeyValueRef(toRef(row.key), toRef(row.value));
	    });
	DatabaseConfiguration configuration;
	configuration.fromKeyValues(VectorRef<KeyValueRef>(settings.data(), int(settings.size())));
	return configuration;
}

void describe(DatabaseConfiguration const& configuration, CrustaceanCollector<const CrustaceanChangeBlueprint*> blueprints) {
	std::vector<std::vector<CrustaceanKey>> satellites;
	for (const auto& region : configuration.regions) {
		satellites.emplace_back();
		for (const auto& satellite : region.satellites) {
			satellites.back().push_back(toCrustacean(satellite.dcId));
		}
	}
	std::vector<CrustaceanChangeBlueprintRegion> regions;
	for (const auto& region : configuration.regions) {
		const auto& places = satellites[regions.size()];
		regions.push_back({ toCrustacean(region.dcId),
		                    region.priority,
		                    region.satelliteTLogReplicationFactor,
		                    { places.data(), places.size() } });
	}
	const bool spansDatacenters =
	    configuration.tLogPolicy && configuration.tLogPolicy->attributeKeys().count("dcid") != 0;
	const CrustaceanChangeBlueprint blueprint = { regions.data(),
		                                    regions.size(),
		                                    configuration.usableRegions,
		                                    std::max(configuration.storageTeamSize,
		                                             configuration.tLogReplicationFactor),
		                                    spansDatacenters,
		                                    int32_t(configuration.storageServerStoreType.storeType()),
		                                    int32_t(configuration.storageMigrationType.type),
		                                    configuration.perpetualStorageWiggleSpeed,
		                                    int32_t(configuration.tenantMode.mode) };
	blueprints(&blueprint);
}

} // namespace

AddressExclusion toExclusion(const CrustaceanAddress& address) {
	const IPAddress ip = address.family == 4 ? IPAddress(address.four) : [&] {
		IPAddress::IPAddressStore store;
		memcpy(store.data(), address.six, sizeof(address.six));
		return IPAddress(store);
	}();
	return AddressExclusion(ip, address.port);
}

NetworkAddress toNetworkAddress(const CrustaceanAddress& address) {
	const AddressExclusion place = toExclusion(address);
	NetworkAddress result(place.ip, address.port, true, false, NetworkAddressFromHostname(address.fromHostname != 0));
	result.flags = address.flags;
	return result;
}

struct CrustaceanSteward {
	using Leader = AsyncVar<Optional<ClusterInterface>>;

	Reference<Leader> leader = makeReference<Leader>();
	Future<Void> monitor;
	std::function<Future<Void>(const ClusterInterface&)> recover;
	std::function<Future<UID>(const ClusterInterface&)> audit;

	explicit CrustaceanSteward(const Reference<IClusterConnectionRecord>& cluster)
	  : monitor(monitorLeader<ClusterInterface>(cluster, leader)) {}
};

template <>
struct CrustaceanDecoded<UID> {
	static UID decode(uint64_t value) { return crustaceanTakeResult<UID>(value); }
};

static uint64_t encode(const UID& id) {
	return reinterpret_cast<uint64_t>(new UID(id));
}

extern "C" {
void crustacean_steward_dismiss(CrustaceanSteward* steward) {
	delete steward;
}
int32_t crustacean_steward_is_known(CrustaceanSteward* steward) {
	return steward->leader->get().present();
}
CrustaceanOperation* crustacean_steward_changed(CrustaceanSteward* steward) {
	return toOperation(steward->leader->onChange());
}
CrustaceanOperation* crustacean_steward_recover(CrustaceanSteward* steward) {
	return toOperation(guarded([&] { return steward->recover(steward->leader->get().get()); }));
}
CrustaceanOperation* crustacean_steward_audit(CrustaceanSteward* steward) {
	return toOperation(guarded([&] { return steward->audit(steward->leader->get().get()); }));
}
CrustaceanManagementId crustacean_steward_take_audit(UID* found) {
	return toManagementId(crustaceanTakeResult<UID>(reinterpret_cast<uint64_t>(found)));
}
UID* crustacean_steward_keep_audit(CrustaceanManagementId id) {
	return new UID(id.part[0], id.part[1]);
}


CrustaceanManagementLimits crustacean_management_limits() {
	return { size_t(CLIENT_KNOBS->TOO_MANY), double(CLIENT_KNOBS->CORE_VERSIONSPERSECOND) };
}
CrustaceanManagementProxyLimits crustacean_management_proxy_limits() {
	return { CLIENT_KNOBS->DEFAULT_AUTO_GRV_PROXIES,
		     CLIENT_KNOBS->DEFAULT_AUTO_COMMIT_PROXIES,
		     CLIENT_KNOBS->DEFAULT_MAX_GRV_PROXIES,
		     CLIENT_KNOBS->DEFAULT_COMMIT_GRV_PROXIES_RATIO };
}
CrustaceanManagementId crustacean_management_unique_id() {
	return toManagementId(deterministicRandom()->randomUniqueID());
}
void crustacean_management_announce(CrustaceanKey message) {
	printf("%s", toRef(message).toString().c_str());
}
void crustacean_management_forget_feed(CrustaceanKey id) {
	if (g_network->isSimulated()) {
		g_simulator->validationData.allDestroyedChangeFeedIDs.insert(toRef(id).toString());
	}
}
int32_t crustacean_management_contact(CrustaceanKey listing,
                                      CrustaceanCollector<const CrustaceanReignContact*> contact) {
	return managementCode([&] {
		const StorageServerInterface server = decodeServerListValue(toRef(listing));
		const CrustaceanReignContact found = toCrustacean(server.getKeyValues.getEndpoint().addresses);
		contact(&found);
	});
}
int32_t crustacean_management_logs(CrustaceanKey listing, CrustaceanCollector<CrustaceanAddress> logs) {
	return managementCode([&] {
		const auto listed = decodeLogsValue(toRef(listing));
		for (const auto& generation : { listed.first, listed.second }) {
			for (const auto& log : generation) {
				logs(toCrustacean(log.second));
			}
		}
	});
}
int32_t crustacean_management_regions(CrustaceanKey description, CrustaceanCollector<CrustaceanKey> value) {
	return managementCode([&] {
		json_spirit::mValue regions;
		json_spirit::read_string(toRef(description).toString(), regions);
		StatusObject configuration;
		configuration["regions"] = regions;
		const Value encoded =
		    BinaryWriter::toValue(configuration, IncludeVersion(ProtocolVersion::withRegionConfiguration()));
		value(toCrustacean(encoded));
	});
}
int32_t crustacean_management_filters(CrustaceanKey filter) {
	return isValidPerpetualStorageWiggleLocality(toRef(filter).toString());
}

int32_t crustacean_management_layout(CrustaceanManagementSettings rows,
                                     CrustaceanManagementSizes* sizes,
                                     CrustaceanCollector<CrustaceanKey> datacenters) {
	return managementCode([&] {
		const DatabaseConfiguration configuration = configurationOf(rows);
		*sizes = { configuration.usableRegions, configuration.storageTeamSize };
		for (const auto& region : configuration.regions) {
			datacenters(toCrustacean(region.dcId));
		}
	});
}
int32_t crustacean_management_revision(CrustaceanManagementSettings rows,
                                       CrustaceanManagementSettings changes,
                                       CrustaceanCollector<const CrustaceanChangeBlueprint*> blueprints) {
	return managementCode([&] {
		const DatabaseConfiguration old = configurationOf(rows);
		DatabaseConfiguration next = old;
		std::map<std::string, std::string> asked;
		std::for_each(changes.first, changes.first + changes.count, [&](const CrustaceanManagementSetting& change) {
			next.set(toRef(change.key), toRef(change.value));
			crustaceanKeepSetting(&asked, change);
		});
		if (next.isValid() && isEncryptionAtRestModeConfigValid(old, asked, false) &&
		    isTenantModeModeConfigValid(old, next)) {
			describe(old, blueprints);
			describe(next, blueprints);
		}
	});
}
CrustaceanOutcome crustacean_management_expired(CrustaceanKey stored, int64_t* version, int64_t* time) {
	return attempted([&] {
		const auto expired = ObjectReader::fromStringRef<IdempotencyIdsExpiredVersion>(toRef(stored), Unversioned());
		*version = expired.expired;
		*time = expired.expiredTime;
	});
}
CrustaceanOutcome crustacean_management_expired_record(int64_t version, int64_t time) {
	return attempted([&] {
		return toKeptText(
		    Value(ObjectWriter::toValue(IdempotencyIdsExpiredVersion{ version, time }, Unversioned())));
	});
}
CrustaceanOutcome crustacean_management_range_settings(CrustaceanKey stored,
                                                       CrustaceanManagementRangeSettings* settings) {
	return attempted([&] {
		const auto config = ObjectReader::fromStringRef<DDRangeConfig>(toRef(stored), IncludeVersion());
		*settings = { CrustaceanManagementNumber::from(config.replicationFactor),
			          CrustaceanManagementNumber::from(config.teamID) };
	});
}
CrustaceanOutcome crustacean_management_range_settings_record(CrustaceanManagementRangeSettings settings) {
	return attempted([&] {
		const DDRangeConfig config(settings.replication.get(), settings.team.get());
		return toKeptText(Value(ObjectWriter::toValue(config, IncludeVersion())));
	});
}
CrustaceanManagementUsual crustacean_management_usual() {
	return { CLIENT_KNOBS->DEFAULT_AUTO_RESOLVERS,
		     CLIENT_KNOBS->DEFAULT_AUTO_COMMIT_PROXIES,
		     CLIENT_KNOBS->DEFAULT_AUTO_GRV_PROXIES,
		     CLIENT_KNOBS->DEFAULT_AUTO_LOGS };
}
CrustaceanOutcome crustacean_management_attribute(CrustaceanKey listing, CrustaceanKey name) {
	return attempted([&] { return toKeptText(decodeServerListValue(toRef(listing)).locality.get(toRef(name))); });
}
CrustaceanOutcome crustacean_management_restarted_wiggle(CrustaceanKey stored) {
	return attempted([&] {
		auto metrics = ObjectReader::fromStringRef<StorageWiggleMetrics>(toRef(stored), IncludeVersion());
		metrics.reset();
		return toKeptText(Value(ObjectWriter::toValue(metrics, IncludeVersion())));
	});
}
int32_t crustacean_management_worker_stores(ProcessData* worker) {
	return worker->processClass.machineClassFitness(ProcessClass::Storage) <= ProcessClass::WorstFit;
}
CrustaceanOutcome crustacean_management_worker(CrustaceanKey listing) {
	return attempted([&] { return new ProcessData(decodeWorkerListValue(toRef(listing))); });
}
ProcessData* crustacean_management_worker_copy(ProcessData* worker) {
	return new ProcessData(*worker);
}
void crustacean_management_worker_drop(ProcessData* worker) {
	delete worker;
}
CrustaceanAddress crustacean_management_worker_address(ProcessData* worker) {
	return toCrustacean(worker->address);
}
CrustaceanKey crustacean_management_worker_attribute(ProcessData* worker, CrustaceanKey name) {
	const Optional<Standalone<StringRef>> value = worker->locality.get(toRef(name));
	return value.present() ? toCrustacean(value.get()) : CrustaceanKey{ nullptr, 0 };
}
CrustaceanManagementClass crustacean_management_worker_class(ProcessData* worker) {
	return { int16_t(worker->processClass.classType()), int16_t(worker->processClass.classSource()) };
}
void crustacean_management_worker_appoint(ProcessData* worker, CrustaceanManagementClass chosen) {
	worker->processClass =
	    ProcessClass(ProcessClass::ClassType(chosen.kind), ProcessClass::ClassSource(chosen.source));
}

std::vector<ProcessData>* crustacean_management_keep_workers(CrustaceanManagementWorkers workers) {
	auto kept = new std::vector<ProcessData>();
	std::for_each(
	    workers.first, workers.first + workers.count, [&](ProcessData* worker) { kept->push_back(*worker); });
	return kept;
}
std::vector<AddressExclusion>* crustacean_management_keep_exclusions(CrustaceanManagementAddresses servers) {
	auto kept = new std::vector<AddressExclusion>();
	std::transform(servers.first, servers.first + servers.count, std::back_inserter(*kept), &toExclusion);
	return kept;
}
std::set<NetworkAddress>* crustacean_management_keep_addresses(CrustaceanManagementAddresses servers) {
	auto kept = new std::set<NetworkAddress>();
	std::transform(servers.first, servers.first + servers.count, std::inserter(*kept, kept->end()), &toNetworkAddress);
	return kept;
}
std::vector<std::string>* crustacean_management_keep_names(CrustaceanManagementNames names) {
	auto kept = new std::vector<std::string>();
	std::transform(names.first, names.first + names.count, std::back_inserter(*kept), [](const CrustaceanKey& name) {
		return toRef(name).toString();
	});
	return kept;
}
}

Future<Void> crustaceanForceRecovery(Reference<IClusterConnectionRecord> cluster, Key dcId) {
	auto steward = std::make_unique<CrustaceanSteward>(cluster);
	steward->recover = [dcId](const ClusterInterface& leader) {
		return brokenPromiseToNever(leader.forceRecovery.getReply(ForceRecoveryRequest(dcId)));
	};
	return crustaceanManaged<Void>(crustacean_management_force_recovery, steward.release());
}
Future<UID> crustaceanAudit(Reference<IClusterConnectionRecord> cluster,
                            KeyRange range,
                            AuditType type,
                            KeyValueStoreType engine,
                            double seconds) {
	auto steward = std::make_unique<CrustaceanSteward>(cluster);
	steward->audit = [=](const ClusterInterface& leader) {
		return timeoutError(leader.triggerAudit.getReply(TriggerAuditRequest(type, range, engine)), seconds);
	};
	return crustaceanManaged<UID>(
	    crustacean_management_audit, steward.release(), int32_t(type), toManagementSpan(range));
}
Future<UID> crustaceanCancelAudit(Reference<IClusterConnectionRecord> cluster, AuditType type, UID id, double seconds) {
	auto steward = std::make_unique<CrustaceanSteward>(cluster);
	steward->audit = [=](const ClusterInterface& leader) {
		return timeoutError(leader.triggerAudit.getReply(TriggerAuditRequest(type, id)), seconds);
	};
	return crustaceanManaged<UID>(
	    crustacean_management_cancel_audit, steward.release(), int32_t(type), toManagementId(id));
}
