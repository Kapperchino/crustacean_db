#include "CrustaceanCouncil.h"
#include "CrustaceanMetadata.h"
#include "fdbclient/ClusterConnectionMemoryRecord.h"
#include "fdbclient/Knobs.h"
#include "fdbclient/StorageServerInterface.h"
#include "fdbclient/SystemData.h"
#include "fdbrpc/genericactors.actor.h"
#include "fdbrpc/simulator.h"
#include "fdbrpc/SimulatorProcessInfo.h"
#include "flow/actorcompiler.h"

struct CrustaceanCouncilTolerance {
	uint32_t retries;
	double pause, acceptable;
};

namespace {

std::vector<std::string> proposedConnections;

std::vector<NetworkAddress> toNetworkAddresses(CrustaceanManagementAddresses addresses) {
	std::vector<NetworkAddress> result;
	std::transform(addresses.first,
	               addresses.first + addresses.count,
	               std::back_inserter(result),
	               [](const CrustaceanAddress& address) { return toNetworkAddress(address); });
	return result;
}

ClientCoordinators membersOf(const ClusterConnectionString& connection) {
	ClusterConnectionString places = connection;
	ClientCoordinators council;
	council.clusterKey = places.clusterKey();
	std::copy(places.hostnames.begin(), places.hostnames.end(), std::back_inserter(council.clientLeaderServers));
	std::copy(places.coords.begin(), places.coords.end(), std::back_inserter(council.clientLeaderServers));
	return council;
}

Future<Optional<LeaderInfo>> askForLeader(const ClientCoordinators& council, const ClientLeaderRegInterface& member) {
	const GetLeaderRequest request(council.clusterKey, UID());
	return member.hostname.present()
	           ? retryGetReplyFromHostname(request,
	                                       member.hostname.get(),
	                                       WLTOKEN_CLIENTLEADERREG_GETLEADER,
	                                       TaskPriority::CoordinationReply)
	           : retryBrokenPromise(member.getLeader, request, TaskPriority::CoordinationReply);
}

void protect(const NetworkAddressList& addresses, const NetworkAddress& coordinator) {
	g_simulator->protectedAddresses.insert(addresses.address);
	if (addresses.secondaryAddress.present()) {
		g_simulator->protectedAddresses.insert(addresses.secondaryAddress.get());
	}
	TraceEvent("ProtectCoordinator").detail("Address", coordinator).backtrace();
}

int32_t protectReliable(const std::vector<NetworkAddress>& coordinators) {
	const size_t needed = coordinators.size() / 2 + 1;
	size_t reliable = 0;
	for (size_t index = 0; index < coordinators.size() && reliable < needed; ++index) {
		const auto process = g_simulator->getProcessByAddress(coordinators[index]);
		if (process->isReliable()) {
			protect(process->addresses, coordinators[index]);
			++reliable;
		}
	}
	return int32_t(reliable);
}

std::string newKey(CrustaceanKey name) {
	return toRef(name).toString() + ':' + deterministicRandom()->randomAlphaNumeric(32);
}

} // namespace

inline uint64_t encode(const std::vector<NetworkAddress>& addresses) {
	return reinterpret_cast<uint64_t>(new std::vector<NetworkAddress>(addresses));
}
inline uint64_t encode(const CrustaceanCouncilChoice& choice) {
	return reinterpret_cast<uint64_t>(new CrustaceanCouncilChoice(choice));
}
inline uint64_t encode(const CheckDescriptorMutableReply& reply) {
	return reply.isMutable;
}
inline uint64_t encode(const std::vector<Optional<LeaderInfo>>& leaders) {
	return reinterpret_cast<uint64_t>(new std::vector<Optional<LeaderInfo>>(leaders));
}

struct CrustaceanCouncilWorkers {
	const ProcessData* const* first;
	size_t count;
};

extern "C" {

void crustacean_council_spread(CrustaceanCouncilWorkers,
                               int32_t desired,
                               CrustaceanManagementAddresses excluded,
                               CrustaceanCollector<CrustaceanAddress> chosen);

CrustaceanCouncilTolerance crustacean_council_tolerance() {
	return { uint32_t(CLIENT_KNOBS->CHANGE_QUORUM_BAD_STATE_RETRY_TIMES),
		     CLIENT_KNOBS->CHANGE_QUORUM_BAD_STATE_RETRY_DELAY,
		     CLIENT_KNOBS->IS_ACCEPTABLE_DELAY };
}
CrustaceanOutcome crustacean_connection_parse(CrustaceanKey text) {
	return attempted([&] { return new ClusterConnectionString(toRef(text).toString()); });
}
ClusterConnectionString* crustacean_connection_at(CrustaceanManagementAddresses places, CrustaceanKey name) {
	const std::string key = newKey(name);
	return new ClusterConnectionString(toNetworkAddresses(places), StringRef(key));
}
ClusterConnectionString* crustacean_connection_renamed(ClusterConnectionString* connection, CrustaceanKey name) {
	auto renamed = new ClusterConnectionString(*connection);
	renamed->parseKey(newKey(name));
	return renamed;
}
ClusterConnectionString* crustacean_connection_copy(ClusterConnectionString* connection) {
	return new ClusterConnectionString(*connection);
}
void crustacean_connection_drop(ClusterConnectionString* connection) {
	delete connection;
}
void crustacean_connection_text(ClusterConnectionString* connection, CrustaceanCollector<CrustaceanKey> text) {
	const std::string contents = connection->toString();
	text(toCrustacean(StringRef(contents)));
}
void crustacean_connection_name(ClusterConnectionString* connection, CrustaceanCollector<CrustaceanKey> name) {
	const Key contents = connection->clusterKeyName();
	name(toCrustacean(contents));
}
ClusterConnectionString* crustacean_connection_nowhere() {
	return new ClusterConnectionString();
}
CrustaceanOutcome crustacean_connection_enlist(ClusterConnectionString* connection, CrustaceanKey place) {
	return attempted([&] {
		const std::string text = toRef(place).toString();
		const bool named = Hostname::isHostname(text);
		const NetworkAddress address = named ? NetworkAddress() : NetworkAddress::parse(text);
		if (named) {
			connection->hostnames.push_back(Hostname::parse(text));
		} else if (address.isValid()) {
			connection->coords.push_back(address);
		}
		return named || address.isValid() ? connection : nullptr;
	});
}
void crustacean_connection_members(ClusterConnectionString* connection, CrustaceanCollector<CrustaceanKey> members) {
	for (const Hostname& host : connection->hostnames) {
		members(toCrustacean(StringRef(host.toString())));
	}
	for (const NetworkAddress& address : connection->coords) {
		members(toCrustacean(StringRef(address.toString())));
	}
}
int32_t crustacean_council_residence(CrustaceanKey listing,
                                     CrustaceanKey attribute,
                                     CrustaceanCollector<CrustaceanKey> found) {
	try {
		const StorageServerInterface server = decodeServerListValue(toRef(listing));
		const Optional<Standalone<StringRef>> value = server.locality.get(toRef(attribute));
		if (value.present()) {
			found(toCrustacean(value.get()));
		}
		return error_code_success;
	} catch (Error& error) {
		return error.code();
	}
}
size_t crustacean_connection_size(ClusterConnectionString* connection) {
	return connection->hostnames.size() + connection->coords.size();
}
int32_t crustacean_connection_same_places(ClusterConnectionString* left, ClusterConnectionString* right) {
	return left->hostnames == right->hostnames && left->coords == right->coords;
}
void crustacean_connection_sort(ClusterConnectionString* connection) {
	std::sort(connection->hostnames.begin(), connection->hostnames.end());
	std::sort(connection->coords.begin(), connection->coords.end());
}
void crustacean_connection_assign(ClusterConnectionString* target, ClusterConnectionString* source) {
	*target = *source;
}
CrustaceanOperation* crustacean_connection_resolve(ClusterConnectionString* connection) {
	return toOperation(guarded([&] { return connection->tryResolveHostnames(); }));
}
void crustacean_council_take_addresses(std::vector<NetworkAddress>* found,
                                       CrustaceanCollector<CrustaceanAddress> addresses) {
	const std::unique_ptr<std::vector<NetworkAddress>> owned(found);
	std::for_each(
	    owned->begin(), owned->end(), [&](const NetworkAddress& address) { addresses(toCrustacean(address)); });
}
void crustacean_council_take_leaders(std::vector<Optional<LeaderInfo>>* found, CrustaceanCollector<int32_t> leaders) {
	const std::unique_ptr<std::vector<Optional<LeaderInfo>>> owned(found);
	std::for_each(
	    owned->begin(), owned->end(), [&](const Optional<LeaderInfo>& leader) { leaders(leader.present()); });
}
int32_t crustacean_council_take_choice(CrustaceanCouncilChoice* found, CrustaceanCollector<CrustaceanAddress> addresses) {
	const std::unique_ptr<CrustaceanCouncilChoice> owned(found);
	std::for_each(owned->coordinators.begin(), owned->coordinators.end(), [&](const NetworkAddress& address) {
		addresses(toCrustacean(address));
	});
	return int32_t(owned->result);
}

int32_t crustacean_council_recorded_name(CrustaceanBackupTransaction* transaction,
                                         CrustaceanCollector<CrustaceanKey> name) {
	const auto record = nativeTransaction(transaction).getDatabase()->getConnectionRecord();
	if (record) {
		const Key contents = record->getConnectionString().clusterKeyName();
		name(toCrustacean(contents));
	}
	return bool(record);
}
void crustacean_council_portrait(ProcessData* worker, CrustaceanCollector<CrustaceanKey> texts) {
	const std::string processClass = worker->processClass.toString();
	const std::string locality = worker->locality.toString();
	texts(toCrustacean(StringRef(processClass)));
	texts(toCrustacean(StringRef(locality)));
}
int32_t crustacean_council_is_reliable(CrustaceanAddress address) {
	return !g_network->isSimulated() ||
	       g_simulator->getProcessByAddress(toNetworkAddress(address))->isReliable();
}
CrustaceanOperation* crustacean_council_poll(ClusterConnectionString* connection) {
	return toOperation(guarded([&] {
		const ClientCoordinators council = membersOf(*connection);
		std::vector<Future<Optional<LeaderInfo>>> leaders;
		std::transform(council.clientLeaderServers.begin(),
		               council.clientLeaderServers.end(),
		               std::back_inserter(leaders),
		               [&](const ClientLeaderRegInterface& member) { return askForLeader(council, member); });
		return getAll(leaders);
	}));
}
CrustaceanOperation* crustacean_council_is_mutable(ClusterConnectionString* connection) {
	return toOperation(guarded([&] {
		return membersOf(*connection)
		    .clientLeaderServers[0]
		    .checkDescriptorMutable.getReply(CheckDescriptorMutableRequest());
	}));
}
int32_t crustacean_council_is_untried(CrustaceanKey stored) {
	const auto latest = proposedConnections.empty() ? proposedConnections.end() : proposedConnections.end() - 1;
	return !g_network->isSimulated() ||
	       std::none_of(proposedConnections.begin(), latest, [&](const std::string& proposed) {
		       return toRef(stored) == StringRef(proposed);
	       });
}
void crustacean_council_remember(ClusterConnectionString* connection) {
	proposedConnections.push_back(connection->toString());
}
void crustacean_council_forget() {
	proposedConnections.clear();
}
CrustaceanOutcome crustacean_council_protect(CrustaceanManagementAddresses coordinators) {
	return attempted([&] {
		const std::vector<NetworkAddress> places = toNetworkAddresses(coordinators);
		const size_t needed = g_network->isSimulated() ? places.size() / 2 + 1 : 0;
		std::for_each(places.begin(), places.begin() + needed, [](const NetworkAddress& coordinator) {
			const auto process = g_simulator->getProcessByAddress(coordinator);
			ASSERT(process->isReliable() || process->rebooting);
			protect(process->addresses, coordinator);
		});
	});
}
int32_t crustacean_council_protect_reliable(CrustaceanManagementAddresses coordinators) {
	return g_network->isSimulated() ? protectReliable(toNetworkAddresses(coordinators)) : -1;
}
CrustaceanOperation* crustacean_council_confirm(CrustaceanBackupTransaction* transaction, int32_t disabled) {
	return toOperation(guarded([&] {
		const bool simulatedWithout =
		    g_network->isSimulated() && g_simulator->configDBType == ConfigDBType::DISABLED;
		return disabled || simulatedWithout
		           ? Future<Void>(Void())
		           : crustaceanConfigurationAlive(nativeTransaction(transaction).getDatabase());
	}));
}

void crustacean_reform_retain(IQuorumChange* change) {
	change->addref();
}
void crustacean_reform_release(IQuorumChange* change) {
	change->delref();
}
void crustacean_reform_name(IQuorumChange* change, CrustaceanCollector<CrustaceanKey> name) {
	const std::string contents = change->getDesiredClusterKeyName();
	name(toCrustacean(StringRef(contents)));
}
CrustaceanOperation* crustacean_reform_desired(IQuorumChange* change,
                                               CrustaceanBackupTransaction* transaction,
                                               CrustaceanManagementAddresses current,
                                               ClusterConnectionString* connection) {
	return toOperation(guarded([&] {
		auto result = std::make_shared<CoordinatorsResult>(CoordinatorsResult::SUCCESS);
		Future<std::vector<NetworkAddress>> desired =
		    change->getDesiredCoordinators(&nativeTransaction(transaction),
		                                   toNetworkAddresses(current),
		                                   makeReference<ClusterConnectionMemoryRecord>(*connection),
		                                   *result);
		return map(desired, [result](std::vector<NetworkAddress> const& coordinators) {
			return CrustaceanCouncilChoice{ *result, coordinators };
		});
	}));
}

CrustaceanCouncilChoice* crustacean_council_keep_choice(int32_t result, CrustaceanManagementAddresses coordinators) {
	return new CrustaceanCouncilChoice{ CoordinatorsResult(result), toNetworkAddresses(coordinators) };
}
}

void crustaceanSpreadCoordinators(std::vector<NetworkAddress>& chosen,
                                  const std::vector<ProcessData>& workers,
                                  int desired,
                                  const std::set<AddressExclusion>& excluded) {
	std::vector<const ProcessData*> candidates;
	std::transform(workers.begin(), workers.end(), std::back_inserter(candidates), [](const ProcessData& worker) {
		return &worker;
	});
	const std::vector<CrustaceanAddress> servers = toManagementAddresses(excluded);
	crustacean_council_spread({ candidates.data(), candidates.size() },
	                          desired,
	                          { servers.data(), servers.size() },
	                          { &chosen, [](void* chosen, CrustaceanAddress address) {
		                           static_cast<std::vector<NetworkAddress>*>(chosen)->push_back(toNetworkAddress(address));
	                           } });
}
