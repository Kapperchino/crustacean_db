#pragma once
#include "CrustaceanServerMeter.h"
#include "CrustaceanTenancy.h"

extern "C" {
int64_t crustacean_crew_data_in_flight(CrustaceanCrew);
int64_t crustacean_crew_reads_in_flight(CrustaceanCrew);
}

template <class Items, class Name>
std::string crustaceanListed(const Items& items, Name name) {
	std::string text;
	for (const auto& item : items) {
		text += name(item) + " ";
	}
	return items.empty() ? "[unset]" : text;
}

TCServerInfo::TCServerInfo(StorageServerInterface ssi,
                           DDTeamCollection* collection,
                           ProcessClass processClass,
                           bool inDesiredDC,
                           Reference<LocalitySet> storageServerSet,
                           Version addedVersion)
  : id(ssi.id()), inDesiredDC(inDesiredDC), collection(collection), addedVersion(addedVersion), lastKnownInterface(ssi),
    lastKnownClass(processClass), storeType(KeyValueStoreType::END), dataInFlightToServer(0),
    onInterfaceChanged(interfaceChanged.getFuture()), onRemoved(removed.getFuture()), onTSSPairRemoved(Never()) {
	if (!ssi.isTss()) {
		const auto site = crustaceanAttributes(ssi.locality);
		crustacean_roster_admit(collection, crustaceanServer(id), { site.data(), site.size() });
	}
}
TCServerInfo::~TCServerInfo() {
	crustacean_roster_forget(collection, crustaceanServer(id));
	if (collection && ssVersionTooFarBehind.get() && !lastKnownInterface.isTss()) {
		collection->removeLaggingStorageServer(lastKnownInterface.locality.zoneId().get());
	}
}
bool TCServerInfo::isWigglePausedServer() const {
	return collection && collection->isWigglePausedServer(id);
}
Future<Void> TCServerInfo::updateServerMetrics() {
	return crustaceanMeter(this, Reference<TCServerInfo>());
}
Future<Void> TCServerInfo::updateServerMetrics(Reference<TCServerInfo> server) {
	return crustaceanMeter(server.getPtr(), server);
}
Future<Void> TCServerInfo::serverMetricsPolling(Reference<IDDTxnProcessor> txnProcessor) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_meter_rounds_hold(new CrustaceanMeterRounds{ this, txnProcessor }, completion);
	});
}
void TCServerInfo::updateInDesiredDC(std::vector<Optional<Key>> const& includedDCs) {
	inDesiredDC = includedDCs.empty() || std::count(includedDCs.begin(), includedDCs.end(), lastKnownInterface.locality.dcId());
}
void TCServerInfo::cancel() {
	tracker.cancel();
	collection = nullptr;
}
void TCServerInfo::updateLastKnown(StorageServerInterface const& ssi, ProcessClass processClass) {
	lastKnownInterface = ssi;
	lastKnownClass = processClass;
	const auto site = crustaceanAttributes(ssi.locality);
	crustacean_roster_relocate(collection, crustaceanServer(id), { site.data(), site.size() });
}
Future<Void> TCServerInfo::updateStoreType() {
	return store(storeType,
	             brokenPromiseToNever(lastKnownInterface.getKeyValueStoreType.getReplyWithTaskID<KeyValueStoreType>(
	                 TaskPriority::DataDistribution)));
}
std::pair<int64_t, int64_t> TCServerInfo::spaceBytes(bool includeInFlight) const {
	const auto& metrics = getMetrics();
	return { metrics.available.bytes - (includeInFlight ? getDataInFlightToServer() : 0), metrics.capacity.bytes };
}
int64_t TCServerInfo::loadBytes() const {
	return getMetrics().load.bytes;
}
int64_t TCServerInfo::getStorageQueueSize() const {
	return getMetrics().bytesInput - getMetrics().bytesDurable;
}
void TCServerInfo::markTeamUnhealthy(int teamIndex) {
	getTeams()[teamIndex]->setHealthy(false);
}
std::vector<Reference<TCTeamInfo>> TCServerInfo::getTeams() const {
	return CrustaceanTenancy(collection).teamsOf(id);
}

TCMachineInfo::TCMachineInfo(Reference<TCServerInfo> server, const LocalityEntry& entry)
  : machineID(server->getLastKnownInterface().locality.zoneId().get()), localityEntry(entry) {}
Reference<TCMachineInfo> TCMachineInfo::clone() const {
	auto copy = Reference<TCMachineInfo>(new TCMachineInfo);
	copy->serversOnMachine = serversOnMachine;
	copy->machineID = machineID;
	copy->machineTeams = machineTeams;
	copy->localityEntry = localityEntry;
	return copy;
}
std::string TCMachineInfo::getServersIDStr() const {
	return crustaceanListed(serversOnMachine, [](const auto& server) { return server->getId().toString(); });
}

TCMachineTeamInfo::TCMachineTeamInfo(std::vector<Reference<TCMachineInfo>> const& machines)
  : _id(deterministicRandom()->randomUniqueID()), machines(machines) {
	for (const auto& machine : machines) {
		machineIDs.push_back(machine->machineID);
	}
	std::sort(machineIDs.begin(), machineIDs.end());
}
std::string TCMachineTeamInfo::getMachineIDsStr() const {
	return crustaceanListed(machineIDs, [](const auto& id) { return id.contents().toString(); });
}

TCTeamInfo::TCTeamInfo(std::vector<Reference<TCServerInfo>> const& servers, Optional<Reference<TCTenantInfo>> tenant)
  : servers(servers), tenant(tenant), healthy(true), wrongConfiguration(false),
    priority(SERVER_KNOBS->PRIORITY_TEAM_HEALTHY), id(deterministicRandom()->randomUniqueID()) {
	if (servers.empty()) {
		TraceEvent(SevInfo, "ConstructTCTeamFromEmptyServers").log();
	}
	for (const auto& server : servers) {
		serverIDs.push_back(server->getId());
	}
	crustacean_team_open(this, SERVER_KNOBS->PRIORITY_TEAM_HEALTHY);
}
TCTeamInfo::~TCTeamInfo() {
	crustacean_team_close(this);
}
bool TCTeamInfo::isWrongConfiguration() const {
	return crustacean_team_configuration(this) == CrustaceanTeamAnswer::Yes;
}
void TCTeamInfo::setWrongConfiguration(bool wrongConfiguration) {
	crustacean_team_configure(this, crustaceanAnswer(wrongConfiguration));
}
bool TCTeamInfo::isHealthy() const {
	return !crustacean_team_unhealthy(this);
}
void TCTeamInfo::setHealthy(bool h) {
	crustacean_team_assess(this, !h);
}
int TCTeamInfo::getPriority() const {
	return crustacean_team_priority(this);
}
void TCTeamInfo::setPriority(int p) {
	crustacean_team_prioritize(this, p);
}
std::string TCTeamInfo::serversToString(std::vector<UID> servers) {
	std::sort(servers.begin(), servers.end());
	return crustaceanListed(servers, [](const UID& id) { return id.toString(); });
}
std::vector<StorageServerInterface> TCTeamInfo::getLastKnownServerInterfaces() const {
	std::vector<StorageServerInterface> interfaces;
	for (const auto& server : servers) {
		interfaces.push_back(server->getLastKnownInterface());
	}
	return interfaces;
}
std::string TCTeamInfo::getServerIDsStr() const {
	return serversToString(serverIDs);
}
void TCTeamInfo::addDataInFlightToTeam(int64_t delta) {
	for (const auto& server : servers) {
		server->incrementDataInFlightToServer(delta);
		CrustaceanServerMeter::measure(*server);
	}
}
void TCTeamInfo::addReadInFlightToTeam(int64_t delta) {
	for (const auto& server : servers) {
		server->incrementReadInFlightToServer(delta);
		CrustaceanServerMeter::measure(*server);
	}
}
int64_t TCTeamInfo::getDataInFlightToTeam() const {
	return crustacean_crew_data_in_flight(CrustaceanTeamMembers(servers));
}
int64_t TCTeamInfo::getReadInFlightToTeam() const {
	return crustacean_crew_reads_in_flight(CrustaceanTeamMembers(servers));
}
Optional<int64_t> TCTeamInfo::getLongestStorageQueueSize() const {
	const int64_t longest = crustacean_crew_longest_queue(CrustaceanTeamMembers(servers));
	return longest < 0 ? Optional<int64_t>() : longest;
}
int64_t TCTeamInfo::getLoadBytes(bool includeInFlight, double inflightPenalty) const {
	return crustacean_crew_load(CrustaceanTeamMembers(servers), includeInFlight, inflightPenalty, crustaceanSpaceRules());
}
double TCTeamInfo::getReadLoad(bool includeInFlight, double inflightPenalty) const {
	return crustacean_crew_read_load(CrustaceanTeamMembers(servers), includeInFlight, inflightPenalty);
}
double TCTeamInfo::getAverageCPU() const {
	return crustacean_crew_average_cpu(CrustaceanTeamMembers(servers));
}
int64_t TCTeamInfo::getMinAvailableSpace(bool includeInFlight) const {
	return crustacean_crew_least_space(CrustaceanTeamMembers(servers), includeInFlight);
}
double TCTeamInfo::getMinAvailableSpaceRatio(bool includeInFlight) const {
	return crustacean_crew_least_ratio(CrustaceanTeamMembers(servers), includeInFlight);
}
bool TCTeamInfo::hasHealthyAvailableSpace(double minRatio) const {
	return crustacean_crew_has_room(CrustaceanTeamMembers(servers), minRatio, crustaceanSpaceRules());
}
bool TCTeamInfo::isOptimal() const {
	return std::all_of(servers.begin(), servers.end(), [](const Reference<TCServerInfo>& server) {
		return server->getLastKnownClass().machineClassFitness(ProcessClass::Storage) <= ProcessClass::UnsetFit;
	});
}
bool TCTeamInfo::hasServer(const UID& server) const {
	return std::count(serverIDs.begin(), serverIDs.end(), server);
}
bool TCTeamInfo::hasWigglePausedServer() const {
	return std::any_of(servers.begin(), servers.end(), [](const Reference<TCServerInfo>& server) {
		return server->isWigglePausedServer();
	});
}
void TCTeamInfo::addServers(const std::vector<UID>& servers) {
	serverIDs.insert(serverIDs.end(), servers.begin(), servers.end());
}
Future<Void> TCTeamInfo::updateStorageMetrics() {
	std::vector<Future<Void>> updates;
	for (const auto& server : servers) {
		updates.push_back(TCServerInfo::updateServerMetrics(server));
	}
	return waitForAll(updates);
}
