#include "fdbserver/ServerDBInfo.actor.h"

#include "../harness.h"
#include "areas.h"
#include "values.h"

namespace {

std::set<double> bands(int size, double first) {
	std::vector<double> values = many(size, [&](int index) { return first + index; });
	return std::set<double>(values.begin(), values.end());
}

LatencyBandConfig latencyBands(int size) {
	LatencyBandConfig config;
	config.grvConfig.bands = bands(size, 0.5);
	config.readConfig.bands = bands(size, 1.5);
	config.readConfig.maxReadBytes = maybe(size, 1);
	config.readConfig.maxKeySelectorOffset = maybe(size, 2);
	config.commitConfig.bands = bands(size, 2.5);
	config.commitConfig.maxCommitBytes = maybe(size, 3);
	return config;
}

ClientDBInfo client(int size) {
	ClientDBInfo info;
	info.id = uid(4);
	info.grvProxies = many(size, sample::grvProxy);
	info.commitProxies = many(size, sample::commitProxy);
	info.forward = maybe(size, Value("elsewhere"_sr));
	info.history = many(size, [](int index) {
		VersionHistory history(5 + index);
		static_cast<VectorRef<MutationRef>&>(history.mutations) = mutations(history.mutations.arena(), index);
		return history;
	});
	info.clusterId = uid(8);
	info.encryptKeyProxy = maybe(size, sample::encryptKeyProxy(size));
	info.tenantMode = TenantMode::REQUIRED;
	info.clusterType = ClusterType::METACLUSTER_DATA;
	info.metaclusterName = maybe(size, ClusterName("meta"_sr));
	return info;
}

ServerDBInfo information(int size) {
	ServerDBInfo info;
	info.id = uid(9);
	info.clusterInterface = sample::controller();
	info.client = client(size);
	info.distributor = maybe(size, sample::distributor(size));
	info.master = sample::master(size);
	info.ratekeeper = maybe(size, sample::ratekeeper(size));
	info.blobManager = maybe(size, sample::blobManager(size));
	info.blobMigrator = maybe(size, sample::blobMigrator(size));
	info.consistencyScan = maybe(size, sample::consistencyScan(size));
	info.resolvers = many(size, sample::resolver);
	info.recoveryCount = 10;
	info.recoveryState = RecoveryState::ACCEPTING_COMMITS;
	info.masterLifetime.ccID = uid(11);
	info.masterLifetime.count = 12;
	info.logSystemConfig = sample::logSystem(size);
	info.priorCommittedLogServers = many(size, [](int index) { return uid(13 + index); });
	info.latencyBandConfig = maybe(size, latencyBands(size));
	info.infoGeneration = 16;
	return info;
}

}

void database() {
	each_answer("information", information);
	ServerDBInfo unmeasured = information(0);
	unmeasured.latencyBandConfig = latencyBands(0);
	answer("unmeasured", unmeasured);
	stream("unmeasured_streamed", unmeasured);
	for (int size : sizes) {
		stream("streamed/" + std::to_string(size), information(size));
	}
	visit("get_information", awaiting(GetServerDBInfoRequest{ uid(17) }, 18));
	each("update_information", [](int size) {
		UpdateServerDBInfoRequest request;
		request.serializedDbInfo =
		    BinaryWriter::toValue(information(0), AssumeVersion(currentProtocolVersion()));
		request.broadcastInfo = many(size, reachable);
		return awaiting(request, 19);
	});
	each_answer("missed_endpoints", [](int size) { return many(size, reachable); });
}
