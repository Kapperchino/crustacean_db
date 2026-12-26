#include "CrustaceanAutomatic.h"
#include "CrustaceanManagement.h"
#include "CrustaceanMarks.h"
#include "fdbclient/json_spirit/json_spirit_writer_template.h"
#include "fdbclient/Knobs.h"
#include "flow/UnitTest.h"

struct CrustaceanAutomaticExtent {
	int32_t processes;
	int32_t machines;
};
struct CrustaceanAutomaticSuggested {
	CrustaceanAutomaticExtent cluster;
	CrustaceanAutomaticExtent before;
	CrustaceanAutomaticExtent after;
	CrustaceanChangePlan resolvers;
	CrustaceanChangePlan commitProxies;
	CrustaceanChangePlan grvProxies;
	CrustaceanChangePlan logs;
};

extern "C" int32_t crustacean_management_suggest(CrustaceanKey status,
                                                 CrustaceanAutomaticSuggested*,
                                                 CrustaceanCollector<CrustaceanKey> replications,
                                                 CrustaceanCollector<CrustaceanChangeAssignment> assignments);

namespace {
void keepText(void* texts, CrustaceanKey item) {
	static_cast<std::vector<std::string>*>(texts)->push_back(toRef(item).toString());
}
void keepAssignment(void* roles, CrustaceanChangeAssignment item) {
	(*static_cast<std::map<NetworkAddress, ProcessClass>*>(roles))[toNetworkAddress(item.address)] =
	    ProcessClass(ProcessClass::ClassType(item.role.kind), ProcessClass::ClassSource(item.role.source));
}
} // namespace

ConfigureAutoResult crustaceanSuggestion(StatusObject const& status) {
	const std::string text = json_spirit::write_string(json_spirit::mValue(status));
	CrustaceanAutomaticSuggested found;
	std::vector<std::string> replications;
	ConfigureAutoResult result;
	if (crustacean_management_suggest(toCrustacean(StringRef(text)),
	                                  &found,
	                                  { &replications, &keepText },
	                                  { &result.address_class, &keepAssignment })) {
		result.old_replication = replications[0];
		result.auto_replication = replications[1];
		result.processes = found.cluster.processes;
		result.machines = found.cluster.machines;
		result.old_processes_with_transaction = found.before.processes;
		result.old_machines_with_transaction = found.before.machines;
		result.auto_processes_with_transaction = found.after.processes;
		result.auto_machines_with_transaction = found.after.machines;
		result.old_resolvers = found.resolvers.old;
		result.auto_resolvers = found.resolvers.automatic;
		result.desired_resolvers = found.resolvers.desired;
		result.old_commit_proxies = found.commitProxies.old;
		result.auto_commit_proxies = found.commitProxies.automatic;
		result.desired_commit_proxies = found.commitProxies.desired;
		result.old_grv_proxies = found.grvProxies.old;
		result.auto_grv_proxies = found.grvProxies.automatic;
		result.desired_grv_proxies = found.grvProxies.desired;
		result.old_logs = found.logs.old;
		result.auto_logs = found.logs.automatic;
		result.desired_logs = found.logs.desired;
	}
	return result;
}

#ifdef CRUSTACEAN_SHADOW
namespace {
std::string pick(std::vector<std::string> const& names) {
	return deterministicRandom()->randomChoice(names);
}

StatusObject inventedStatus() {
	StatusObject configuration, machines, processes, cluster, status, redundancy;
	redundancy["factor"] = pick({ "single",
	                              "double",
	                              "fast_recovery_double",
	                              "triple",
	                              "fast_recovery_triple",
	                              "three_datacenter",
	                              "three_datacenter_fallback",
	                              "three_data_hall",
	                              "three_data_hall_fallback",
	                              "one_satellite" });
	configuration["redundancy"] = redundancy;
	for (auto const& name : { "resolvers", "commit_proxies", "grv_proxies", "logs" }) {
		if (deterministicRandom()->coinflip()) {
			configuration[(deterministicRandom()->coinflip() ? "auto_" : "") + std::string(name)] =
			    deterministicRandom()->randomInt(1, 9);
		}
	}
	const int machineCount = deterministicRandom()->randomInt(1, 40);
	const int most = deterministicRandom()->randomInt(1, 9);
	const bool isMixed = deterministicRandom()->coinflip();
	for (int i = 0; i < machineCount; i++) {
		StatusObject machine;
		machine["datacenter_id"] = deterministicRandom()->random01() < 0.002 ? "dc1" : "dc0";
		const std::string name = format("machine%d", i);
		machines[name] = machine;
		const int here = deterministicRandom()->randomInt(1, most + 1);
		for (int j = 0; j < here; j++) {
			StatusObject process;
			process["address"] = format("10.0.%d.%d:4500", i, j + 1);
			process["machine_id"] = name;
			process["class_type"] = isMixed && deterministicRandom()->random01() < 0.3
			                            ? pick({ "storage",
			                                     "transaction",
			                                     "log",
			                                     "commit_proxy",
			                                     "grv_proxy",
			                                     "resolution",
			                                     "stateless",
			                                     "test",
			                                     "master" })
			                            : "unset";
			process["class_source"] = deterministicRandom()->random01() < 0.9
			                              ? "command_line"
			                              : pick({ "configure_auto", "set_class", "unknown" });
			if (deterministicRandom()->random01() < 0.1) {
				process["excluded"] = deterministicRandom()->coinflip();
			}
			if (deterministicRandom()->random01() < 0.0005) {
				process.erase(pick({ "address", "machine_id", "class_type", "class_source" }));
			}
			processes[deterministicRandom()->randomUniqueID().toString()] = process;
		}
	}
	cluster["configuration"] = configuration;
	cluster["machines"] = machines;
	cluster["processes"] = processes;
	status["cluster"] = cluster;
	return status;
}

std::string described(ConfigureAutoResult const& result) {
	std::string text = result.old_replication + ' ' + result.auto_replication;
	for (int number : { result.processes,
	                    result.machines,
	                    result.old_commit_proxies,
	                    result.old_grv_proxies,
	                    result.old_resolvers,
	                    result.old_logs,
	                    result.old_processes_with_transaction,
	                    result.old_machines_with_transaction,
	                    result.auto_commit_proxies,
	                    result.auto_grv_proxies,
	                    result.auto_resolvers,
	                    result.auto_logs,
	                    result.auto_processes_with_transaction,
	                    result.auto_machines_with_transaction,
	                    result.desired_commit_proxies,
	                    result.desired_grv_proxies,
	                    result.desired_resolvers,
	                    result.desired_logs }) {
		text += format(" %d", number);
	}
	for (auto const& [address, role] : result.address_class) {
		text += format(" %s=%s/%s", address.toString().c_str(), role.toString().c_str(), role.sourceString().c_str());
	}
	return text;
}
} // namespace

TEST_CASE("Lcrustacean/management/automatic") {
	int valid = 0;
	for (int i = 0; i < 5000; i++) {
		const StatusObject status = inventedStatus();
		const ConfigureAutoResult expected = crustaceanConfigurationTwin(status);
		ASSERT_EQ(described(expected), described(crustaceanSuggestion(status)));
		valid += expected.isValid();
	}
	TraceEvent("CrustaceanAutomaticConfigurations").detail("Valid", valid);
	ASSERT_GT(valid, 500);
	return Void();
}
#endif
