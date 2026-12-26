#include "CrustaceanAutomatic.h"
#include "CrustaceanMetadata.h"
#include "fdbclient/Knobs.h"
#include "flow/UnitTest.h"

enum class CrustaceanAutomaticDuty : int32_t {
	Unset,
	Storage,
	Transaction,
	Log,
	CommitProxy,
	GrvProxy,
	Resolution,
	Stateless,
	Tester,
	Other
};
enum class CrustaceanAutomaticOrigin : int32_t { CommandLine, Automatic, Database, Unknown };
enum class CrustaceanAutomaticPlacementKind : int32_t { Released, Transaction };

struct CrustaceanAutomaticStaff {
	CrustaceanKey machine;
	CrustaceanAutomaticDuty duty;
	CrustaceanAutomaticOrigin origin;
};
struct CrustaceanAutomaticWish {
	int32_t isFixed;
	int32_t count;
};
struct CrustaceanAutomaticFacts {
	CrustaceanKey replication;
	int32_t machines;
	int32_t datacenters;
	const CrustaceanAutomaticStaff* processes;
	size_t processCount;
	CrustaceanAutomaticWish resolvers;
	CrustaceanAutomaticWish commitProxies;
	CrustaceanAutomaticWish grvProxies;
	CrustaceanAutomaticWish logs;
};
struct CrustaceanAutomaticPlacedProcess {
	CrustaceanAutomaticPlacementKind kind;
	int32_t index;
};
struct CrustaceanAutomaticPlan {
	int32_t old;
	int32_t automatic;
	int32_t desired;
};
struct CrustaceanAutomaticExtent {
	int32_t processes;
	int32_t machines;
};
struct CrustaceanAutomaticSuggested {
	CrustaceanAutomaticExtent cluster;
	CrustaceanAutomaticExtent before;
	CrustaceanAutomaticExtent after;
	CrustaceanAutomaticPlan resolvers;
	CrustaceanAutomaticPlan commitProxies;
	CrustaceanAutomaticPlan grvProxies;
	CrustaceanAutomaticPlan logs;
};

extern "C" int32_t crustacean_management_suggest(const CrustaceanAutomaticFacts*,
                                                 CrustaceanAutomaticSuggested*,
                                                 CrustaceanCollector<CrustaceanKey> replication,
                                                 CrustaceanCollector<CrustaceanAutomaticPlacedProcess> placements);

namespace {
struct Member {
	std::string address;
	std::string machine;
	ProcessClass role;
};

struct Survey {
	std::string replication;
	int32_t machines = 0;
	std::set<std::string> datacenters;
	std::vector<Member> members;
	CrustaceanAutomaticWish resolvers;
	CrustaceanAutomaticWish commitProxies;
	CrustaceanAutomaticWish grvProxies;
	CrustaceanAutomaticWish logs;
};

CrustaceanAutomaticDuty dutyOf(ProcessClass const& role) {
	switch (role.classType()) {
	case ProcessClass::UnsetClass:
		return CrustaceanAutomaticDuty::Unset;
	case ProcessClass::StorageClass:
		return CrustaceanAutomaticDuty::Storage;
	case ProcessClass::TransactionClass:
		return CrustaceanAutomaticDuty::Transaction;
	case ProcessClass::LogClass:
		return CrustaceanAutomaticDuty::Log;
	case ProcessClass::CommitProxyClass:
		return CrustaceanAutomaticDuty::CommitProxy;
	case ProcessClass::GrvProxyClass:
		return CrustaceanAutomaticDuty::GrvProxy;
	case ProcessClass::ResolutionClass:
		return CrustaceanAutomaticDuty::Resolution;
	case ProcessClass::StatelessClass:
		return CrustaceanAutomaticDuty::Stateless;
	case ProcessClass::TesterClass:
		return CrustaceanAutomaticDuty::Tester;
	default:
		return CrustaceanAutomaticDuty::Other;
	}
}
CrustaceanAutomaticOrigin originOf(ProcessClass const& role) {
	switch (role.classSource()) {
	case ProcessClass::CommandLineSource:
		return CrustaceanAutomaticOrigin::CommandLine;
	case ProcessClass::AutoSource:
		return CrustaceanAutomaticOrigin::Automatic;
	case ProcessClass::DBSource:
		return CrustaceanAutomaticOrigin::Database;
	default:
		return CrustaceanAutomaticOrigin::Unknown;
	}
}

CrustaceanAutomaticWish wishFor(StatusObjectReader configuration, std::string const& name, int usual) {
	int count = usual;
	const bool isFixed = configuration.get(name, count);
	if (!isFixed) {
		configuration.get("auto_" + name, count);
	}
	return { isFixed, count };
}

bool readMember(StatusObjectReader process, std::vector<Member>& members) {
	const bool isExcluded = process.has("excluded") && process.last().get_bool();
	std::string address, source, type, machine;
	const bool isComplete = isExcluded || (process.get("address", address) && process.get("class_source", source) &&
	                                       process.get("class_type", type) && process.get("machine_id", machine));
	if (isComplete && !isExcluded) {
		members.push_back({ address, machine, ProcessClass(type, source) });
	}
	return isComplete;
}

Optional<Survey> surveyed(StatusObject const& status) {
	Survey survey;
	StatusObjectReader root(status), cluster, configuration, machines, processes;
	const bool isDescribed = root.get("cluster", cluster) && cluster.get("configuration", configuration) &&
	                         configuration.get("redundancy.factor", survey.replication) &&
	                         cluster.get("machines", machines) && cluster.get("processes", processes);
	if (!isDescribed) {
		return {};
	}
	for (auto const& entry : machines.obj()) {
		std::string datacenter;
		if (StatusObjectReader(entry.second).get("datacenter_id", datacenter)) {
			survey.datacenters.insert(datacenter);
		}
		survey.machines++;
	}
	const auto& known = processes.obj();
	if (!std::all_of(known.begin(), known.end(), [&](auto const& entry) {
		    return readMember(StatusObjectReader(entry.second), survey.members);
	    })) {
		return {};
	}
	survey.resolvers = wishFor(configuration, "resolvers", CLIENT_KNOBS->DEFAULT_AUTO_RESOLVERS);
	survey.commitProxies = wishFor(configuration, "commit_proxies", CLIENT_KNOBS->DEFAULT_AUTO_COMMIT_PROXIES);
	survey.grvProxies = wishFor(configuration, "grv_proxies", CLIENT_KNOBS->DEFAULT_AUTO_GRV_PROXIES);
	survey.logs = wishFor(configuration, "logs", CLIENT_KNOBS->DEFAULT_AUTO_LOGS);
	return survey;
}

void keepText(void* text, CrustaceanKey item) {
	*static_cast<std::string*>(text) = toRef(item).toString();
}
void keepPlacement(void* placements, CrustaceanAutomaticPlacedProcess item) {
	static_cast<std::vector<CrustaceanAutomaticPlacedProcess>*>(placements)->push_back(item);
}

ConfigureAutoResult suggestionFor(Survey const& survey) {
	std::vector<CrustaceanAutomaticStaff> staff;
	for (auto const& member : survey.members) {
		staff.push_back({ toCrustacean(StringRef(member.machine)), dutyOf(member.role), originOf(member.role) });
	}
	const CrustaceanAutomaticFacts facts = { toCrustacean(StringRef(survey.replication)),
		                            survey.machines,
		                            int32_t(survey.datacenters.size()),
		                            staff.data(),
		                            staff.size(),
		                            survey.resolvers,
		                            survey.commitProxies,
		                            survey.grvProxies,
		                            survey.logs };
	CrustaceanAutomaticSuggested found;
	std::vector<CrustaceanAutomaticPlacedProcess> placements;
	ConfigureAutoResult result;
	if (!crustacean_management_suggest(
	        &facts, &found, { &result.auto_replication, &keepText }, { &placements, &keepPlacement })) {
		return ConfigureAutoResult();
	}
	result.old_replication = survey.replication;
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
	for (auto const& placement : placements) {
		result.address_class[NetworkAddress::parse(survey.members[placement.index].address)] =
		    placement.kind == CrustaceanAutomaticPlacementKind::Released
		        ? ProcessClass(ProcessClass::UnsetClass, ProcessClass::CommandLineSource)
		        : ProcessClass(ProcessClass::TransactionClass, ProcessClass::AutoSource);
	}
	return result;
}
} // namespace

ConfigureAutoResult crustaceanSuggestion(StatusObject const& status) {
	const Optional<Survey> survey = surveyed(status);
	return survey.present() ? suggestionFor(survey.get()) : ConfigureAutoResult();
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
