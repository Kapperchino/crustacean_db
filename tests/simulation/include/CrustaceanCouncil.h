#pragma once
#include "CrustaceanManagement.h"
#include "fdbclient/CoordinationInterface.h"

struct CrustaceanCouncilChoice {
	CoordinatorsResult result;
	std::vector<NetworkAddress> coordinators;
};

template <>
struct CrustaceanDecoded<CrustaceanCouncilChoice> {
	static CrustaceanCouncilChoice decode(uint64_t value) { return crustaceanTakeResult<CrustaceanCouncilChoice>(value); }
};
template <>
struct CrustaceanDecoded<CoordinatorsResult> {
	static CoordinatorsResult decode(uint64_t value) { return CoordinatorsResult(value); }
};
template <>
struct CrustaceanDecoded<Optional<CoordinatorsResult>> {
	static Optional<CoordinatorsResult> decode(uint64_t value) {
		return value == uint64_t(-1) ? Optional<CoordinatorsResult>() : CoordinatorsResult(value);
	}
};
template <>
struct CrustaceanDecoded<Optional<ClusterConnectionString>> {
	static Optional<ClusterConnectionString> decode(uint64_t value) {
		return value ? crustaceanTakeResult<ClusterConnectionString>(value) : Optional<ClusterConnectionString>();
	}
};

extern "C" {
uint64_t crustacean_council_choose(CrustaceanBackupTransaction*,
                                   int32_t desired,
                                   CrustaceanManagementAddresses current,
                                   ClusterConnectionString*,
                                   CrustaceanCompletion);
uint64_t crustacean_council_change(DatabaseContext*, IQuorumChange*, CrustaceanCompletion);
uint64_t crustacean_council_reinstate(DatabaseContext*,
                                      CrustaceanBackupTransaction*,
                                      ClusterConnectionString* proposed,
                                      CrustaceanKey name,
                                      int32_t configurationDisabled,
                                      CrustaceanCompletion);
uint64_t crustacean_council_connection(DatabaseContext*, CrustaceanCompletion);
}

void crustaceanSpreadCoordinators(std::vector<NetworkAddress>& chosen,
                                  const std::vector<ProcessData>& workers,
                                  int desired,
                                  const std::set<AddressExclusion>& excluded);
Future<Void> crustaceanConfigurationAlive(Database const& cx);

inline Future<std::vector<NetworkAddress>> crustaceanDesiredCoordinators(
    Transaction* tr,
    int desired,
    const std::vector<NetworkAddress>& oldCoordinators,
    const Reference<IClusterConnectionRecord>& ccr,
    CoordinatorsResult& err) {
	std::vector<CrustaceanAddress> current;
	for (const NetworkAddress& coordinator : oldCoordinators) {
		current.push_back(toCrustacean(coordinator));
	}
	Future<CrustaceanCouncilChoice> choice =
	    crustaceanManaged<CrustaceanCouncilChoice>(crustacean_council_choose,
	                                        toBackupTransaction(tr),
	                                        desired,
	                                        CrustaceanManagementAddresses{ current.data(), current.size() },
	                                        new ClusterConnectionString(ccr->getConnectionString()));
	return map(choice, [&err, oldCoordinators](CrustaceanCouncilChoice chosen) {
		err = chosen.result == CoordinatorsResult::SUCCESS ? err : chosen.result;
		return chosen.result == CoordinatorsResult::SAME_NETWORK_ADDRESSES ? oldCoordinators : chosen.coordinators;
	});
}
