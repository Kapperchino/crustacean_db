#include "CrustaceanMembership.h"
#include "fdbclient/Knobs.h"

struct CrustaceanClusterApplication {
	CrustaceanKey name, connectionString;
	int32_t tenantGroups;
	int32_t batch;
};
struct CrustaceanClusterRemoval {
	CrustaceanKey name;
	CrustaceanVantage vantage;
	CrustaceanRigor rigor;
	double patience;
	int32_t batch;
};
struct CrustaceanRestoreLimits {
	int64_t tenants;
	int64_t tombstoneVersions;
};
struct CrustaceanClusterRestoration {
	CrustaceanKey name, connectionString;
	CrustaceanRestoreManner manner;
	CrustaceanRestoreLimits limits;
	int32_t batch;
};

extern "C" {
uint64_t crustacean_membership_restore(CrustaceanAssignmentDesk*,
                                       CrustaceanClusterRestoration,
                                       std::vector<std::string>* messages,
                                       CrustaceanCompletion);
void crustacean_membership_tell(std::vector<std::string>* messages, CrustaceanKey message) {
	messages->push_back(toRef(message).toString());
}
uint64_t crustacean_membership_register(CrustaceanAssignmentDesk*, CrustaceanClusterApplication, CrustaceanCompletion);
uint64_t crustacean_membership_remove(CrustaceanAssignmentDesk*, CrustaceanClusterRemoval, CrustaceanCompletion);
uint64_t crustacean_membership_found(CrustaceanAssignmentDesk*,
                                     CrustaceanKey name,
                                     int64_t prefix,
                                     CrustaceanModeCheck,
                                     CrustaceanCompletion);
uint64_t crustacean_membership_dissolve(CrustaceanAssignmentDesk*, CrustaceanCompletion);
}

Future<Void> crustaceanRestoreCluster(CrustaceanAssignmentDesk* desk,
                                      ClusterNameRef name,
                                      const std::string& connectionString,
                                      CrustaceanRestoreManner manner,
                                      std::vector<std::string>* messages) {
	const CrustaceanRestoreLimits limits{ CLIENT_KNOBS->MAX_TENANTS_PER_CLUSTER,
		                                  CLIENT_KNOBS->TENANT_TOMBSTONE_CLEANUP_INTERVAL *
		                                      CLIENT_KNOBS->VERSIONS_PER_SECOND };
	const CrustaceanClusterRestoration restoration{ toCrustacean(name),
		                                            toCrustacean(StringRef(connectionString)),
		                                            manner,
		                                            limits,
		                                            CLIENT_KNOBS->METACLUSTER_RESTORE_BATCH_SIZE };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_membership_restore(desk, restoration, messages, completion);
	});
}

Future<Void> crustaceanRegisterCluster(CrustaceanAssignmentDesk* desk,
                                       ClusterNameRef name,
                                       const std::string& connectionString,
                                       int tenantGroups) {
	const CrustaceanClusterApplication application{ toCrustacean(name),
		                                            toCrustacean(StringRef(connectionString)),
		                                            tenantGroups,
		                                            CLIENT_KNOBS->REMOVE_CLUSTER_TENANT_BATCH_SIZE };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_membership_register(desk, application, completion);
	});
}

Future<bool> crustaceanRemoveCluster(CrustaceanAssignmentDesk* desk,
                                     ClusterNameRef name,
                                     CrustaceanVantage vantage,
                                     CrustaceanRigor rigor,
                                     double patience) {
	const CrustaceanClusterRemoval removal{
		toCrustacean(name), vantage, rigor, patience, CLIENT_KNOBS->REMOVE_CLUSTER_TENANT_BATCH_SIZE
	};
	return map(CrustaceanActor<int64_t>::run([&](CrustaceanCompletion completion) {
		           return crustacean_membership_remove(desk, removal, completion);
	           }),
	           [](int64_t delivered) { return delivered != 0; });
}

Future<Optional<std::string>> crustaceanCreateMetacluster(CrustaceanAssignmentDesk* desk,
                                                          ClusterNameRef name,
                                                          int64_t tenantIdPrefix,
                                                          CrustaceanModeCheck modeCheck) {
	return map(CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		           return crustacean_membership_found(
		               desk, toCrustacean(name), tenantIdPrefix, modeCheck, completion);
	           }),
	           [](const Value& complaint) {
		           return complaint.empty() ? Optional<std::string>() : Optional<std::string>(complaint.toString());
	           });
}

Future<Void> crustaceanDecommissionMetacluster(CrustaceanAssignmentDesk* desk) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_membership_dissolve(desk, completion); });
}
