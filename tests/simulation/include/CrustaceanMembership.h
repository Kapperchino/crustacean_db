#pragma once
#include "CrustaceanAssignments.h"

enum class CrustaceanVantage : int32_t { Management, Data };
enum class CrustaceanRigor : int32_t { Careful, Forced };
enum class CrustaceanModeCheck : int32_t { Omitted, Required };

enum class CrustaceanRestoreAuthority : int32_t { DataCluster, ManagementCluster };
enum class CrustaceanRestoreEffect : int32_t { Applied, Rehearsed };
enum class CrustaceanRestoreInsistence : int32_t { Absent, Forced };

struct CrustaceanRestoreManner {
	CrustaceanRestoreAuthority authority;
	CrustaceanRestoreEffect effect;
	CrustaceanRestoreInsistence joining;
	CrustaceanRestoreInsistence prefixReuse;
};

Future<Void> crustaceanRestoreCluster(CrustaceanAssignmentDesk*,
                                      ClusterNameRef,
                                      const std::string& connectionString,
                                      CrustaceanRestoreManner,
                                      std::vector<std::string>* messages);
Future<Void> crustaceanRegisterCluster(CrustaceanAssignmentDesk*,
                                       ClusterNameRef,
                                       const std::string& connectionString,
                                       int tenantGroups);
Future<bool> crustaceanRemoveCluster(CrustaceanAssignmentDesk*,
                                     ClusterNameRef,
                                     CrustaceanVantage,
                                     CrustaceanRigor,
                                     double patience);
Future<Optional<std::string>> crustaceanCreateMetacluster(CrustaceanAssignmentDesk*,
                                                          ClusterNameRef,
                                                          int64_t tenantIdPrefix,
                                                          CrustaceanModeCheck);
Future<Void> crustaceanDecommissionMetacluster(CrustaceanAssignmentDesk*);
