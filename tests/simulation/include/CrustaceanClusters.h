#pragma once
#include "CrustaceanTenantBook.h"
#include "fdbclient/NativeAPI.actor.h"
#include "metacluster/MetaclusterMetrics.h"
#include "metacluster/MetaclusterTypes.h"
#include <map>

using CrustaceanKnownClusters = std::map<ClusterName, metacluster::DataClusterMetadata>;
using CrustaceanAssignedEntries = std::vector<std::pair<TenantName, metacluster::MetaclusterTenantMapEntry>>;
using CrustaceanAssignedGroups = std::vector<std::pair<TenantGroupName, metacluster::MetaclusterTenantGroupEntry>>;

Future<Optional<metacluster::DataClusterMetadata>> crustaceanCluster(CrustaceanBackupTransaction*,
                                                                     ClusterNameRef,
                                                                     CrustaceanTenancyManner);
Future<CrustaceanKnownClusters> crustaceanClusters(CrustaceanBackupTransaction*,
                                                   ClusterNameRef begin,
                                                   ClusterNameRef end,
                                                   int limit,
                                                   CrustaceanTenancyManner);
void crustaceanReviseCluster(CrustaceanBackupTransaction*,
                             ClusterNameRef,
                             const metacluster::DataClusterEntry& previous,
                             const Optional<ClusterConnectionString>& connectionString,
                             const Optional<metacluster::DataClusterEntry>& updated);
Future<CrustaceanTenantNames> crustaceanAssignedNames(CrustaceanBackupTransaction*,
                                                      TenantNameRef begin,
                                                      TenantNameRef end,
                                                      int limit,
                                                      int offset);
Future<CrustaceanAssignedEntries> crustaceanAssignedEntries(CrustaceanBackupTransaction*,
                                                            TenantNameRef begin,
                                                            TenantNameRef end,
                                                            int limit,
                                                            int offset,
                                                            const std::vector<metacluster::TenantState>& stages);
Future<CrustaceanAssignedGroups> crustaceanAssignedGroups(CrustaceanBackupTransaction*,
                                                          TenantGroupNameRef begin,
                                                          TenantGroupNameRef end,
                                                          int limit,
                                                          CrustaceanTenancyManner);
Future<metacluster::MetaclusterMetrics> crustaceanMetaclusterMetrics(Database);
