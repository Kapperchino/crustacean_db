#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanDatabase.h"
#include "CrustaceanFlow.h"
#include "fdbclient/Tenant.h"
#include <concepts>

enum class CrustaceanTenancyManner : int32_t { Within, Persistent };

struct CrustaceanTenantHandle {
	CrustaceanTenantHandle(std::integral auto id) : id(id) {}
	CrustaceanTenantHandle(TenantNameRef name) : name(TenantName(name)) {}

	const int64_t id = TenantInfo::INVALID_TENANT;
	const Optional<TenantName> name;
};

struct CrustaceanTenantCreation {
	Optional<TenantMapEntry> entry;
	bool isNew;
};

using CrustaceanTenantNames = std::vector<std::pair<TenantName, int64_t>>;
using CrustaceanTenantEntries = std::vector<std::pair<TenantName, TenantMapEntry>>;
using CrustaceanTenantGroups = std::vector<std::pair<TenantGroupName, TenantGroupEntry>>;

template <class T>
Future<T> crustaceanObliged(Future<Optional<T>> found) {
	return map(found, [](const Optional<T>& found) {
		if (!found.present()) {
			throw tenant_not_found();
		}
		return found.get();
	});
}

Future<ClusterType> crustaceanClusterType(CrustaceanBackupTransaction*);
Future<Void> crustaceanConfirmCluster(CrustaceanBackupTransaction*, ClusterType);
Future<Optional<TenantMapEntry>> crustaceanTenant(CrustaceanBackupTransaction*,
                                                  const CrustaceanTenantHandle&,
                                                  CrustaceanTenancyManner);
Future<int64_t> crustaceanNextTenantId(CrustaceanBackupTransaction*);
Future<CrustaceanTenantCreation> crustaceanCreate(CrustaceanBackupTransaction*, const TenantMapEntry&, ClusterType);
Future<Optional<TenantMapEntry>> crustaceanCreateTenant(CrustaceanBackupTransaction*,
                                                        const TenantMapEntry&,
                                                        ClusterType);
Future<Void> crustaceanDelete(CrustaceanBackupTransaction*, int64_t tenantId, ClusterType);
Future<Void> crustaceanDeleteTenant(CrustaceanBackupTransaction*,
                                    TenantNameRef,
                                    const Optional<int64_t>& tenantId,
                                    ClusterType);
Future<Void> crustaceanConfigure(CrustaceanBackupTransaction*,
                                 const TenantMapEntry& original,
                                 const TenantMapEntry& updated);
Future<Void> crustaceanChangeLock(CrustaceanBackupTransaction*, int64_t tenantId, TenantAPI::TenantLockState, UID lockId);
Future<Void> crustaceanRename(CrustaceanBackupTransaction*,
                              TenantNameRef oldName,
                              TenantNameRef newName,
                              const Optional<int64_t>& tenantId,
                              const Optional<int64_t>& configurationSequenceNum);
Future<Void> crustaceanRenameTenant(CrustaceanBackupTransaction*,
                                    TenantNameRef oldName,
                                    TenantNameRef newName,
                                    const Optional<int64_t>& tenantId);
Future<CrustaceanTenantNames> crustaceanTenantNames(CrustaceanBackupTransaction*,
                                                    TenantNameRef begin,
                                                    TenantNameRef end,
                                                    int limit,
                                                    CrustaceanTenancyManner);
Future<CrustaceanTenantEntries> crustaceanTenantEntries(CrustaceanBackupTransaction*,
                                                        TenantNameRef begin,
                                                        TenantNameRef end,
                                                        int limit,
                                                        CrustaceanTenancyManner);
Future<Optional<TenantGroupEntry>> crustaceanTenantGroup(CrustaceanBackupTransaction*,
                                                         TenantGroupNameRef,
                                                         CrustaceanTenancyManner);
Future<CrustaceanTenantGroups> crustaceanTenantGroups(CrustaceanBackupTransaction*,
                                                      TenantGroupNameRef begin,
                                                      TenantGroupNameRef end,
                                                      int limit,
                                                      CrustaceanTenancyManner);
