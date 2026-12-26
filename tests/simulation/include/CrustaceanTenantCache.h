#pragma once
#include "CrustaceanDatabase.h"
#include "fdbclient/Tenant.h"
#include <unordered_set>

struct CrustaceanTenantCacheHandle;

struct TenantCacheTenantCreated {
	KeyRange keys;
	Promise<bool> reply;
	TenantCacheTenantCreated(Key prefix) { keys = prefixRange(prefix); }
};

class TenantCache : public ReferenceCounted<TenantCache>, NonCopyable {
	friend class TenantCacheUnitTest;

public:
	TenantCache(Database cx, UID distributorID);
	~TenantCache();

	PromiseStream<TenantCacheTenantCreated> tenantCreationSignal;

	Future<Void> build();
	Future<Void> monitorTenantMap();
	Future<Void> monitorStorageUsage();
	Future<Void> monitorStorageQuota();

	bool isTenantKey(KeyRef key) const { return tenantOwning(key).present(); }
	Optional<int64_t> tenantOwning(KeyRef key) const;
	std::unordered_set<int64_t> getTenantsOverQuota() const;

private:
	void insert(TenantMapEntry& tenant);
	bool update(TenantMapEntry& tenant);
	void startRefresh();
	int cleanup();

	CrustaceanTenantCacheHandle* handle;
};
