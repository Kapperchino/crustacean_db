#include "CrustaceanTenantCache.h"
#include "fdbclient/ReadYourWrites.h"
#include "fdbserver/Knobs.h"

struct CrustaceanTenantCacheHost {
	Database cx;
	PromiseStream<TenantCacheTenantCreated> created;
};
struct CrustaceanTenantRhythm {
	int32_t listing;
	int32_t measuring;
	int32_t allotting;
	int32_t reporting;
	int32_t mostTenants;
};
struct CrustaceanTenantEntrant {
	int64_t id;
	const CrustaceanKey* group;
};

extern "C" {
CrustaceanTenantCacheHandle* crustacean_tenant_cache_open(CrustaceanTenantCacheHost*,
                                                          uint64_t first,
                                                          uint64_t second,
                                                          uint64_t generation);
void crustacean_tenant_cache_close(CrustaceanTenantCacheHandle*);
uint64_t crustacean_tenant_cache_build(const CrustaceanTenantCacheHandle*, CrustaceanCompletion);
uint64_t crustacean_tenant_cache_watch_tenants(const CrustaceanTenantCacheHandle*, CrustaceanCompletion);
uint64_t crustacean_tenant_cache_watch_usage(const CrustaceanTenantCacheHandle*, CrustaceanCompletion);
uint64_t crustacean_tenant_cache_watch_quotas(const CrustaceanTenantCacheHandle*, CrustaceanCompletion);
void crustacean_tenant_cache_enter(const CrustaceanTenantCacheHandle*, CrustaceanTenantEntrant);
int32_t crustacean_tenant_cache_meet(const CrustaceanTenantCacheHandle*, CrustaceanTenantEntrant);
void crustacean_tenant_cache_start_sweep(const CrustaceanTenantCacheHandle*);
size_t crustacean_tenant_cache_finish_sweep(const CrustaceanTenantCacheHandle*);
int32_t crustacean_tenant_cache_owner(const CrustaceanTenantCacheHandle*, CrustaceanKey key, int64_t* owner);
void crustacean_tenant_cache_over_quota(const CrustaceanTenantCacheHandle*,
                                        void* context,
                                        void (*visit)(void*, int64_t));

void crustacean_tenant_cache_host_close(CrustaceanTenantCacheHost* host) {
	delete host;
}
CrustaceanTenantRhythm crustacean_tenant_cache_host_rhythm() {
	return { SERVER_KNOBS->TENANT_CACHE_LIST_REFRESH_INTERVAL,
		     SERVER_KNOBS->TENANT_CACHE_STORAGE_USAGE_REFRESH_INTERVAL,
		     SERVER_KNOBS->TENANT_CACHE_STORAGE_QUOTA_REFRESH_INTERVAL,
		     SERVER_KNOBS->TENANT_CACHE_STORAGE_USAGE_TRACE_INTERVAL,
		     CLIENT_KNOBS->MAX_TENANTS_PER_CLUSTER };
}
CrustaceanBackupTransaction* crustacean_transaction_begin(DatabaseContext* context, int32_t readsItsWrites);
CrustaceanBackupTransaction* crustacean_tenant_cache_host_begin(CrustaceanTenantCacheHost* host,
                                                                int32_t readsItsWrites) {
	return crustacean_transaction_begin(host->cx.getPtr(), readsItsWrites);
}
CrustaceanBackupTransaction* crustacean_tenant_cache_host_begin_in(CrustaceanTenantCacheHost* host, int64_t tenant) {
	return toBackupTransaction(makeReference<ReadYourWritesTransaction>(host->cx, makeReference<Tenant>(tenant)));
}
void crustacean_tenant_cache_host_welcome(CrustaceanTenantCacheHost* host, CrustaceanKey prefix) {
	host->created.send(TenantCacheTenantCreated(Key(toRef(prefix))));
}
}

namespace {

struct Entrant {
	CrustaceanKey group;
	CrustaceanTenantEntrant raw;

	explicit Entrant(const TenantMapEntry& tenant)
	  : group(toCrustacean(tenant.tenantGroup.orDefault(TenantGroupName()))),
	    raw{ tenant.id, tenant.tenantGroup.present() ? &group : nullptr } {}
};

void collect(void* tenants, int64_t tenant) {
	static_cast<std::unordered_set<int64_t>*>(tenants)->insert(tenant);
}

} // namespace

TenantCache::TenantCache(Database cx, UID distributorID)
  : handle(crustacean_tenant_cache_open(new CrustaceanTenantCacheHost{ cx, tenantCreationSignal },
                                        distributorID.first(),
                                        distributorID.second(),
                                        deterministicRandom()->randomUInt32())) {}
TenantCache::~TenantCache() {
	crustacean_tenant_cache_close(handle);
}

Future<Void> TenantCache::build() {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion c) { return crustacean_tenant_cache_build(handle, c); });
}
Future<Void> TenantCache::monitorTenantMap() {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion c) { return crustacean_tenant_cache_watch_tenants(handle, c); });
}
Future<Void> TenantCache::monitorStorageUsage() {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion c) { return crustacean_tenant_cache_watch_usage(handle, c); });
}
Future<Void> TenantCache::monitorStorageQuota() {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion c) { return crustacean_tenant_cache_watch_quotas(handle, c); });
}

Optional<int64_t> TenantCache::tenantOwning(KeyRef key) const {
	int64_t owner;
	return crustacean_tenant_cache_owner(handle, toCrustacean(key), &owner) ? Optional<int64_t>(owner)
	                                                                        : Optional<int64_t>();
}
std::unordered_set<int64_t> TenantCache::getTenantsOverQuota() const {
	std::unordered_set<int64_t> tenants;
	crustacean_tenant_cache_over_quota(handle, &tenants, collect);
	return tenants;
}

void TenantCache::insert(TenantMapEntry& tenant) {
	const Entrant entrant(tenant);
	crustacean_tenant_cache_enter(handle, entrant.raw);
}
bool TenantCache::update(TenantMapEntry& tenant) {
	const Entrant entrant(tenant);
	return crustacean_tenant_cache_meet(handle, entrant.raw);
}
void TenantCache::startRefresh() {
	crustacean_tenant_cache_start_sweep(handle);
}
int TenantCache::cleanup() {
	return crustacean_tenant_cache_finish_sweep(handle);
}
