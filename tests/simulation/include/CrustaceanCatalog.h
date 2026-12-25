#pragma once
#include "CrustaceanMetadata.h"
#include "fdbclient/CommitProxyInterface.h"

struct CrustaceanCatalog;

struct CrustaceanAttendant {
	ProxyCommitData& proxy;
	const Reference<ILogSystem> logSystem;
	const bool provisional;
	const Version version;

	Reference<KeyRangeMap<Version>> versionsOf(CrustaceanKey name) const;
};
struct CrustaceanRestore {
	CrustaceanKey name;
	int64_t begin, end;
	CrustaceanKey addedPrefix, removedPrefix;
};
struct CrustaceanKeys {
	const CrustaceanKey* first;
	size_t count;
};
struct CrustaceanProxySpans {
	const CrustaceanSpan* first;
	size_t count;
};
struct CrustaceanTenantIds {
	const int64_t* first;
	size_t count;
};
enum class CrustaceanKeyring : int32_t { PerTenant, Shared };
enum class CrustaceanDomainKind : int32_t { System, Default, Tenant };
struct CrustaceanDomain {
	CrustaceanDomainKind kind;
	int64_t tenant;
};
enum class CrustaceanAccess : int32_t { Allowed, UnknownOwner, ChangesTenants, InvertedClear };
struct CrustaceanCharge {
	CrustaceanProxyUid server;
	uint64_t cost;
};
struct CrustaceanWritePrice {
	double transaction, write, sample;
};
struct CrustaceanClearCost {
	int32_t mutation;
	uint64_t cost;
};
struct CrustaceanClearCosts {
	const CrustaceanClearCost* first;
	size_t count;
};
struct CrustaceanHost {
	const CrustaceanContact* contact;
	const CrustaceanContact* twin;
	CrustaceanProxyTag tag;
};
struct CrustaceanHosts {
	const CrustaceanHost* first;
	size_t count;
};
struct CrustaceanLocationVisitor {
	void* context;
	void (*visit)(void* context, CrustaceanKey begin, CrustaceanKey end, CrustaceanHosts hosts);
};

extern "C" {
CrustaceanCatalog* crustacean_catalog_create(const CrustaceanStore*, CrustaceanProxyUid id);
void crustacean_catalog_destroy(CrustaceanCatalog*);
CrustaceanApplied crustacean_catalog_apply(CrustaceanCatalog*,
                                           CrustaceanMetadataBatch,
                                           CrustaceanAttendant*,
                                           int64_t version);
void crustacean_catalog_tags(const CrustaceanCatalog*, CrustaceanKey key, CrustaceanCollector<CrustaceanProxyTag>);
void crustacean_catalog_audience(const CrustaceanCatalog*, const MutationRef*, CrustaceanCollector<CrustaceanProxyTag>);
void crustacean_catalog_charge_write(const CrustaceanCatalog*,
                                     const MutationRef*,
                                     CrustaceanWritePrice,
                                     CrustaceanCollector<CrustaceanCharge>);
size_t crustacean_catalog_charge_clear(const CrustaceanCatalog*,
                                       const MutationRef*,
                                       int32_t index,
                                       CrustaceanClearCosts,
                                       CrustaceanCollector<CrustaceanCharge>);
size_t crustacean_catalog_backup_regions(const CrustaceanCatalog*);
void crustacean_catalog_backups(const CrustaceanCatalog*,
                                const MutationRef*,
                                void* context,
                                void (*visit)(void* context, CrustaceanSpan clip, CrustaceanKeys destinations));
void crustacean_catalog_tenant(const CrustaceanCatalog*, CrustaceanKey name, CrustaceanCollector<int64_t> id);
CrustaceanDomain crustacean_catalog_domain(const CrustaceanCatalog*, const MutationRef&, CrustaceanKeyring);
int32_t crustacean_catalog_has_tenant(const CrustaceanCatalog*, int64_t id);
int32_t crustacean_catalog_is_without_tenants(const CrustaceanCatalog*);
int32_t crustacean_catalog_admits(const CrustaceanCatalog*, CrustaceanTenantIds written, CrustaceanMutations);
CrustaceanAccess crustacean_catalog_check_raw_access(
    const CrustaceanCatalog*,
    CrustaceanMutations,
    CrustaceanCollector<int64_t> tenants,
    void* context,
    void (*split)(void* context, size_t position, CrustaceanProxySpans clears));
int32_t crustacean_catalog_tenant_is_restricted(const CrustaceanCatalog*, int64_t id);
void crustacean_catalog_locate_containing(const CrustaceanCatalog*, CrustaceanKey, CrustaceanLocationVisitor);
void crustacean_catalog_locate_before(const CrustaceanCatalog*, CrustaceanKey, CrustaceanLocationVisitor);
void crustacean_catalog_locate_upwards(const CrustaceanCatalog*,
                                       CrustaceanKey begin,
                                       CrustaceanKey end,
                                       size_t limit,
                                       CrustaceanLocationVisitor);
void crustacean_catalog_locate_downwards(const CrustaceanCatalog*,
                                         CrustaceanKey begin,
                                         CrustaceanKey end,
                                         size_t limit,
                                         CrustaceanLocationVisitor);
}

struct CrustaceanCatalogRelease {
	void operator()(CrustaceanCatalog* catalog) const { crustacean_catalog_destroy(catalog); }
};

class CrustaceanRegistry : NonCopyable {
public:
	using BackupVisitor = std::function<void(KeyRangeRef, const std::vector<KeyRef>&)>;

	void open(IKeyValueStore* store, UID id);
	bool apply(CrustaceanMetadataBatch batch, CrustaceanAttendant attendant);

	std::vector<Tag> tagsAt(KeyRef key) const;
	std::vector<Tag> audience(const MutationRef& mutation) const;
	KeyRange shardAt(KeyRef key) const;
	std::vector<CrustaceanCharge> chargeWrite(const MutationRef& mutation, double transactionCost) const;
	std::vector<CrustaceanCharge> chargeClear(const MutationRef& mutation,
	                                          int index,
	                                          std::deque<std::pair<int, uint64_t>>& costs) const;
	size_t backupRegions() const { return crustacean_catalog_backup_regions(catalog.get()); }
	void visitBackups(const MutationRef& mutation, const BackupVisitor& visit) const;
	Optional<int64_t> tenant(TenantNameRef name) const;
	bool hasTenant(int64_t tenant) const { return crustacean_catalog_has_tenant(catalog.get(), tenant); }
	EncryptCipherDomainId domain(const MutationRef& mutation, CrustaceanKeyring keyring) const;
	bool isWithoutTenants() const { return crustacean_catalog_is_without_tenants(catalog.get()); }
	bool admits(VectorRef<int64_t> written, VectorRef<MutationRef> mutations) const;
	CrustaceanAccess splitRawAccess(Arena& arena,
	                                VectorRef<MutationRef>& mutations,
	                                std::unordered_set<int64_t>& tenants) const;
	bool isRestricted(int64_t tenant) const { return crustacean_catalog_tenant_is_restricted(catalog.get(), tenant); }
	GetKeyServerLocationsReply locate(GetKeyServerLocationsRequest& req) const;

private:
	std::unique_ptr<CrustaceanCatalog, CrustaceanCatalogRelease> catalog;
};
