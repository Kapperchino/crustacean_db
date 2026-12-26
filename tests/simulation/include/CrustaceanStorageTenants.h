#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanMetadata.h"

struct CrustaceanTenants {
	int32_t isSome;
	int64_t first;
	int64_t last;
};

extern "C" {
CrustaceanTenants crustacean_storage_tenants_within(CrustaceanSpan range);
CrustaceanTenants crustacean_storage_first_tenant_from(CrustaceanKey key);
}

bool rangeIntersectsAnyTenant(VersionedMap<int64_t, TenantSSInfo>& tenantMap, KeyRangeRef range, Version ver) {
	auto view = tenantMap.at(ver);
	const CrustaceanTenants within =
	    crustacean_storage_tenants_within({ toCrustacean(range.begin), toCrustacean(range.end) });
	auto first = within.isSome ? view.lower_bound(within.first) : view.end();
	return first != view.end() && first.key() <= within.last;
}
