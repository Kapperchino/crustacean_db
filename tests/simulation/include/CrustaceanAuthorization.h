#pragma once
#include "CrustaceanBytes.h"
#include "fdbrpc/JsonWebKeySet.h"
#include "fdbrpc/TokenSpec.h"

struct CrustaceanTokenCache;

extern "C" {
CrustaceanTokenCache* crustacean_authority_open(int64_t capacity);
void crustacean_authority_close(CrustaceanTokenCache*);
int32_t crustacean_authority_validate(CrustaceanTokenCache*, int64_t tenant, CrustaceanKey token, int32_t* granted);
}

struct TokenCacheImpl : NonCopyable {
	TokenCacheImpl() : cache(crustacean_authority_open(FLOW_KNOBS->TOKEN_CACHE_SIZE)) {}
	~TokenCacheImpl() { crustacean_authority_close(cache); }

	bool validate(authz::TenantId tenant, StringRef token) {
		int32_t granted = 0;
		crustaceanThrow(crustacean_authority_validate(cache, tenant, toCrustacean(token), &granted));
		return granted;
	}

	CrustaceanTokenCache* const cache;
};

Optional<JsonWebKeySet> crustaceanReadKeys(StringRef text, VectorRef<StringRef> uses);
