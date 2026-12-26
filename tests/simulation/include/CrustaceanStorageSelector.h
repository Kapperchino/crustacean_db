#pragma once
#include "CrustaceanDatabase.h"
#include "CrustaceanFlow.h"

struct CrustaceanStorageSelector {
	CrustaceanKey key;
	int32_t offset;
	uint32_t afterKey;
};

inline CrustaceanStorageSelector toStorageSelector(KeySelectorRef const& selector) {
	return { toCrustacean(selector.getKey()), selector.offset, uint32_t(selector.orEqual) };
}
