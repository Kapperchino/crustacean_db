#pragma once
#include "CrustaceanBytes.h"
#include "fdbclient/TagThrottle.actor.h"

struct CrustaceanRateTag {
	CrustaceanKey text;
	uint64_t hash;
};

template <class T>
struct CrustaceanRateItems {
	const T* first;
	size_t count;

	CrustaceanRateItems(const std::vector<T>& items) : first(items.data()), count(items.size()) {}
};

struct CrustaceanBusyTag {
	CrustaceanRateTag tag;
	double rate, busyness;
};

inline CrustaceanRateTag toCrustaceanTag(TransactionTagRef tag) {
	return { toCrustacean(tag), std::hash<TransactionTagRef>{}(tag) };
}
