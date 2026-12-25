#pragma once
#include "CrustaceanBlobItems.h"

struct CrustaceanBlobId {
	uint64_t first, second;
};
struct CrustaceanBlobStamp {
	int64_t epoch, seqno;
};
struct CrustaceanBlobAncestor {
	CrustaceanSpan range;
	int64_t since;
};
struct CrustaceanBlobRecord {
	uint64_t id[2];
	CrustaceanBlobAncestor born;
	const CrustaceanKey* boundaries;
	size_t boundaryCount;
	const Version* versions;
	size_t versionCount;
};

static inline CrustaceanBlobId toCrustacean(const UID& id) {
	return { id.first(), id.second() };
}
static inline UID toUID(const CrustaceanBlobId& id) {
	return UID(id.first, id.second);
}
static inline CrustaceanSpan toCrustacean(const KeyRangeRef& range) {
	return { toCrustacean(range.begin), toCrustacean(range.end) };
}
static inline KeyRangeRef toRef(const CrustaceanSpan& range) {
	return KeyRangeRef(toRef(range.begin), toRef(range.end));
}

template <class Use>
void withRecord(const GranuleHistory& history, Use use) {
	std::vector<CrustaceanKey> boundaries;
	for (const KeyRef& boundary : history.value.parentBoundaries) {
		boundaries.push_back(toCrustacean(boundary));
	}
	const VectorRef<Version>& versions = history.value.parentVersions;
	CrustaceanBlobRecord record{ { history.value.granuleID.first(), history.value.granuleID.second() },
		                     { { toCrustacean(history.range.begin), toCrustacean(history.range.end) }, history.version },
		                     boundaries.data(),
		                     boundaries.size(),
		                     versions.begin(),
		                     size_t(versions.size()) };
	use(&record);
}
