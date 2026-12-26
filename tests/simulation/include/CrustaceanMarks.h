#pragma once
#include "CrustaceanBytes.h"
#include "fdbclient/CommitTransaction.h"

static_assert(sizeof(Tag) == 3);
static_assert(sizeof(MutationRef) == 44);
static_assert(offsetof(MutationRef, param1) == 4);
static_assert(offsetof(MutationRef, param2) == 16);

struct CrustaceanProxyUid {
	uint64_t first, second;
};
struct CrustaceanUids {
	const CrustaceanProxyUid* first;
	size_t count;
};
struct CrustaceanProxyTag {
	uint8_t bytes[3];
};
struct CrustaceanProxyTags {
	const CrustaceanProxyTag* first;
	size_t count;
};
struct CrustaceanMutations {
	const MutationRef* first;
	size_t count;
};

inline UID toUid(CrustaceanProxyUid id) {
	return UID(id.first, id.second);
}
inline CrustaceanProxyUid toCrustacean(const UID& id) {
	return { id.first(), id.second() };
}
inline Tag toTag(CrustaceanProxyTag encoded) {
	Tag tag;
	memcpy(&tag, encoded.bytes, sizeof(tag));
	return tag;
}
inline CrustaceanProxyTag toCrustacean(const Tag& tag) {
	CrustaceanProxyTag encoded;
	memcpy(encoded.bytes, &tag, sizeof(tag));
	return encoded;
}
inline KeyRangeRef toRef(const CrustaceanSpan& span) {
	return KeyRangeRef(toRef(span.begin), toRef(span.end));
}
