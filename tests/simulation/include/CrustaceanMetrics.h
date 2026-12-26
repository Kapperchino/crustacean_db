#pragma once
#include "CrustaceanMeasure.h"
#include "CrustaceanShards.h"
#include "fdbclient/StorageServerInterface.h"

struct CrustaceanShardSpans {
	const CrustaceanSpan* first;
	size_t count;
};
struct CrustaceanShardIds {
	const uint64_t* first;
	size_t count;
};
struct CrustaceanCounterpart {
	int32_t available;
	int32_t paired;
};

inline std::vector<UID> toVector(const CrustaceanMoveIds& ids) {
	return std::vector<UID>(ids.first, ids.first + ids.count);
}
inline UID toUid(const CrustaceanId& id) {
	return UID(id.part[0], id.part[1]);
}
