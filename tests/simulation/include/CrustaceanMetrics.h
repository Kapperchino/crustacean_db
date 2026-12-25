#pragma once
#include "CrustaceanShards.h"
#include "fdbclient/StorageServerInterface.h"

struct CrustaceanMetrics {
	int64_t bytes;
	int64_t bytesWritten;
	int64_t ios;
	int64_t bytesRead;
	int64_t reads;
};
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
inline CrustaceanMetrics toCrustacean(const StorageMetrics& metrics) {
	return { metrics.bytes,
		     metrics.bytesWrittenPerKSecond,
		     metrics.iosPerKSecond,
		     metrics.bytesReadPerKSecond,
		     metrics.opsReadPerKSecond };
}
inline StorageMetrics fromCrustacean(const CrustaceanMetrics& metrics) {
	StorageMetrics result;
	result.bytes = metrics.bytes;
	result.bytesWrittenPerKSecond = metrics.bytesWritten;
	result.iosPerKSecond = metrics.ios;
	result.bytesReadPerKSecond = metrics.bytesRead;
	result.opsReadPerKSecond = metrics.reads;
	return result;
}
