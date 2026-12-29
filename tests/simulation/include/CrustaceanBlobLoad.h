#pragma once
#include "CrustaceanFlow.h"
#include "fdbclient/StorageServerInterface.h"
#include "flow/genericactors.actor.h"

struct CrustaceanBlobLoad {
	int64_t bytes, writtenPerKSecond;
};

inline uint64_t encode(const CrustaceanBlobLoad& load) {
	return reinterpret_cast<uint64_t>(new CrustaceanBlobLoad(load));
}

inline Future<CrustaceanBlobLoad> crustaceanLoad(Future<StorageMetrics> measured) {
	return map(measured, [](const StorageMetrics& metrics) {
		return CrustaceanBlobLoad{ metrics.bytes, metrics.bytesWrittenPerKSecond };
	});
}
