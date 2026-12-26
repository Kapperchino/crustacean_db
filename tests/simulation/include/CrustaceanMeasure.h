#pragma once
#include "fdbclient/StorageServerInterface.h"

struct CrustaceanMetrics {
	int64_t bytes;
	int64_t bytesWritten;
	int64_t ios;
	int64_t bytesRead;
	int64_t reads;
};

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
