#include "fdbserver/RatekeeperInterface.h"

#include "../harness.h"
#include "areas.h"
#include "values.h"

namespace {

HealthMetrics health(int size) {
	HealthMetrics metrics;
	metrics.worstStorageQueue = 1;
	metrics.limitingStorageQueue = 2;
	metrics.worstStorageDurabilityLag = 3;
	metrics.limitingStorageDurabilityLag = 4;
	metrics.worstTLogQueue = 5;
	metrics.tpsLimit = 6.5;
	metrics.batchLimited = true;
	for (int index = 0; index < size; ++index) {
		HealthMetrics::StorageStats stats;
		stats.storageQueue = 7 + index;
		stats.storageDurabilityLag = 8 + index;
		stats.diskUsage = 9.5 + index;
		stats.cpuUsage = 10.5 + index;
		metrics.storageStats[uid(11 + index)] = stats;
		metrics.tLogQueue[uid(14 + index)] = 17 + index;
	}
	return metrics;
}

template <class T, class F>
TransactionTagMap<T> perTag(int size, F make) {
	TransactionTagMap<T> values;
	for (int index = 0; index < size; ++index) {
		values[numbered("tag", index)] = make(index);
	}
	return values;
}

}

void rates() {
	each("ratekeeper", sample::ratekeeper);
	each_answer("rate_info", [](int size) {
		GetRateInfoReply reply;
		reply.transactionRate = 18.5;
		reply.batchTransactionRate = 19.5;
		reply.leaseDuration = 20.5;
		reply.healthMetrics = health(size);
		PrioritizedTransactionTagMap<ClientTagThrottleLimits> throttles;
		for (int priority = 0; priority < size; ++priority) {
			throttles[TransactionPriority(priority)] = perTag<ClientTagThrottleLimits>(
			    priority, [](int index) { return ClientTagThrottleLimits(21.5 + index, now() + 32 + index); });
		}
		reply.clientThrottledTags = maybe(size, throttles);
		reply.proxyThrottledTags = maybe(size, perTag<double>(size, [](int index) { return 22.5 + index; }));
		return reply;
	});
	each("get_rate_info", [](int size) {
		return awaiting(GetRateInfoRequest(uid(23),
		                                   24,
		                                   25,
		                                   26,
		                                   perTag<uint64_t>(size, [](int index) { return uint64_t(27 + index); }),
		                                   true),
		                30);
	});
	visit("halt_ratekeeper", awaiting(HaltRatekeeperRequest(uid(31)), 32));
	each("report_commit_costs", [](int size) {
		UIDTransactionTagMap<TransactionCommitCostEstimation> costs;
		for (int server = 0; server < size; ++server) {
			costs[uid(33 + server)] = perTag<TransactionCommitCostEstimation>(server, [](int index) {
				TransactionCommitCostEstimation cost;
				cost.opsSum = 36 + index;
				cost.costSum = 39 + index;
				return cost;
			});
		}
		return awaiting(ReportCommitCostEstimationRequest(std::move(costs)), 42);
	});
	for (int size : sizes) {
		stream("health_streamed/" + std::to_string(size), health(size));
	}
}
