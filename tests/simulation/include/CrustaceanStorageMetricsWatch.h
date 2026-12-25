#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanIncoming.h"
#include "CrustaceanMeters.h"

struct CrustaceanLoadBounds {
	StorageMetrics least;
	StorageMetrics most;
};

class CrustaceanLoadWatch : NonCopyable {
public:
	CrustaceanLoadWatch(CrustaceanStorageMetrics* metrics, WaitMetricsRequest const& request, Future<Void> timeout)
	  : metrics(metrics), request(request), timeout(timeout) {}

	CrustaceanStorageMetrics* const metrics;
	const WaitMetricsRequest request;
	const Future<Void> timeout;
	PromiseStream<StorageMetrics> changes;
	StorageMetrics change;
};

extern "C" {
void crustacean_storage_metrics_watch_drop(CrustaceanLoadWatch* self) {
	delete self;
}
CrustaceanLoadBounds crustacean_storage_metrics_watch_bounds(CrustaceanLoadWatch* self) {
	return { self->request.min, self->request.max };
}
StorageMetrics crustacean_storage_metrics_watch_load(CrustaceanLoadWatch* self) {
	return self->metrics->getMetrics(self->request.keys);
}
void crustacean_storage_metrics_watch_start(CrustaceanLoadWatch* self) {
	auto shards = self->metrics->waitMetricsMap.modify(self->request.keys);
	for (auto shard = shards.begin(); shard != shards.end(); ++shard) {
		shard->value().push_back(self->changes);
	}
}
CrustaceanOperation* crustacean_storage_metrics_watch_changed(CrustaceanLoadWatch* self) {
	return new CrustaceanIncoming<StorageMetrics, StorageMetrics>(self->changes.getFuture(), self->change);
}
StorageMetrics crustacean_storage_metrics_watch_change(CrustaceanLoadWatch* self) {
	return self->change;
}
CrustaceanOperation* crustacean_storage_metrics_watch_expired(CrustaceanLoadWatch* self) {
	return awaited(self->timeout);
}
double crustacean_storage_metrics_watch_denial_chance(CrustaceanLoadWatch*) {
	return SERVER_KNOBS->WAIT_METRICS_WRONG_SHARD_CHANCE;
}
void crustacean_storage_metrics_watch_reply(CrustaceanLoadWatch* self, StorageMetrics metrics) {
	self->request.reply.send(metrics);
}
void crustacean_storage_metrics_watch_deny(CrustaceanLoadWatch* self) {
	self->request.reply.sendError(wrong_shard_server());
}
void crustacean_storage_metrics_watch_stop(CrustaceanLoadWatch* self) {
	auto shards = self->metrics->waitMetricsMap.modify(self->request.keys);
	for (auto shard = shards.begin(); shard != shards.end(); ++shard) {
		auto& watchers = shard->value();
		const auto found = std::find(watchers.begin(), watchers.end(), self->changes);
		if (found != watchers.end()) {
			swapAndPop(&watchers, found - watchers.begin());
		}
	}
	self->metrics->waitMetricsMap.coalesce(self->request.keys);
}
uint64_t crustacean_storage_metrics_watch_run(CrustaceanLoadWatch*, const uint64_t server[2], CrustaceanCompletion);
}

Future<Void> CrustaceanStorageMetrics::waitMetrics(WaitMetricsRequest request, Future<Void> timeout) {
	const uint64_t server[2] = { 0, 0 };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_metrics_watch_run(
		    new CrustaceanLoadWatch(this, request, timeout), server, completion);
	});
}
