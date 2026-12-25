#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanIncoming.h"

class CrustaceanMetricsApplication : NonCopyable {
public:
	CrustaceanMetricsApplication(StorageServer* data, WaitMetricsRequest const& request)
	  : data(data), request(request) {}

	void reply(Error const& error) { data->sendErrorWithPenalty(request.reply, error, data->getPenalty()); }

	StorageServer* const data;
	WaitMetricsRequest request;
	Version version = invalidVersion;
};

extern "C" {
void crustacean_storage_metrics_application_drop(CrustaceanMetricsApplication* self) {
	delete self;
}
CrustaceanOperation* crustacean_storage_metrics_application_find_tenant(CrustaceanMetricsApplication* self) {
	return self->request.tenantInfo.hasTenant()
	           ? awaited(map(waitForMinVersion(self->data, self->request.minVersion),
	                         [self](Version version) {
		                         self->version = version;
		                         return Void();
	                         }))
	           : nullptr;
}
CrustaceanOutcome crustacean_storage_metrics_application_admit_tenant(CrustaceanMetricsApplication* self) {
	return attempted([&] {
		WaitMetricsRequest& request = self->request;
		self->data->checkTenantEntry(self->version, request.tenantInfo, true);
		request.keys = request.keys.withPrefix(request.tenantInfo.prefix.get(), request.arena);
	});
}
CrustaceanOutcome crustacean_storage_metrics_application_reply_error(CrustaceanMetricsApplication* self,
                                                                     CrustaceanOutcome outcome) {
	const Error error = toError(outcome);
	if (!canReplyWith(error)) {
		return outcome;
	}
	self->reply(error);
	return { 0, CrustaceanState::Ready, 0, 0 };
}
uint32_t crustacean_storage_metrics_application_custody(CrustaceanMetricsApplication* self) {
	return !self->data->isReadable(self->request.keys);
}
void crustacean_storage_metrics_application_refuse(CrustaceanMetricsApplication* self) {
	self->reply(wrong_shard_server());
}
CrustaceanOperation* crustacean_storage_metrics_application_watch(CrustaceanMetricsApplication* self) {
	return awaited(
	    self->data->metrics.waitMetrics(self->request, delayJittered(SERVER_KNOBS->STORAGE_METRIC_TIMEOUT)));
}
uint64_t crustacean_storage_metrics_application_run(CrustaceanMetricsApplication*, CrustaceanCompletion);
}

Future<Void> StorageServer::waitMetricsTenantAware(const WaitMetricsRequest& request) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_metrics_application_run(new CrustaceanMetricsApplication(this, request), completion);
	});
}

void describeStorage(StorageServer* data, TraceEvent& event) {
	const std::vector<int> ranks = data->readPriorityRanks;
	const auto describeReads = [&](ReadType type, const char* active, const char* waiting) {
		event.detail(active, data->ssLock->getRunnersCount(ranks[(int)type]));
		event.detail(waiting, data->ssLock->getWaitersCount(ranks[(int)type]));
	};
	const auto describePair = [&](const char* name, Optional<UID> const& pair) {
		event.detail(name, pair);
		event.detail("TSSJointID",
		             UID(data->thisServerID.first() ^ pair.get().first(),
		                 data->thisServerID.second() ^ pair.get().second()));
	};
	event.detail("StorageEngine", data->storage.getKeyValueStoreType().toString());
	event.detail("Tag", data->tag.toString());
	event.detail("ReadsTotalActive", data->ssLock->getRunnersCount());
	event.detail("ReadsTotalWaiting", data->ssLock->getWaitersCount());
	describeReads(ReadType::FETCH, "ReadFetchActive", "ReadFetchWaiting");
	describeReads(ReadType::LOW, "ReadLowActive", "ReadLowWaiting");
	describeReads(ReadType::NORMAL, "ReadNormalActive", "ReadNormalWaiting");
	describeReads(ReadType::HIGH, "ReadHighActive", "ReadHighWaiting");
	const StorageBytes sb = data->storage.getStorageBytes();
	event.detail("KvstoreBytesUsed", sb.used);
	event.detail("KvstoreBytesFree", sb.free);
	event.detail("KvstoreBytesAvailable", sb.available);
	event.detail("KvstoreBytesTotal", sb.total);
	event.detail("KvstoreBytesTemp", sb.temp);
	if (data->isTss()) {
		describePair("TSSPairID", data->tssPairID);
	} else if (data->isSSWithTSSPair()) {
		describePair("SSPairID", data->ssPairID);
	}
}

class CrustaceanMetricsDesk : NonCopyable {
public:
	CrustaceanMetricsDesk(StorageServer* data, StorageServerInterface const& ssi) : data(data), ssi(ssi) {}

	template <class Request, class Answer>
	void answer(Request const& request, Answer answer) {
		if (data->isReadable(request.keys)) {
			answer();
		} else {
			data->sendErrorWithPenalty(request.reply, wrong_shard_server(), data->getPenalty());
		}
	}

	StorageServer* const data;
	StorageServerInterface ssi;
	WaitMetricsRequest watch;
	SplitMetricsRequest split;
	GetStorageMetricsRequest report;
	ReadHotSubRangeRequest hotRanges;
	SplitRangeRequest splitPoints;
};

extern "C" {
void crustacean_storage_metrics_desk_drop(CrustaceanMetricsDesk* self) {
	delete self;
}
CrustaceanOperation* crustacean_storage_metrics_desk_prepared(CrustaceanMetricsDesk* self) {
	return awaited(self->data->byteSampleRecovery);
}
void crustacean_storage_metrics_desk_open(CrustaceanMetricsDesk* self) {
	StorageServer* data = self->data;
	TraceEvent("StorageServerRestoreDurableState", data->thisServerID).detail("RestoredBytes", data->bytesRestored);
	data->actors.add(data->counters.cc.traceCounters("StorageMetrics",
	                                                 data->thisServerID,
	                                                 SERVER_KNOBS->STORAGE_LOGGING_DELAY,
	                                                 data->thisServerID.toString() + "/StorageMetrics",
	                                                 [data](TraceEvent& event) { describeStorage(data, event); }));
}
CrustaceanOperation* crustacean_storage_metrics_desk_asked(CrustaceanMetricsDesk* self, uint32_t question) {
	switch (question) {
	case 0:
		return new CrustaceanIncoming<WaitMetricsRequest, WaitMetricsRequest>(self->ssi.waitMetrics.getFuture(), self->watch);
	case 1:
		return new CrustaceanIncoming<SplitMetricsRequest, SplitMetricsRequest>(self->ssi.splitMetrics.getFuture(), self->split);
	case 2:
		return new CrustaceanIncoming<GetStorageMetricsRequest, GetStorageMetricsRequest>(self->ssi.getStorageMetrics.getFuture(), self->report);
	case 3:
		return new CrustaceanIncoming<ReadHotSubRangeRequest, ReadHotSubRangeRequest>(self->ssi.getReadHotRanges.getFuture(), self->hotRanges);
	default:
		return new CrustaceanIncoming<SplitRangeRequest, SplitRangeRequest>(self->ssi.getRangeSplitPoints.getFuture(), self->splitPoints);
	}
}
void crustacean_storage_metrics_desk_answer(CrustaceanMetricsDesk* self, uint32_t question) {
	StorageServer* data = self->data;
	switch (question) {
	case 0:
		if (self->watch.tenantInfo.hasTenant()) {
			data->addActor(data->waitMetricsTenantAware(self->watch));
		} else {
			self->answer(self->watch, [&] { data->addActor(data->waitMetricsTenantAware(self->watch)); });
		}
		break;
	case 1:
		self->answer(self->split, [&] { data->metrics.splitMetrics(self->split); });
		break;
	case 2:
		data->getStorageMetrics(self->report);
		break;
	case 3:
		data->metrics.getReadHotRanges(self->hotRanges);
		break;
	default:
		self->answer(self->splitPoints, [&] { data->getSplitPoints(self->splitPoints); });
	}
}
void crustacean_storage_metrics_desk_expire(CrustaceanMetricsDesk* self) {
	self->data->metrics.poll();
}
CrustaceanOperation* crustacean_storage_metrics_desk_next_expiry(CrustaceanMetricsDesk*) {
	return awaited(delay(SERVER_KNOBS->STORAGE_SERVER_POLL_METRICS_DELAY));
}
uint64_t crustacean_storage_metrics_desk_run(CrustaceanMetricsDesk*, CrustaceanCompletion);
}

Future<Void> metricsCore(StorageServer* data, StorageServerInterface const& ssi) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_metrics_desk_run(new CrustaceanMetricsDesk(data, ssi), completion);
	});
}
