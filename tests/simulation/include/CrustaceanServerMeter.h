#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanRoster.h"
#include "fdbrpc/FailureMonitor.h"

enum class CrustaceanMeterCall : uint32_t { Metrics, Interface, Removal, Reset };
enum class CrustaceanMeterChange : uint32_t { Stuck, FellBehind, CaughtUp };
enum class CrustaceanQueueNews : uint32_t { BecameLong, RemainsLong, BecameShort };
struct CrustaceanMeterLag {
	double lastUpdate;
	int64_t versions;
};
struct CrustaceanLagRule {
	double stuckAfter;
	int64_t failing, allowed;
};
struct CrustaceanLongQueueRule {
	int64_t longBytes, shortBytes;
	double patience, interval;
};
struct CrustaceanMeterMoment {
	double at;
	int32_t isKnown;
};
struct CrustaceanQueueWatch {
	CrustaceanMeterMoment longSince, notified;
};
struct CrustaceanMeterRhythm {
	double steady, random;
};

struct CrustaceanServerMeter : NonCopyable {
	using Interface = std::pair<StorageServerInterface, ProcessClass>;

	const Reference<TCServerInfo> held;
	TCServerInfo* const server;
	StorageServerInterface ssi;
	Future<ErrorOr<GetStorageMetricsReply>> metricsRequest;
	Future<Void> resetRequest = Never();
	Future<Interface> interfaceChanged;
	Future<Void> serverRemoved;

	CrustaceanServerMeter(TCServerInfo* server, Reference<TCServerInfo> held)
	  : held(held), server(server), ssi(server->lastKnownInterface), metricsRequest(ask()),
	    interfaceChanged(server->onInterfaceChanged), serverRemoved(server->onRemoved) {}

	Future<ErrorOr<GetStorageMetricsReply>> ask() const {
		return ssi.getStorageMetrics.tryGetReply(GetStorageMetricsRequest(), TaskPriority::DataDistributionLaunch);
	}
	const GetStorageMetricsReply& metrics() const { return server->metrics.get(); }
	UID distributor() const { return server->collection->getDistributorId(); }

	CrustaceanOperation* listen(CrustaceanMeterCall call) const {
		switch (call) {
		case CrustaceanMeterCall::Metrics:
			return awaited(success(metricsRequest));
		case CrustaceanMeterCall::Interface:
			return awaited(success(interfaceChanged));
		case CrustaceanMeterCall::Removal:
			return awaited(serverRemoved);
		case CrustaceanMeterCall::Reset:
			return awaited(resetRequest);
		}
		UNREACHABLE();
	}

	static void measure(const TCServerInfo& server) { crustaceanMeasure(server.collection, server); }

	void keepMetrics() const {
		server->metrics = metricsRequest.get();
		measure(*server);
		if (server->updated.canBeSet()) {
			server->updated.send(Void());
		}
	}
	void askLater() {
		metricsRequest = Never();
		resetRequest = delay(SERVER_KNOBS->METRIC_DELAY, TaskPriority::DataDistributionLaunch);
	}
	void followInterface() {
		ssi = interfaceChanged.get().first;
		interfaceChanged = server->onInterfaceChanged;
		resetRequest = Void();
	}
	void awaitAvailability() {
		resetRequest = IFailureMonitor::failureMonitor().onStateEqual(ssi.getStorageMetrics.getEndpoint(),
		                                                              FailureStatus(false));
	}
	void askAgain() {
		resetRequest = Never();
		metricsRequest = ask();
	}

	void change(CrustaceanMeterChange change) const {
		const Key zone = server->lastKnownInterface.locality.zoneId().get();
		switch (change) {
		case CrustaceanMeterChange::Stuck:
			TraceEvent("StorageServerStuck", distributor())
			    .detail("ServerId", server->id.toString())
			    .detail("LastUpdate", metrics().lastUpdate);
			server->ssVersionTooFarBehind.set(true);
			server->collection->addLaggingStorageServer(zone);
			break;
		case CrustaceanMeterChange::FellBehind:
			TraceEvent(SevWarn, "SSVersionDiffLarge", distributor())
			    .detail("ServerId", server->id.toString())
			    .detail("VersionLag", metrics().versionLag);
			server->ssVersionTooFarBehind.set(true);
			server->collection->addLaggingStorageServer(zone);
			break;
		case CrustaceanMeterChange::CaughtUp:
			TraceEvent("SSVersionDiffNormal", distributor())
			    .detail("ServerId", server->id.toString())
			    .detail("VersionLag", metrics().versionLag);
			server->ssVersionTooFarBehind.set(false);
			server->collection->removeLaggingStorageServer(zone);
		}
	}

	static CrustaceanMeterMoment momentOf(const Optional<double>& moment) { return { moment.orDefault(0), moment.present() }; }
	static Optional<double> toMoment(CrustaceanMeterMoment moment) {
		return moment.isKnown ? Optional<double>(moment.at) : Optional<double>();
	}
	CrustaceanQueueWatch queueWatch() const {
		return { momentOf(server->storageQueueTooLongStartTime), momentOf(server->lastTimeNotifyLongStorageQueue) };
	}
	void keepQueueWatch(CrustaceanQueueWatch watch) const {
		server->storageQueueTooLongStartTime = toMoment(watch.longSince);
		server->lastTimeNotifyLongStorageQueue = toMoment(watch.notified);
	}
	void reportQueue(CrustaceanQueueNews news, double duration, int64_t size) const {
		switch (news) {
		case CrustaceanQueueNews::BecameLong:
			TraceEvent(SevWarn, "SSTrackerDetectStorageQueueBecomeLong", server->id)
			    .detail("StorageQueueBytes", size)
			    .detail("Duration", duration);
			break;
		case CrustaceanQueueNews::RemainsLong:
			TraceEvent(SevDebug, "SSTrackerDetectStorageQueueRemainLong", server->id)
			    .detail("StorageQueueBytes", size)
			    .detail("Duration", duration);
			break;
		case CrustaceanQueueNews::BecameShort:
			TraceEvent(SevInfo, "SSTrackerDetectStorageQueueBecomeShort", server->id).detail("StorageQueueBytes", size);
		}
	}
	void raiseAlarm(int64_t size) const {
		server->longStorageQueue.set(size);
		TraceEvent(SevInfo, "SSTrackerTriggerLongStorageQueue", server->getId()).detail("CurrentQueueSize", size);
	}

	static Future<Void> keepStats(TCServerInfo* server, Future<Optional<HealthMetrics::StorageStats>> pending) {
		return map(pending, [server](const Optional<HealthMetrics::StorageStats>& stats) {
			server->storageStats = stats;
			measure(*server);
			return Void();
		});
	}
};

struct CrustaceanMeterRounds {
	TCServerInfo* server;
	Reference<IDDTxnProcessor> database;
};

extern "C" {
uint64_t crustacean_server_meter_hold(CrustaceanServerMeter*, CrustaceanCompletion);
uint64_t crustacean_meter_rounds_hold(CrustaceanMeterRounds*, CrustaceanCompletion);

void crustacean_server_meter_drop(CrustaceanServerMeter* meter) {
	delete meter;
}
CrustaceanOperation* crustacean_server_meter_listen(CrustaceanServerMeter* meter, CrustaceanMeterCall call) {
	return meter->listen(call);
}
int32_t crustacean_server_meter_has_reply(CrustaceanServerMeter* meter) {
	return meter->metricsRequest.get().present();
}
void crustacean_server_meter_keep_metrics(CrustaceanServerMeter* meter) {
	meter->keepMetrics();
}
void crustacean_server_meter_ask_later(CrustaceanServerMeter* meter) {
	meter->askLater();
}
void crustacean_server_meter_follow_interface(CrustaceanServerMeter* meter) {
	meter->followInterface();
}
int32_t crustacean_server_meter_is_failed(CrustaceanServerMeter* meter) {
	return IFailureMonitor::failureMonitor().getState(meter->ssi.getStorageMetrics.getEndpoint()).isFailed();
}
void crustacean_server_meter_await_availability(CrustaceanServerMeter* meter) {
	meter->awaitAvailability();
}
void crustacean_server_meter_ask_again(CrustaceanServerMeter* meter) {
	meter->askAgain();
}
CrustaceanMeterLag crustacean_server_meter_lag(CrustaceanServerMeter* meter) {
	return { meter->metrics().lastUpdate, meter->metrics().versionLag };
}
CrustaceanLagRule crustacean_server_meter_lag_rule(CrustaceanServerMeter*) {
	return { SERVER_KNOBS->DD_SS_STUCK_TIME_LIMIT,
		     SERVER_KNOBS->DD_SS_FAILURE_VERSIONLAG,
		     SERVER_KNOBS->DD_SS_ALLOWED_VERSIONLAG };
}
int32_t crustacean_server_meter_is_lagging(CrustaceanServerMeter* meter) {
	return meter->server->ssVersionTooFarBehind.get();
}
void crustacean_server_meter_change(CrustaceanServerMeter* meter, CrustaceanMeterChange change) {
	meter->change(change);
}
int32_t crustacean_server_meter_relieves_queues(CrustaceanServerMeter*) {
	return SERVER_KNOBS->ENABLE_REBALANCE_STORAGE_QUEUE;
}
int64_t crustacean_server_meter_queue_size(CrustaceanServerMeter* meter) {
	return meter->server->getStorageQueueSize();
}
CrustaceanLongQueueRule crustacean_server_meter_queue_rule(CrustaceanServerMeter*) {
	return { SERVER_KNOBS->REBALANCE_STORAGE_QUEUE_LONG_BYTES,
		     SERVER_KNOBS->REBALANCE_STORAGE_QUEUE_SHORT_BYTES,
		     SERVER_KNOBS->DD_LONG_STORAGE_QUEUE_TIMESPAN,
		     SERVER_KNOBS->DD_REBALANCE_STORAGE_QUEUE_TIME_INTERVAL };
}
CrustaceanQueueWatch crustacean_server_meter_queue_watch(CrustaceanServerMeter* meter) {
	return meter->queueWatch();
}
void crustacean_server_meter_keep_queue_watch(CrustaceanServerMeter* meter, CrustaceanQueueWatch watch) {
	meter->keepQueueWatch(watch);
}
void crustacean_server_meter_report_queue(CrustaceanServerMeter* meter,
                                          CrustaceanQueueNews news,
                                          double duration,
                                          int64_t size) {
	meter->reportQueue(news, duration, size);
}
void crustacean_server_meter_raise_alarm(CrustaceanServerMeter* meter, int64_t size) {
	meter->raiseAlarm(size);
}

void crustacean_meter_rounds_drop(CrustaceanMeterRounds* rounds) {
	delete rounds;
}
CrustaceanMeterRhythm crustacean_meter_rounds_rhythm(CrustaceanMeterRounds*) {
	return { SERVER_KNOBS->STORAGE_METRICS_POLLING_DELAY, SERVER_KNOBS->STORAGE_METRICS_RANDOM_DELAY };
}
CrustaceanOperation* crustacean_meter_rounds_refresh(CrustaceanMeterRounds* rounds) {
	TCServerInfo* server = rounds->server;
	const Future<Void> metrics = server->updateServerMetrics();
	const Future<Void> stats = CrustaceanServerMeter::keepStats(
	    server, rounds->database->getStorageStats(server->getId(), SERVER_KNOBS->DETAILED_METRIC_UPDATE_RATE));
	return awaited(metrics && stats);
}
}

inline Future<Void> crustaceanMeter(TCServerInfo* server, Reference<TCServerInfo> held) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_server_meter_hold(new CrustaceanServerMeter(server, held), completion);
	});
}
