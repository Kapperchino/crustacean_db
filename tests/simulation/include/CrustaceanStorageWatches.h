#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanIncoming.h"
#include "CrustaceanStorageReads.h"
#include "CrustaceanWatchBook.h"

struct CrustaceanWatchFound {
	CrustaceanKey value;
	uint32_t hasValue;
};
struct CrustaceanWatchClaim {
	int64_t tenant;
	CrustaceanKey key;
	CrustaceanWatchFound value;
	int64_t version;
};

class CrustaceanWatchSignal : NonCopyable {
public:
	Promise<Version> promise;
	Future<Version> watcher;
	Optional<TagSet> tags;
	Optional<UID> debugID;

	void label(WatchValueRequest const& request) {
		tags = request.tags;
		debugID = request.debugID;
	}
	GetValueRequest request(SpanContext context, KeyRef key, Version latest) const {
		ReadOptions options;
		options.debugID = debugID;
		return GetValueRequest(context, TenantInfo(), key, latest, tags, options, VersionVector());
	}
};

static CrustaceanWatchFound toFound(Optional<Value> const& value) {
	return { value.present() ? toCrustacean(value.get()) : CrustaceanKey{ nullptr, 0 }, value.present() };
}

static CrustaceanOutcome refuseWatch(StorageServer* data, WatchValueRequest& request, CrustaceanOutcome refusal) {
	const Error error = toError(refusal);
	if (!canReplyWith(error)) {
		return refusal;
	}
	data->sendErrorWithPenalty(request.reply, error, data->getPenalty());
	return { 0, CrustaceanState::Ready, 0, 0 };
}

extern "C" {
uint32_t crustacean_storage_watch_signal_is_settled(CrustaceanWatchSignal* signal) {
	return signal->promise.getFuture().isReady();
}
void crustacean_storage_watch_signal_fire(CrustaceanWatchSignal* signal, int64_t version) {
	signal->promise.send(version);
}
void crustacean_storage_watch_signal_cancel(CrustaceanWatchSignal* signal) {
	signal->watcher.cancel();
}
void crustacean_storage_watch_signal_drop(CrustaceanWatchSignal* signal) {
	delete signal;
}
}

class CrustaceanWatcher : NonCopyable {
public:
	CrustaceanWatcher(StorageServer* data, CrustaceanWatchSignal* signal, SpanContext parent, Key key, int64_t tenant)
	  : data(data), signal(signal), parent(parent), key(key), tenant(tenant), span(place(), parent) {}

	static Location place() { return "SS:watchWaitForValueChange"_loc; }
	bool hasTenant() const { return tenant != TenantInfo::INVALID_TENANT; }

	StorageServer* const data;
	CrustaceanWatchSignal* const signal;
	const SpanContext parent;
	const Key key;
	const int64_t tenant;
	Span span;
	Future<Void> changed, reading;
	GetValueReply reply;
};

extern "C" {
void crustacean_storage_watcher_drop(CrustaceanWatcher* self) {
	delete self;
}
void crustacean_storage_watcher_mark(CrustaceanWatcher* self, const char* stage) {
	if (self->signal->debugID.present()) {
		g_traceBatch.addEvent("WatchValueDebug", self->signal->debugID.get().first(), stage);
	}
}
CrustaceanOperation* crustacean_storage_watcher_admitted(CrustaceanWatcher* self, int64_t version) {
	return awaited(success(waitForVersionNoTooOld(self->data, version)));
}
int64_t crustacean_storage_watcher_written(CrustaceanWatcher* self) {
	return self->data->data().latestVersion;
}
void crustacean_storage_watcher_listen(CrustaceanWatcher* self) {
	self->changed = self->data->watches.onChange(self->key);
	if (self->hasTenant()) {
		self->changed = self->changed || self->data->tenantWatches.onChange(self->tenant);
	}
}
CrustaceanOutcome crustacean_storage_watcher_check_tenant(CrustaceanWatcher* self) {
	return attempted([&] {
		if (self->hasTenant()) {
			auto view = self->data->tenantMap.at(latestVersion);
			if (view.find(self->tenant) == view.end()) {
				throw tenant_removed();
			}
		}
	});
}
int64_t crustacean_storage_watcher_latest(CrustaceanWatcher* self) {
	return self->data->version.get();
}
CrustaceanOperation* crustacean_storage_watcher_look(CrustaceanWatcher* self, int64_t latest) {
	GetValueRequest request = self->signal->request(self->span.context, self->key, latest);
	self->reading = getValueQ(self->data, request);
	return awaited(map(request.reply.getFuture(), [self](GetValueReply const& reply) {
		self->reply = reply;
		return Void();
	}));
}
CrustaceanOutcome crustacean_storage_watcher_examine(CrustaceanWatcher* self) {
	return attempted([&] {
		self->span = Span(CrustaceanWatcher::place(), self->parent);
		if (self->reply.error.present()) {
			ASSERT(self->reply.error.get().code() != error_code_future_version);
			throw self->reply.error.get();
		}
	});
}
void crustacean_storage_watcher_report(CrustaceanWatcher* self, int64_t latest) {
	DEBUG_MUTATION("ShardWatchValue",
	               latest,
	               MutationRef(MutationRef::DebugKey,
	                           self->key,
	                           self->reply.value.present() ? StringRef(self->reply.value.get()) : "<null>"_sr),
	               self->data->thisServerID);
}
CrustaceanWatchFound crustacean_storage_watcher_found(CrustaceanWatcher* self) {
	return toFound(self->reply.value);
}
uint32_t crustacean_storage_watcher_has_room(CrustaceanWatcher* self) {
	return self->data->watchBytes <= SERVER_KNOBS->MAX_STORAGE_SERVER_WATCH_BYTES;
}
void crustacean_storage_watcher_occupy(CrustaceanWatcher* self, int64_t bytes) {
	self->data->watchBytes += bytes;
}
void crustacean_storage_watcher_listen_for_version(CrustaceanWatcher* self, int64_t version) {
	self->changed = self->changed || self->data->version.whenAtLeast(version);
}
void crustacean_storage_watcher_listen_briefly(CrustaceanWatcher* self) {
	self->changed = self->changed || delay(deterministicRandom()->random01());
}
CrustaceanOperation* crustacean_storage_watcher_changed(CrustaceanWatcher* self) {
	return awaited(self->changed);
}
CrustaceanOperation* crustacean_storage_watcher_reaching(CrustaceanWatcher* self, int64_t version) {
	return awaited(self->data->version.whenAtLeast(version));
}
uint64_t crustacean_storage_watcher_run(CrustaceanWatcher*,
                                        const uint64_t server[2],
                                        const CrustaceanWatchBook*,
                                        int64_t tenant,
                                        CrustaceanKey key,
                                        CrustaceanCompletion);
}

class CrustaceanWatchWaiter : NonCopyable {
public:
	CrustaceanWatchWaiter(StorageServer* data,
	                      WatchValueRequest const& request,
	                      Future<Version> fired,
	                      SpanContext context)
	  : data(data), request(request), fired(fired), span("SS:watchValue"_loc, context) {}

	StorageServer* const data;
	WatchValueRequest request;
	const Future<Version> fired;
	const Span span;
};

extern "C" {
void crustacean_storage_watch_waiter_drop(CrustaceanWatchWaiter* self) {
	delete self;
}
void crustacean_storage_watch_waiter_count(CrustaceanWatchWaiter* self) {
	++self->data->counters.watchQueries;
	++self->data->numWatches;
}
void crustacean_storage_watch_waiter_occupy(CrustaceanWatchWaiter* self, int64_t bytes) {
	self->data->watchBytes += bytes;
}
void crustacean_storage_watch_waiter_leave(CrustaceanWatchWaiter* self) {
	--self->data->numWatches;
}
uint32_t crustacean_storage_watch_waiter_is_settled(CrustaceanWatchWaiter* self) {
	return self->fired.isReady();
}
CrustaceanOperation* crustacean_storage_watch_waiter_fired(CrustaceanWatchWaiter* self) {
	return awaited(self->fired);
}
uint32_t crustacean_storage_watch_waiter_traffic(CrustaceanWatchWaiter* self) {
	return self->data->noRecentUpdates.get();
}
double crustacean_storage_watch_waiter_patience(CrustaceanWatchWaiter*, uint32_t isQuiet) {
	return isQuiet ? CLIENT_KNOBS->FAST_WATCH_TIMEOUT : CLIENT_KNOBS->WATCH_TIMEOUT;
}
CrustaceanOperation* crustacean_storage_watch_waiter_traffic_changed(CrustaceanWatchWaiter* self) {
	return awaited(self->data->noRecentUpdates.onChange());
}
void crustacean_storage_watch_waiter_answer(CrustaceanWatchWaiter* self, int64_t version) {
	self->request.reply.send(WatchValueReply{ version });
}
void crustacean_storage_watch_waiter_expire(CrustaceanWatchWaiter* self) {
	self->data->sendErrorWithPenalty(self->request.reply, timed_out(), self->data->getPenalty());
}
CrustaceanOutcome crustacean_storage_watch_waiter_refuse(CrustaceanWatchWaiter* self, CrustaceanOutcome refusal) {
	return refuseWatch(self->data, self->request, refusal);
}
uint64_t crustacean_storage_watch_waiter_run(CrustaceanWatchWaiter*,
                                             const uint64_t server[2],
                                             const CrustaceanWatchBook*,
                                             int64_t tenant,
                                             CrustaceanKey key,
                                             CrustaceanCompletion);
}

class CrustaceanWatchDesk : NonCopyable {
public:
	CrustaceanWatchDesk(StorageServer* data, FutureStream<WatchValueRequest> stream) : data(data), stream(stream) {}

	StorageServer* const data;
	const FutureStream<WatchValueRequest> stream;
	WatchValueRequest request;
	Span span;
	Future<Void> reading;
	Optional<Value> found;
};

extern "C" {
void crustacean_storage_watch_desk_drop(CrustaceanWatchDesk* self) {
	delete self;
}
CrustaceanOperation* crustacean_storage_watch_desk_asked(CrustaceanWatchDesk* self) {
	return new CrustaceanIncoming<WatchValueRequest, WatchValueRequest>(self->stream, self->request);
}
CrustaceanWatchClaim crustacean_storage_watch_desk_claim(CrustaceanWatchDesk* self) {
	WatchValueRequest const& request = self->request;
	return {
		request.tenantInfo.tenantId, toCrustacean(request.key), toFound(request.value), request.version
	};
}
void crustacean_storage_watch_desk_enter(CrustaceanWatchDesk* self) {
	self->span = Span("SS:serveWatchValueRequestsImpl"_loc, self->request.spanContext);
}
CrustaceanWatchSignal* crustacean_storage_watch_desk_signal(CrustaceanWatchDesk* self) {
	auto signal = new CrustaceanWatchSignal();
	signal->label(self->request);
	return signal;
}
void crustacean_storage_watch_desk_relabel(CrustaceanWatchDesk* self, CrustaceanWatchSignal* signal) {
	signal->label(self->request);
}
void crustacean_storage_watch_desk_watch(CrustaceanWatchDesk* self, CrustaceanWatchSignal* signal) {
	StorageServer* data = self->data;
	WatchValueRequest const& request = self->request;
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	signal->watcher = forward(CrustaceanActor<Version>::run([&](CrustaceanCompletion completion) {
		                          return crustacean_storage_watcher_run(
		                              new CrustaceanWatcher(data,
		                                                    signal,
		                                                    self->span.context,
		                                                    request.key,
		                                                    request.tenantInfo.tenantId),
		                              server,
		                              data->watchBook.get(),
		                              request.tenantInfo.tenantId,
		                              toCrustacean(request.key),
		                              completion);
	                          }),
	                          signal->promise);
}
void crustacean_storage_watch_desk_wait(CrustaceanWatchDesk* self, CrustaceanWatchSignal* signal) {
	StorageServer* data = self->data;
	WatchValueRequest const& request = self->request;
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	data->actors.add(CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_watch_waiter_run(
		    new CrustaceanWatchWaiter(data, request, signal->promise.getFuture(), self->span.context),
		    server,
		    data->watchBook.get(),
		    request.tenantInfo.tenantId,
		    toCrustacean(request.key),
		    completion);
	}));
}
void crustacean_storage_watch_desk_answer(CrustaceanWatchDesk* self, int64_t version) {
	self->request.reply.send(WatchValueReply{ version });
}
int64_t crustacean_storage_watch_desk_latest(CrustaceanWatchDesk* self) {
	return self->data->version.get();
}
CrustaceanOperation* crustacean_storage_watch_desk_look(CrustaceanWatchDesk* self,
                                                        CrustaceanWatchSignal* signal,
                                                        int64_t latest) {
	const CrustaceanWatchSignal unlabelled;
	GetValueRequest request =
	    (signal ? signal : &unlabelled)->request(self->span.context, self->request.key, latest);
	self->reading = getValueQ(self->data, request);
	return awaited(map(request.reply.getFuture(), [self](GetValueReply const& reply) {
		self->found = reply.value;
		return Void();
	}));
}
CrustaceanWatchFound crustacean_storage_watch_desk_found(CrustaceanWatchDesk* self) {
	return toFound(self->found);
}
CrustaceanOutcome crustacean_storage_watch_desk_refuse(CrustaceanWatchDesk* self, CrustaceanOutcome refusal) {
	return refuseWatch(self->data, self->request, refusal);
}
uint64_t crustacean_storage_watch_desk_run(CrustaceanWatchDesk*, const CrustaceanWatchBook*, CrustaceanCompletion);
}

class CrustaceanWatchArrival : NonCopyable {
public:
	CrustaceanWatchArrival(StorageServer* data,
	                       WatchValueRequest const& request,
	                       PromiseStream<WatchValueRequest> stream)
	  : data(data), request(request), stream(stream), span("SS:watchValueWaitForVersion"_loc, request.spanContext) {}

	StorageServer* const data;
	WatchValueRequest request;
	PromiseStream<WatchValueRequest> stream;
	const Span span;
};

extern "C" {
void crustacean_storage_watch_arrival_drop(CrustaceanWatchArrival* self) {
	delete self;
}
CrustaceanOperation* crustacean_storage_watch_arrival_admitted(CrustaceanWatchArrival* self) {
	return awaited(success(waitForVersionNoTooOld(self->data, self->request.version)));
}
CrustaceanOutcome crustacean_storage_watch_arrival_enter_tenant(CrustaceanWatchArrival* self) {
	return attempted([&] {
		WatchValueRequest& request = self->request;
		self->data->checkTenantEntry(latestVersion, request.tenantInfo, false);
		if (request.tenantInfo.hasTenant()) {
			request.key = request.key.withPrefix(request.tenantInfo.prefix.get());
		}
	});
}
void crustacean_storage_watch_arrival_hand_over(CrustaceanWatchArrival* self) {
	self->stream.send(self->request);
}
CrustaceanOutcome crustacean_storage_watch_arrival_refuse(CrustaceanWatchArrival* self, CrustaceanOutcome refusal) {
	return refuseWatch(self->data, self->request, refusal);
}
uint64_t crustacean_storage_watch_arrival_run(CrustaceanWatchArrival*, CrustaceanCompletion);
}

class CrustaceanWatchGate : NonCopyable {
public:
	CrustaceanWatchGate(StorageServer* data, FutureStream<WatchValueRequest> asked) : data(data), asked(asked) {}

	StorageServer* const data;
	const FutureStream<WatchValueRequest> asked;
	PromiseStream<WatchValueRequest> admitted;
	WatchValueRequest request;
};

extern "C" {
void crustacean_storage_watch_gate_drop(CrustaceanWatchGate* self) {
	delete self;
}
void crustacean_storage_watch_gate_open(CrustaceanWatchGate* self) {
	StorageServer* data = self->data;
	data->actors.add(CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_watch_desk_run(
		    new CrustaceanWatchDesk(data, self->admitted.getFuture()), data->watchBook.get(), completion);
	}));
}
CrustaceanOperation* crustacean_storage_watch_gate_asked(CrustaceanWatchGate* self) {
	return new CrustaceanIncoming<WatchValueRequest, WatchValueRequest>(self->asked, self->request);
}
void crustacean_storage_watch_gate_admit(CrustaceanWatchGate* self) {
	StorageServer* data = self->data;
	if (data->shouldRead(self->request)) {
		data->actors.add(CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_storage_watch_arrival_run(
			    new CrustaceanWatchArrival(data, self->request, self->admitted), completion);
		}));
	}
}
uint64_t crustacean_storage_watch_gate_run(CrustaceanWatchGate*, CrustaceanCompletion);
}

Future<Void> serveWatchValueRequests(StorageServer* data, FutureStream<WatchValueRequest> const& asked) {
	getCurrentLineage()->modify(&TransactionLineage::operation) = TransactionLineage::Operation::WatchValue;
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_watch_gate_run(new CrustaceanWatchGate(data, asked), completion);
	});
}
