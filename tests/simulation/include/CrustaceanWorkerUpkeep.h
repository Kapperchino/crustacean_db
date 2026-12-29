#pragma once
#include "CrustaceanChore.h"

struct CrustaceanErrorDesk;
struct CrustaceanBlobManagerPost;
struct CrustaceanTraceWriter;
struct CrustaceanCacheKeeper;
struct CrustaceanProfiler;

enum class CrustaceanProfilerPosition : uint32_t { AsAsked, On, Off };

extern "C" {
uint64_t crustacean_worker_linger(CrustaceanOperation* work, CrustaceanCompletion);
uint64_t crustacean_error_desk_hold(CrustaceanErrorDesk*, CrustaceanCompletion, CrustaceanOperation* work);
uint64_t crustacean_blob_manager_post_hold(CrustaceanBlobManagerPost*, CrustaceanCompletion, CrustaceanOperation* work);
uint64_t crustacean_trace_writer_hold(CrustaceanTraceWriter*, const uint64_t worker[2], CrustaceanCompletion);
uint64_t crustacean_cache_keeper_hold(CrustaceanCacheKeeper*, CrustaceanCompletion);
uint64_t crustacean_profiler_hold(CrustaceanProfiler*, const uint64_t worker[2], CrustaceanCompletion);
}

struct CrustaceanErrorDesk : NonCopyable {
	CrustaceanErrorDesk(const PromiseStream<ErrorInfo>& errors, const Role& role, const UID& id)
	  : errors(errors), role(role), id(id) {}

	PromiseStream<ErrorInfo> errors;
	const Role role;
	const UID id;
};

struct CrustaceanBlobManagerPost : NonCopyable {
	typedef Reference<AsyncVar<Optional<std::pair<int64_t, BlobManagerInterface>>>> Manager;

	CrustaceanBlobManagerPost(const Manager& manager, int64_t epoch) : manager(manager), epoch(epoch) {}

	const Manager manager;
	const int64_t epoch;
};

struct CrustaceanTraceWriter : NonCopyable {
	explicit CrustaceanTraceWriter(const Reference<AsyncVar<std::set<std::string>>>& issues) : issues(issues) {}

	const Reference<AsyncVar<std::set<std::string>>> issues;
};

struct CrustaceanCacheKeeper : NonCopyable {
	CrustaceanCacheKeeper(const Future<Void>& cache,
	                      const UID& id,
	                      const LocalityData& locality,
	                      const Reference<AsyncVar<ServerDBInfo> const>& db)
	  : cache(cache), id(id), locality(locality), db(db) {}

	Future<Void> cache;
	const UID id;
	const LocalityData locality;
	const Reference<AsyncVar<ServerDBInfo> const> db;
};

struct CrustaceanProfiler : NonCopyable {
	explicit CrustaceanProfiler(const ProfilerRequest& request) : request(request) {}

	const ProfilerRequest request;
};

extern "C" {
void crustacean_error_desk_drop(CrustaceanErrorDesk* desk) {
	delete desk;
}
void crustacean_error_desk_conclude(CrustaceanErrorDesk* desk, CrustaceanOutcome outcome) {
	const Error error = outcome.state == CrustaceanState::Failed ? toError(outcome) : success();
	desk->errors.send(ErrorInfo{ error, desk->role, desk->id });
}

void crustacean_blob_manager_post_drop(CrustaceanBlobManagerPost* post) {
	delete post;
}
void crustacean_blob_manager_post_step_down(CrustaceanBlobManagerPost* post) {
	const auto& manager = post->manager->get();
	if (manager.present() && manager.get().first == post->epoch) {
		post->manager->set(Optional<std::pair<int64_t, BlobManagerInterface>>());
	}
}

void crustacean_trace_writer_drop(CrustaceanTraceWriter* writer) {
	delete writer;
}
double crustacean_trace_writer_interval(CrustaceanTraceWriter*) {
	return SERVER_KNOBS->TRACE_LOG_FLUSH_FAILURE_CHECK_INTERVAL_SECONDS;
}
CrustaceanOperation* crustacean_trace_writer_ping(CrustaceanTraceWriter*) {
	return awaited(timeoutError(pingTraceLogWriterThread(), SERVER_KNOBS->TRACE_LOG_PING_TIMEOUT_SECONDS));
}
void crustacean_trace_writer_publish(CrustaceanTraceWriter* writer, uint32_t isMissing) {
	std::set<std::string> issues;
	retrieveTraceLogIssues(issues);
	if (isMissing) {
		issues.insert("trace_log_writer_thread_unresponsive");
	}
	writer->issues->set(issues);
}

void crustacean_cache_keeper_drop(CrustaceanCacheKeeper* keeper) {
	delete keeper;
}
CrustaceanOperation* crustacean_cache_keeper_work(CrustaceanCacheKeeper* keeper) {
	return awaited(keeper->cache);
}
void crustacean_cache_keeper_report_end(CrustaceanCacheKeeper* keeper) {
	TraceEvent("StorageCacheRequestedReboot1", keeper->id).log();
}
void crustacean_cache_keeper_report_failure(CrustaceanCacheKeeper* keeper, CrustaceanOutcome fault) {
	TraceEvent("StorageCacheRequestedReboot2", keeper->id).detail("Code", toError(fault).code());
}
void crustacean_cache_keeper_restart(CrustaceanCacheKeeper* keeper) {
	TraceEvent("StorageCacheRequestedReboot", keeper->id).log();
	StorageServerInterface recruited;
	recruited.uniqueID = deterministicRandom()->randomUniqueID();
	recruited.locality = keeper->locality;
	recruited.initEndpoints();
	DUMPTOKEN(recruited.getValue);
	DUMPTOKEN(recruited.getKey);
	DUMPTOKEN(recruited.getKeyValues);
	DUMPTOKEN(recruited.getShardState);
	DUMPTOKEN(recruited.waitMetrics);
	DUMPTOKEN(recruited.splitMetrics);
	DUMPTOKEN(recruited.getStorageMetrics);
	DUMPTOKEN(recruited.waitFailure);
	DUMPTOKEN(recruited.getQueuingMetrics);
	DUMPTOKEN(recruited.getKeyValueStoreType);
	DUMPTOKEN(recruited.watchValue);
	keeper->cache = storageCacheServer(recruited, 0, keeper->db);
}

void crustacean_profiler_drop(CrustaceanProfiler* profiler) {
	delete profiler;
}
int32_t crustacean_profiler_kind(CrustaceanProfiler* profiler) {
	return profiler->request.type == ProfilerRequest::Type::GPROF_HEAP    ? 0
	       : profiler->request.action == ProfilerRequest::Action::RUN ? 2
	                                                                      : 1;
}
double crustacean_profiler_seconds(CrustaceanProfiler* profiler) {
	return profiler->request.duration;
}
void crustacean_profiler_dump_heap(CrustaceanProfiler*) {
	runHeapProfiler("User triggered heap dump");
}
CrustaceanOutcome crustacean_profiler_switch(CrustaceanProfiler* profiler, CrustaceanProfilerPosition position) {
	return attempted([&] {
		ProfilerRequest request = profiler->request;
		request.action = position == CrustaceanProfilerPosition::On    ? ProfilerRequest::Action::ENABLE
		                 : position == CrustaceanProfilerPosition::Off ? ProfilerRequest::Action::DISABLE
		                                                               : request.action;
		updateCpuProfiler(request);
	});
}
}

static Future<Void> forwardError(PromiseStream<ErrorInfo> errors, Role role, UID id, Future<Void> process) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_error_desk_hold(new CrustaceanErrorDesk(errors, role, id), completion, awaited(process));
	});
}

template <class T>
Future<Void> zombie(T workerInterface, Future<Void> worker) {
	return holdWhile(workerInterface, CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		                 return crustacean_worker_linger(awaited(worker), completion);
	                 }));
}

static Future<Void> loadedPonger(FutureStream<LoadedPingRequest> pings) {
	const Standalone<StringRef> load(std::string(20480, '.'));
	return crustaceanCounter(pings, [load](const LoadedPingRequest& request) {
		LoadedReply reply;
		reply.payload = request.loadReply ? load : Standalone<StringRef>();
		reply.id = request.id;
		request.reply.send(reply);
	});
}

static Future<Void> runProfiler(ProfilerRequest request) {
	const uint64_t nobody[2] = { 0, 0 };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_profiler_hold(new CrustaceanProfiler(request), nobody, completion);
	});
}

static Future<Void> monitorHighMemory(int64_t threshold) {
	auto check = [threshold]() {
		bool failed = false;
		if (checkHighMemory(threshold, &failed) && !failed) {
			runHeapProfiler("Highmem heap dump");
		}
		return !failed;
	};
	return threshold > 0 && check()
	           ? crustaceanRounds([]() { return delay(SERVER_KNOBS->HEAP_PROFILER_INTERVAL); }, check)
	           : Future<Void>(Void());
}

static Future<Void> storageCacheRollbackRebooter(Future<Void> cache,
                                                 UID id,
                                                 LocalityData locality,
                                                 Reference<AsyncVar<ServerDBInfo> const> db) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_cache_keeper_hold(new CrustaceanCacheKeeper(cache, id, locality, db), completion);
	});
}

Future<Void> traceRole(Role const& role, UID const& id) {
	return crustaceanRounds([]() { return delay(SERVER_KNOBS->ROLE_REFRESH_LOGGING_INTERVAL); },
	                        [role, id]() {
		                        TraceEvent("Role", id).detail("Transition", "Refresh").detail("As", role.roleName);
		                        return true;
	                        });
}

static Future<Void> monitorTraceLogIssues(Reference<AsyncVar<std::set<std::string>>> issues) {
	const uint64_t nobody[2] = { 0, 0 };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_trace_writer_hold(new CrustaceanTraceWriter(issues), nobody, completion);
	});
}

static Future<Void> chaosMetricsLogger() {
	auto* metrics = static_cast<ChaosMetrics*>(g_network->global(INetwork::enChaosMetrics));
	if (metrics) {
		metrics->clear();
	}
	return metrics ? crustaceanRounds([]() { return delay(FLOW_KNOBS->CHAOS_LOGGING_INTERVAL); },
	                                  [metrics]() {
		                                  TraceEvent event("ChaosMetrics");
		                                  event.detail("Elapsed", now() - metrics->startTime);
		                                  metrics->getFields(&event);
		                                  event.trackLatest("ChaosMetrics");
		                                  metrics->clear();
		                                  return true;
	                                  })
	               : Future<Void>(Void());
}

static Future<Void> resetBlobManagerWhenDoneOrError(Future<Void> process,
                                                    CrustaceanBlobManagerPost::Manager manager,
                                                    int64_t epoch) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_blob_manager_post_hold(
		    new CrustaceanBlobManagerPost(manager, epoch), completion, awaited(process));
	});
}
