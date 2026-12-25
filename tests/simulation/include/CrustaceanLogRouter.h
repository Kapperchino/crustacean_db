#pragma once
#include "fdbrpc/Stats.h"
#include "fdbserver/LogSystem.h"
#include "fdbserver/ServerDBInfo.actor.h"
#include "fdbserver/TLogInterface.h"
#include "fdbserver/WorkerInterface.actor.h"
#include "flow/Histogram.h"

struct CrustaceanRouterWatch;

struct CrustaceanRouterStatus {
	int64_t version, minPopped, knownCommitted, popped;
	int32_t epochEnded, streams;
};

struct CrustaceanWaits {
	double total = 0;
	double longest = 0;

	void add(double seconds) {
		total += seconds;
		longest = std::max(longest, seconds);
	}
};

template <class Request>
struct CrustaceanInbox {
	Optional<Request> arrived;

	Request take() {
		Request request = arrived.get();
		arrived.reset();
		return request;
	}
};

struct LogRouterData : NonCopyable {
	const TLogInterface interf;
	const UID dbgid;
	const Reference<AsyncVar<ServerDBInfo> const> db;
	CrustaceanInbox<TLogPeekRequest> peeks;
	CrustaceanInbox<TLogPeekStreamRequest> streams;
	CrustaceanInbox<TLogPopRequest> pops;
	Reference<AsyncVar<Reference<ILogSystem>>> logSystem;
	Optional<UID> primaryPeekLocation;
	Tag routerTag;
	LogSet logSet;
	CrustaceanWaits waitForVersion;
	CrustaceanWaits getMore;
	int64_t generation;
	Reference<Histogram> peekLatencyDist;
	CounterCollection cc;
	Counter getMoreCount;
	Counter getMoreBlockedCount;
	Future<Void> logger;
	Reference<EventCacheHolder> eventCacheHolder;
	const CrustaceanRouterWatch* watch = nullptr;

	LogRouterData(const TLogInterface& interf,
	              const InitializeLogRouterRequest& req,
	              const Reference<AsyncVar<ServerDBInfo> const>& db);
	~LogRouterData();
	CrustaceanRouterStatus status() const;
};
