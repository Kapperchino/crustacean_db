#include "CrustaceanLogRouter.h"
#include "CrustaceanFlow.h"
#include "CrustaceanLogCursor.h"
#include "fdbserver/Knobs.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

struct CrustaceanRouterOptions {
	LogRouterData* realm;
	uint64_t id[2];
	uint64_t recoveryCount;
	int64_t start, readableVersions, versionsInFlight;
	double trackerExpiration, peekDelay, switchPatience, batchingInterval, refreshInterval;
	int32_t blockBytes, largestMessage, fullReplyBytes, parallelRequests;
	int32_t batchesEmptyReplies, prefersSatellites, remoteLogs, locality;
	CrustaceanReaderTag tag;
};
struct CrustaceanDestinations {
	const int32_t* first;
	size_t count;
};
struct CrustaceanReaderTags {
	const Tag* first;
	size_t count;
};

using CrustaceanRouterAnswer = ReplyPromise<TLogPeekReply>;
using CrustaceanOutlet = ReplyPromiseStream<TLogPeekStreamReply>;
using CrustaceanReceipt = ReplyPromise<Void>;

struct CrustaceanReign {
	uint64_t recoveryCount;
	int32_t state, listed;
};
struct CrustaceanPeekCall {
	CrustaceanReaderPeek peek;
	CrustaceanRouterAnswer* answer;
};
struct CrustaceanStreamCall {
	CrustaceanReaderPeek peek;
	uint64_t token[2];
	CrustaceanOutlet* outlet;
};
struct CrustaceanPopCall {
	CrustaceanReaderTag tag;
	int64_t to, durable;
	CrustaceanReceipt* receipt;
};

extern "C" {
uint64_t crustacean_router_hold(const CrustaceanRouterOptions*, CrustaceanCompletion);
CrustaceanRouterStatus crustacean_router_status(const CrustaceanRouterWatch*);
void crustacean_router_unwatch(const CrustaceanRouterWatch*);
}

namespace {

int64_t takeMilliseconds(double& seconds) {
	return int64_t(1000 * std::exchange(seconds, 0));
}

TLogPeekReply toPeekReply(const CrustaceanReaderPeekReply& raw) {
	TLogPeekReply reply;
	reply.messages = StringRef(reply.arena, toRef(raw.contents));
	reply.end = raw.end;
	reply.maxKnownVersion = raw.latest;
	reply.minKnownCommittedVersion = raw.committed;
	reply.onlySpilled = raw.onlySpilled;
	if (raw.hasPopped) {
		reply.popped = raw.popped;
	}
	if (raw.hasBegin) {
		reply.begin = raw.begin;
	}
	return reply;
}

CrustaceanRouterOptions toOptions(LogRouterData* realm, const InitializeLogRouterRequest& req) {
	return { realm,
		     { realm->dbgid.first(), realm->dbgid.second() },
		     req.recoveryCount,
		     req.startVersion,
		     SERVER_KNOBS->MAX_READ_TRANSACTION_LIFE_VERSIONS,
		     SERVER_KNOBS->MAX_VERSIONS_IN_FLIGHT,
		     SERVER_KNOBS->PEEK_TRACKER_EXPIRATION_TIME,
		     SERVER_KNOBS->TLOG_PEEK_DELAY,
		     SERVER_KNOBS->LOG_ROUTER_PEEK_SWITCH_DC_TIME,
		     SERVER_KNOBS->PEEK_BATCHING_EMPTY_MSG_INTERVAL,
		     SERVER_KNOBS->ROLE_REFRESH_LOGGING_INTERVAL,
		     int32_t(SERVER_KNOBS->TLOG_MESSAGE_BLOCK_BYTES),
		     int32_t(SERVER_KNOBS->MAX_MESSAGE_SIZE),
		     SERVER_KNOBS->DESIRED_TOTAL_BYTES,
		     SERVER_KNOBS->PARALLEL_GET_MORE_REQUESTS,
		     SERVER_KNOBS->PEEK_BATCHING_EMPTY_MSG,
		     SERVER_KNOBS->LOG_ROUTER_PEEK_FROM_SATELLITES_PREFERRED,
		     int32_t(req.tLogLocalities.size()),
		     req.locality,
		     { req.routerTag.locality, req.routerTag.id } };
}

template <class Request>
CrustaceanOperation* awaitNext(CrustaceanInbox<Request>& inbox, const RequestStream<Request>& requests) {
	return toOperation(store(inbox.arrived, waitAndForward(requests.getFuture())));
}

}

LogRouterData::LogRouterData(const TLogInterface& interf,
                             const InitializeLogRouterRequest& req,
                             const Reference<AsyncVar<ServerDBInfo> const>& db)
  : interf(interf), dbgid(interf.id()), db(db), logSystem(new AsyncVar<Reference<ILogSystem>>()), routerTag(req.routerTag),
    generation(req.recoveryCount),
    peekLatencyDist(Histogram::getHistogram("LogRouter"_sr, "PeekTLogLatency"_sr, Histogram::Unit::milliseconds)),
    cc("LogRouter", dbgid.toString()), getMoreCount("GetMoreCount", cc),
    getMoreBlockedCount("GetMoreBlockedCount", cc) {
	logSet.logServers.resize(req.tLogLocalities.size());
	logSet.tLogPolicy = req.tLogPolicy;
	logSet.locality = req.locality;
	logSet.updateLocalitySet(req.tLogLocalities);

	eventCacheHolder = makeReference<EventCacheHolder>(dbgid.shortString() + ".PeekLocation");

	specialCounter(cc, "Version", [this]() { return status().version; });
	specialCounter(cc, "MinPopped", [this]() { return status().minPopped; });
	specialCounter(cc, "FetchedVersions", [this]() {
		CrustaceanRouterStatus now = status();
		return std::max<Version>(
		    0, std::min<Version>(SERVER_KNOBS->MAX_READ_TRANSACTION_LIFE_VERSIONS, now.version - now.minPopped));
	});
	specialCounter(cc, "MinKnownCommittedVersion", [this]() { return status().knownCommitted; });
	specialCounter(cc, "PoppedVersion", [this]() { return status().popped; });
	specialCounter(cc, "FoundEpochEnd", [this]() { return status().epochEnded; });
	specialCounter(cc, "WaitForVersionMS", [this]() { return takeMilliseconds(waitForVersion.total); });
	specialCounter(cc, "WaitForVersionMaxMS", [this]() { return takeMilliseconds(waitForVersion.longest); });
	specialCounter(cc, "GetMoreMS", [this]() { return takeMilliseconds(getMore.total); });
	specialCounter(cc, "GetMoreMaxMS", [this]() { return takeMilliseconds(getMore.longest); });
	specialCounter(cc, "Generation", [this]() { return generation; });
	specialCounter(cc, "ActivePeekStreams", [this]() { return status().streams; });
	logger = cc.traceCounters(
	    "LogRouterMetrics", dbgid, SERVER_KNOBS->WORKER_LOGGING_INTERVAL, "LogRouterMetrics", [this](TraceEvent& te) {
		    te.detail("PrimaryPeekLocation", primaryPeekLocation);
		    te.detail("RouterTag", routerTag.toString());
	    });
}

CrustaceanRouterStatus LogRouterData::status() const {
	return watch ? crustacean_router_status(watch) : CrustaceanRouterStatus();
}

LogRouterData::~LogRouterData() {
	logger.cancel();
	if (watch) {
		crustacean_router_unwatch(watch);
	}
}

Future<Void> logRouter(TLogInterface const& interf,
                       InitializeLogRouterRequest const& req,
                       Reference<AsyncVar<ServerDBInfo> const> const& db) {
	return guarded([&]() {
		auto realm = new LogRouterData(interf, req, db);
		CrustaceanRouterOptions options = toOptions(realm, req);
		return CrustaceanActor<Void>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_router_hold(&options, completion); });
	});
}

extern "C" {

void crustacean_realm_watch(LogRouterData* self, const CrustaceanRouterWatch* watch) {
	self->watch = watch;
}
void crustacean_realm_drop(LogRouterData* self) {
	delete self;
}
CrustaceanReign crustacean_router_realm_reign(const LogRouterData* self) {
	const ServerDBInfo& info = self->db->get();
	return { info.recoveryCount, int32_t(info.recoveryState), info.logSystemConfig.hasLogRouter(self->dbgid) };
}
CrustaceanOperation* crustacean_realm_next_reign(const LogRouterData* self) {
	return toOperation(self->db->onChange());
}
CrustaceanOutcome crustacean_realm_reconnect(LogRouterData* self) {
	return attempted(
	    [&]() { self->logSystem->set(ILogSystem::fromServerDBInfo(self->dbgid, self->db->get(), true)); });
}
CrustaceanOperation* crustacean_realm_next_peek(LogRouterData* self) {
	return awaitNext(self->peeks, self->interf.peekMessages);
}
CrustaceanPeekCall crustacean_realm_take_peek(LogRouterData* self) {
	TLogPeekRequest request = self->peeks.take();
	UID cursor = request.sequence.present() ? request.sequence.get().first : UID();
	return { { request.begin,
		       { cursor.first(), cursor.second() },
		       request.sequence.present() ? request.sequence.get().second : 0,
		       request.sequence.present(),
		       request.returnIfBlocked,
		       request.onlySpilled,
		       { request.tag.locality, request.tag.id } },
		     new CrustaceanRouterAnswer(request.reply) };
}
CrustaceanOperation* crustacean_realm_next_stream(LogRouterData* self) {
	return awaitNext(self->streams, self->interf.peekStreamMessages);
}
CrustaceanStreamCall crustacean_realm_take_stream(LogRouterData* self) {
	TLogPeekStreamRequest request = self->streams.take();
	UID token = self->interf.peekStreamMessages.getEndpoint().token;
	request.reply.setByteLimit(std::min(SERVER_KNOBS->MAXIMUM_PEEK_BYTES, request.limitBytes));
	return { { request.begin,
		       { 0, 0 },
		       0,
		       false,
		       request.returnIfBlocked,
		       false,
		       { request.tag.locality, request.tag.id } },
		     { token.first(), token.second() },
		     new CrustaceanOutlet(request.reply) };
}
CrustaceanOperation* crustacean_realm_next_pop(LogRouterData* self) {
	return awaitNext(self->pops, self->interf.popMessages);
}
CrustaceanPopCall crustacean_realm_take_pop(LogRouterData* self) {
	TLogPopRequest request = self->pops.take();
	return { { request.tag.locality, request.tag.id },
		     request.to,
		     request.durableKnownCommittedVersion,
		     new CrustaceanReceipt(request.reply) };
}

Future<Void>* crustacean_upstream_change(const LogRouterData* self) {
	return new Future<Void>(self->logSystem->onChange());
}
CrustaceanOutcome crustacean_upstream_peek(const LogRouterData* self, int64_t begin, int32_t satellite) {
	return attempted([&]() {
		Reference<ILogSystem> logSystem = self->logSystem->get();
		return logSystem ? shareCrustaceanCursor(
		                       logSystem->peekLogRouter(self->dbgid, begin, self->routerTag, bool(satellite)))
		                 : nullptr;
	});
}
CrustaceanOutcome crustacean_upstream_pop(const LogRouterData* self, int64_t to) {
	return attempted([&]() {
		Reference<ILogSystem> logSystem = self->logSystem->get();
		if (logSystem) {
			logSystem->pop(to, logSystem->getPseudoPopTag(self->routerTag, ProcessClass::LogRouterClass));
		}
	});
}
CrustaceanOutcome crustacean_upstream_destinations(LogRouterData* self,
                                                   CrustaceanReaderTags tags,
                                                   void* context,
                                                   void (*visit)(void* context, CrustaceanDestinations)) {
	return attempted([&]() {
		std::vector<int> destinations;
		self->logSet.getPushLocations(
		    VectorRef<Tag>(const_cast<Tag*>(tags.first), int(tags.count)), destinations, 0);
		visit(context, { destinations.data(), destinations.size() });
	});
}
void crustacean_upstream_note_location(LogRouterData* self, const uint64_t* location) {
	self->primaryPeekLocation = location ? Optional<UID>(UID(location[0], location[1])) : Optional<UID>();
	TraceEvent("LogRouterPeekLocation", self->dbgid)
	    .detail("LogID", self->primaryPeekLocation)
	    .trackLatest(self->eventCacheHolder->trackingKey);
}
void crustacean_upstream_note_fetch(LogRouterData* self, int32_t blocked) {
	++self->getMoreCount;
	self->getMoreBlockedCount += blocked;
}
void crustacean_upstream_note_fetched(LogRouterData* self, double seconds) {
	self->peekLatencyDist->sampleSeconds(seconds);
	self->getMore.add(seconds);
}
void crustacean_upstream_note_held_back(LogRouterData* self, double seconds) {
	self->waitForVersion.add(seconds);
}

void crustacean_answer_send(const CrustaceanRouterAnswer* answer, CrustaceanReaderPeekReply reply) {
	answer->send(toPeekReply(reply));
}
void crustacean_answer_fail(const CrustaceanRouterAnswer* answer, int32_t code) {
	answer->sendError(Error::fromCode(code));
}
void crustacean_answer_drop(CrustaceanRouterAnswer* answer) {
	delete answer;
}

CrustaceanOperation* crustacean_outlet_ready(const CrustaceanOutlet* outlet) {
	return toOperation(guarded([&]() { return outlet->onReady(); }));
}
NetworkAddress* crustacean_outlet_peer(const CrustaceanOutlet* outlet) {
	return new NetworkAddress(outlet->getEndpoint().getPrimaryAddress());
}
CrustaceanOutcome crustacean_outlet_send(const CrustaceanOutlet* outlet, CrustaceanReaderPeekReply reply) {
	return attempted([&]() { outlet->send(TLogPeekStreamReply(toPeekReply(reply))); });
}
void crustacean_outlet_fail(const CrustaceanOutlet* outlet, int32_t code) {
	outlet->sendError(Error::fromCode(code));
}
void crustacean_outlet_drop(CrustaceanOutlet* outlet) {
	delete outlet;
}

void crustacean_receipt_acknowledge(const CrustaceanReceipt* receipt) {
	receipt->send(Void());
}
void crustacean_receipt_drop(CrustaceanReceipt* receipt) {
	delete receipt;
}
}
