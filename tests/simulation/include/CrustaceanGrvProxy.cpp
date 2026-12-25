#include "CrustaceanGrvProxy.h"
#include "CrustaceanTag.h"
#include "fdbclient/Knobs.h"
#include "fdbclient/Tracing.h"
#include "fdbrpc/simulator.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/WorkerInterface.actor.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

struct CrustaceanGrvMark {
	uint64_t id[2];
	int32_t present;
};
struct CrustaceanReadFacts {
	uint32_t urgency;
	int32_t risky, knownCommitted, tagged;
	int64_t transactions;
	double askedAt, heldFor;
};
struct CrustaceanLiveVersion {
	int64_t version, knownCommitted;
};
struct CrustaceanGrvReading {
	int64_t version;
	int32_t busyness, batchThrottled, normalThrottled;
};
struct CrustaceanGrvUsage {
	int64_t transactions, batchTransactions, version;
	int32_t detailed;
};
struct CrustaceanGrvRuling {
	double rate, batchRate, lease;
};
struct CrustaceanGrvLabel {
	CrustaceanRateTag tag;
	uint32_t count;
};
struct CrustaceanGrvQuota {
	CrustaceanRateTag tag;
	double rate;
};
struct CrustaceanCallList {
	CrustaceanCall* const* first;
	size_t count;
};
enum class CrustaceanRefusal : uint32_t { NoRoom, BatchThrottled, TagThrottled };
enum class CrustaceanGrvStage : uint32_t { Asking, EpochConfirmed, Answered };
enum class CrustaceanGrvMetric : uint32_t {
	Asked,
	Answered,
	Refused,
	Throttled,
	Batches,
	BatchEntered,
	NormalEntered,
	ImmediateEntered,
	BatchLeft,
	NormalLeft,
	ImmediateLeft
};
enum class CrustaceanGrvTiming : uint32_t {
	EpochConfirmation,
	VersionReply,
	BatchQueue,
	NormalQueue,
	ImmediateQueue,
	BatchAnswer,
	NormalAnswer,
	ImmediateAnswer
};

namespace {

struct ReadCall final : CrustaceanRequestCall<GetReadVersionRequest> {
	ReadCall(GetReadVersionRequest&& request, CrustaceanGrvProxy* proxy)
	  : CrustaceanRequestCall(std::move(request)), proxy(proxy) {}

	CrustaceanGrvProxy* proxy;
};

ReadCall& asRead(CrustaceanCall* call) {
	return *static_cast<ReadCall*>(call);
}

const GetReadVersionRequest& requestOf(CrustaceanCall* call) {
	return asRead(call).request;
}

bool applies(const ClientTagThrottleLimits& limits) {
	return limits.expiration > now() && limits.tpsRate != std::numeric_limits<double>::max();
}

Optional<UID> toDebugID(const CrustaceanGrvMark& mark) {
	return mark.present ? Optional<UID>(UID(mark.id[0], mark.id[1])) : Optional<UID>();
}

LatencySample sampled(const char* name, UID id) {
	return LatencySample(
	    name, id, SERVER_KNOBS->LATENCY_METRICS_LOGGING_INTERVAL, SERVER_KNOBS->LATENCY_SKETCH_ACCURACY);
}

const char* thresholdEvent(TransactionPriority priority) {
	switch (priority) {
	case TransactionPriority::IMMEDIATE:
		return "ProxyGRVThresholdExceededSystem";
	case TransactionPriority::DEFAULT:
		return "ProxyGRVThresholdExceededDefault";
	default:
		return "ProxyGRVThresholdExceededBatch";
	}
}

const char* stageLocation(CrustaceanGrvStage stage) {
	switch (stage) {
	case CrustaceanGrvStage::Asking:
		return "GrvProxyServer.transactionStarter.AskLiveCommittedVersionFromMaster";
	case CrustaceanGrvStage::EpochConfirmed:
		return "GrvProxyServer.getLiveCommittedVersion.confirmEpochLive";
	case CrustaceanGrvStage::Answered:
		return "GrvProxyServer.getLiveCommittedVersion.After";
	}
	UNREACHABLE();
}

} // namespace

struct CrustaceanGrvInquiry {
	CrustaceanGrvInquiry(CrustaceanGrvProxy* proxy, CrustaceanCallList calls, Optional<UID> debugID)
	  : proxy(proxy), span("GP:getLiveCommittedVersion"_loc), throttles(proxy->clientThrottledTags),
	    midShardSize(proxy->midShardSize) {
		for (size_t i = 0; i < calls.count; i++) {
			span.addLink(requestOf(calls.first[i]).spanContext);
		}
		live = proxy->master.getLiveCommittedVersion.getReply(
		    GetRawCommittedVersionRequest(span.context, debugID, proxy->ssVersionVectorCache.getMaxVersion()),
		    TaskPriority::GetLiveCommittedVersionReply);
	}

	void throttle(const GetReadVersionRequest& request) {
		static const TransactionTagMap<ClientTagThrottleLimits> unlimited;
		auto throttled = throttles->find(request.priority);
		const auto& limited = throttled == throttles->end() ? unlimited : throttled->second;
		reply.tagThrottleInfo.clear();
		for (const auto& [tag, count] : request.tags) {
			auto limits = limited.find(tag);
			if (limits != limited.end() && applies(limits->second)) {
				reply.tagThrottleInfo[tag] = limits->second;
			}
		}
	}

	CrustaceanGrvProxy* proxy;
	Span span;
	Future<GetRawCommittedVersionReply> live;
	std::shared_ptr<const CrustaceanClientThrottles> throttles;
	int64_t midShardSize;
	GetReadVersionReply reply;
};

CrustaceanGrvStats::CrustaceanGrvStats(UID id, CrustaceanGrvProxy* proxy)
  : cc("GrvProxyStats", id.toString()), txnRequestIn("TxnRequestIn", cc), txnRequestOut("TxnRequestOut", cc),
    txnRequestErrors("TxnRequestErrors", cc), txnStartIn("TxnStartIn", cc), txnStartOut("TxnStartOut", cc),
    txnStartBatch("TxnStartBatch", cc), txnSystemPriorityStartIn("TxnSystemPriorityStartIn", cc),
    txnSystemPriorityStartOut("TxnSystemPriorityStartOut", cc), txnBatchPriorityStartIn("TxnBatchPriorityStartIn", cc),
    txnBatchPriorityStartOut("TxnBatchPriorityStartOut", cc),
    txnDefaultPriorityStartIn("TxnDefaultPriorityStartIn", cc),
    txnDefaultPriorityStartOut("TxnDefaultPriorityStartOut", cc), txnThrottled("TxnThrottled", cc),
    updatesFromRatekeeper("UpdatesFromRatekeeper", cc), leaseTimeouts("LeaseTimeouts", cc),
    defaultTxnGRVTimeInQueue(sampled("DefaultTxnGRVTimeInQueue", id)),
    batchTxnGRVTimeInQueue(sampled("BatchTxnGRVTimeInQueue", id)),
    grvLatencyBands("GRVLatencyBands", id, SERVER_KNOBS->STORAGE_LOGGING_DELAY),
    grvLatencySample(sampled("GRVLatencyMetrics", id)), grvBatchLatencySample(sampled("GRVBatchLatencyMetrics", id)),
    grvConfirmEpochLiveDist(
        Histogram::getHistogram("GrvProxy"_sr, "GrvConfirmEpochLive"_sr, Histogram::Unit::milliseconds)),
    grvGetCommittedVersionRpcDist(
        Histogram::getHistogram("GrvProxy"_sr, "GrvGetCommittedVersionRpc"_sr, Histogram::Unit::milliseconds)) {
	specialCounter(cc, "SystemGRVQueueSize", [proxy]() { return crustacean_grv_gauges(proxy->core).immediate; });
	specialCounter(cc, "DefaultGRVQueueSize", [proxy]() { return crustacean_grv_gauges(proxy->core).normal; });
	specialCounter(cc, "BatchGRVQueueSize", [proxy]() { return crustacean_grv_gauges(proxy->core).batch; });
	specialCounter(cc, "SystemAndDefaultTxnRateAllowed", [this]() { return int64_t(transactionRateAllowed); });
	specialCounter(cc, "BatchTransactionRateAllowed", [this]() { return int64_t(batchTransactionRateAllowed); });
	specialCounter(cc, "SystemAndDefaultTxnLimit", [proxy]() {
		return int64_t(crustacean_grv_gauges(proxy->core).normalLimit);
	});
	specialCounter(cc, "BatchTransactionLimit", [proxy]() {
		return int64_t(crustacean_grv_gauges(proxy->core).batchLimit);
	});
	specialCounter(cc, "PercentageOfDefaultGRVQueueProcessed", [proxy]() {
		return int64_t(100 * crustacean_grv_gauges(proxy->core).processedNormal);
	});
	specialCounter(cc, "PercentageOfBatchGRVQueueProcessed", [proxy]() {
		return int64_t(100 * crustacean_grv_gauges(proxy->core).processedBatch);
	});
	logger = cc.traceCounters("GrvProxyMetrics", id, SERVER_KNOBS->WORKER_LOGGING_INTERVAL, "GrvProxyMetrics");
}

CrustaceanGrvProxy::CrustaceanGrvProxy(UID dbgid,
                                       MasterInterface master,
                                       PublicRequestStream<GetReadVersionRequest> getConsistentReadVersion,
                                       Reference<AsyncVar<ServerDBInfo> const> db)
  : dbgid(dbgid), core(crustacean_grv_create(this,
                                             { { dbgid.first(), dbgid.second() },
                                               SERVER_KNOBS->START_TRANSACTION_MAX_QUEUE_SIZE,
                                               size_t(SERVER_KNOBS->START_TRANSACTION_MAX_REQUESTS_TO_START),
                                               SERVER_KNOBS->START_TRANSACTION_BATCH_QUEUE_CHECK_INTERVAL,
                                               SERVER_KNOBS->START_TRANSACTION_BATCH_INTERVAL_MIN,
                                               SERVER_KNOBS->START_TRANSACTION_BATCH_INTERVAL_MAX,
                                               SERVER_KNOBS->START_TRANSACTION_BATCH_INTERVAL_LATENCY_FRACTION,
                                               SERVER_KNOBS->START_TRANSACTION_BATCH_INTERVAL_SMOOTHER_ALPHA,
                                               SERVER_KNOBS->REQUIRED_MIN_RECOVERY_DURATION,
                                               SERVER_KNOBS->MIN_CONFIRM_INTERVAL,
                                               size_t(SERVER_KNOBS->MAX_COMMIT_UPDATES),
                                               SERVER_KNOBS->ALWAYS_CAUSAL_READ_RISKY,
                                               SERVER_KNOBS->ENFORCE_TAG_THROTTLING_ON_PROXIES,
                                               CLIENT_KNOBS->GRV_SUSTAINED_THROTTLING_THRESHOLD,
                                               SERVER_KNOBS->DETAILED_METRIC_UPDATE_RATE,
                                               FLOW_KNOBS->BASIC_LOAD_BALANCE_UPDATE_RATE,
                                               size_t(FLOW_KNOBS->BASIC_LOAD_BALANCE_BUCKETS),
                                               FLOW_KNOBS->BASIC_LOAD_BALANCE_COMPUTE_PRECISION,
                                               CLIENT_KNOBS->PROXY_MAX_TAG_THROTTLE_DURATION,
                                               crustaceanRelease() })),
    stats(dbgid, this), master(master), getConsistentReadVersion(getConsistentReadVersion),
    cx(openDBOnServer(db, TaskPriority::DefaultEndpoint, LockAware::True)), db(db),
    throttlingLatencies(
        std::make_unique<LatencyBandsMap>("GrvProxyTagThrottler",
                                          deterministicRandom()->randomUniqueID(),
                                          SERVER_KNOBS->GLOBAL_TAG_THROTTLING_PROXY_LOGGING_INTERVAL,
                                          SERVER_KNOBS->GLOBAL_TAG_THROTTLING_MAX_TAGS_TRACKED)),
    midShardSize(SERVER_KNOBS->MIN_SHARD_BYTES) {
	if (SERVER_KNOBS->ENABLE_VERSION_VECTOR) {
		versionVectorSizeOnGRVReply = std::make_unique<LatencySample>("VersionVectorSizeOnGRVReply",
		                                                              dbgid,
		                                                              SERVER_KNOBS->LATENCY_METRICS_LOGGING_INTERVAL,
		                                                              SERVER_KNOBS->LATENCY_SKETCH_ACCURACY);
	}
}

CrustaceanGrvProxy::~CrustaceanGrvProxy() {
	throttlingLatencies.reset();
	crustacean_grv_destroy(core);
}

void CrustaceanGrvProxy::updateLatencyBandConfig(Optional<LatencyBandConfig> newLatencyBandConfig) {
	if (newLatencyBandConfig.present() != latencyBandConfig.present() ||
	    (newLatencyBandConfig.present() && newLatencyBandConfig.get().grvConfig != latencyBandConfig.get().grvConfig)) {
		TraceEvent("LatencyBandGrvUpdatingConfig").detail("Present", newLatencyBandConfig.present());
		stats.grvLatencyBands.clearBands();
		if (newLatencyBandConfig.present()) {
			for (auto band : newLatencyBandConfig.get().grvConfig.bands) {
				stats.grvLatencyBands.addThreshold(band);
				throttlingLatencies->addThreshold(band);
			}
		}
	}
	latencyBandConfig = newLatencyBandConfig;
}

Future<Void> CrustaceanGrvProxy::serve(GrvProxyInterface proxy,
                                       PromiseStream<Future<Void>> crew,
                                       GetHealthMetricsReply* health,
                                       GetHealthMetricsReply* detailedHealth) {
	this->proxy = proxy;
	this->crew = crew;
	healthMetrics = health;
	detailedHealthMetrics = detailedHealth;
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_grv_serve(
		    core, toInbox<ReadCall>(proxy.getConsistentReadVersion.getFuture(), this), completion);
	});
}

Future<Void> CrustaceanGrvProxy::keepLease() const {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_grv_keep_lease(core, completion); });
}

extern "C" {

CrustaceanReadFacts crustacean_grv_facts(CrustaceanCall* call) {
	const GetReadVersionRequest& request = requestOf(call);
	return { uint32_t(request.priority),
		     bool(request.flags & GetReadVersionRequest::FLAG_CAUSAL_READ_RISKY),
		     bool(request.flags & GetReadVersionRequest::FLAG_USE_MIN_KNOWN_COMMITTED_VERSION),
		     request.isTagged(),
		     request.transactionCount,
		     request.requestTime(),
		     request.proxyTagThrottledDuration };
}
void crustacean_grv_enter(CrustaceanCall* call) {
	const GetReadVersionRequest& request = requestOf(call);
	for (const auto& [tag, count] : request.tags) {
		asRead(call).proxy->transactionTagCounter[tag] += count;
	}
	if (request.debugID.present()) {
		g_traceBatch.addEvent("TransactionDebug",
		                      request.debugID.get().first(),
		                      "GrvProxyServer.queueTransactionStartRequests.Before");
	}
}
CrustaceanGrvLabel crustacean_grv_label(CrustaceanCall* call) {
	const GetReadVersionRequest& request = requestOf(call);
	ASSERT(request.isTagged());
	const auto& [tag, count] = *request.tags.begin();
	if (request.tags.size() > 1) {
		TraceEvent(SevWarnAlways, "GrvProxyTagThrottler_MultipleTags")
		    .suppressFor(60.0)
		    .detail("NumTags", request.tags.size())
		    .detail("UsingTag", tag);
	}
	return { toCrustaceanTag(tag), count };
}
void crustacean_grv_note_throttling(CrustaceanCall* call, double waited) {
	ReadCall& read = asRead(call);
	const auto& [tag, count] = *read.request.tags.begin();
	read.request.proxyTagThrottledDuration = waited;
	read.proxy->throttlingLatencies->addMeasurement(tag, waited, count);
}
CrustaceanGrvMark crustacean_grv_attach(CrustaceanCall* call, CrustaceanGrvMark mark) {
	const GetReadVersionRequest& request = requestOf(call);
	if (request.debugID.present()) {
		UID id = mark.present ? UID(mark.id[0], mark.id[1]) : nondeterministicRandom()->randomUniqueID();
		g_traceBatch.addAttach("TransactionAttachID", request.debugID.get().first(), id.first());
		mark = { { id.first(), id.second() }, true };
	}
	return mark;
}
void crustacean_grv_refuse(CrustaceanCall* call, CrustaceanRefusal refusal) {
	const GetReadVersionRequest& request = requestOf(call);
	switch (refusal) {
	case CrustaceanRefusal::NoRoom:
		request.reply.sendError(grv_proxy_memory_limit_exceeded());
		TraceEvent(g_network->isSimulated() ? SevInfo : SevWarnAlways, thresholdEvent(request.priority))
		    .suppressFor(60);
		break;
	case CrustaceanRefusal::BatchThrottled:
		request.reply.sendError(batch_transaction_throttled());
		break;
	case CrustaceanRefusal::TagThrottled:
		request.reply.sendError(proxy_tag_throttled());
		break;
	}
}

void crustacean_grv_employ(CrustaceanGrvProxy* proxy, CrustaceanGrvWork* work) {
	proxy->crew.send(CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_grv_work(work, completion); }));
}
CrustaceanOperation* crustacean_grv_change(CrustaceanGrvProxy* proxy) {
	return toOperation(proxy->db->onChange());
}
int32_t crustacean_grv_is_enrolled(CrustaceanGrvProxy* proxy) {
	const ServerDBInfo& info = proxy->db->get();
	const auto& proxies = info.client.grvProxies;
	bool enrolled = std::find(proxies.begin(), proxies.end(), proxy->proxy) != proxies.end();
	ASSERT(!enrolled || info.recoveryState >= RecoveryState::ACCEPTING_COMMITS);
	return enrolled;
}
size_t crustacean_grv_proxies(CrustaceanGrvProxy* proxy) {
	return proxy->db->get().client.grvProxies.size();
}
int32_t crustacean_grv_is_hurried() {
	return g_simulator->speedUpSimulation;
}
double crustacean_grv_load() {
	return g_network->networkInfo.metrics.lastRunLoopBusyness;
}
CrustaceanOperation* crustacean_grv_confirm(CrustaceanGrvProxy* proxy, CrustaceanGrvMark mark) {
	return toOperation(proxy->logSystem->confirmEpochLive(toDebugID(mark)));
}
CrustaceanGrvInquiry* crustacean_grv_inquire(CrustaceanGrvProxy* proxy, CrustaceanCallList calls, CrustaceanGrvMark mark) {
	return new CrustaceanGrvInquiry(proxy, calls, toDebugID(mark));
}
void crustacean_grv_trace(CrustaceanGrvMark mark, CrustaceanGrvStage stage) {
	g_traceBatch.addEvent("TransactionDebug", mark.id[0], stageLocation(stage));
}

void crustacean_grv_count(CrustaceanGrvProxy* proxy, CrustaceanGrvMetric metric, int64_t amount) {
	CrustaceanGrvStats& stats = proxy->stats;
	switch (metric) {
	case CrustaceanGrvMetric::Asked:
		stats.txnRequestIn += amount;
		break;
	case CrustaceanGrvMetric::Answered:
		stats.txnRequestOut += amount;
		break;
	case CrustaceanGrvMetric::Refused:
		stats.txnRequestErrors += amount;
		break;
	case CrustaceanGrvMetric::Throttled:
		stats.txnThrottled += amount;
		break;
	case CrustaceanGrvMetric::Batches:
		stats.txnStartBatch += amount;
		break;
	case CrustaceanGrvMetric::BatchEntered:
		stats.txnStartIn += amount;
		stats.txnBatchPriorityStartIn += amount;
		break;
	case CrustaceanGrvMetric::NormalEntered:
		stats.txnStartIn += amount;
		stats.txnDefaultPriorityStartIn += amount;
		break;
	case CrustaceanGrvMetric::ImmediateEntered:
		stats.txnStartIn += amount;
		stats.txnSystemPriorityStartIn += amount;
		break;
	case CrustaceanGrvMetric::BatchLeft:
		stats.txnStartOut += amount;
		stats.txnBatchPriorityStartOut += amount;
		break;
	case CrustaceanGrvMetric::NormalLeft:
		stats.txnStartOut += amount;
		stats.txnDefaultPriorityStartOut += amount;
		break;
	case CrustaceanGrvMetric::ImmediateLeft:
		stats.txnStartOut += amount;
		stats.txnSystemPriorityStartOut += amount;
		break;
	}
}
void crustacean_grv_time(CrustaceanGrvProxy* proxy, CrustaceanGrvTiming timing, double seconds) {
	CrustaceanGrvStats& stats = proxy->stats;
	switch (timing) {
	case CrustaceanGrvTiming::EpochConfirmation:
		stats.grvConfirmEpochLiveDist->sampleSeconds(seconds);
		break;
	case CrustaceanGrvTiming::VersionReply:
		stats.grvGetCommittedVersionRpcDist->sampleSeconds(seconds);
		break;
	case CrustaceanGrvTiming::BatchQueue:
		stats.batchTxnGRVTimeInQueue.addMeasurement(seconds);
		break;
	case CrustaceanGrvTiming::NormalQueue:
		stats.defaultTxnGRVTimeInQueue.addMeasurement(seconds);
		break;
	case CrustaceanGrvTiming::ImmediateQueue:
		break;
	case CrustaceanGrvTiming::BatchAnswer:
		stats.grvBatchLatencySample.addMeasurement(seconds);
		break;
	case CrustaceanGrvTiming::NormalAnswer:
		stats.grvLatencySample.addMeasurement(seconds);
		stats.grvLatencyBands.addMeasurement(seconds);
		break;
	case CrustaceanGrvTiming::ImmediateAnswer:
		stats.grvLatencyBands.addMeasurement(seconds);
		break;
	}
}

CrustaceanOperation* crustacean_grv_inquiry_ask(CrustaceanGrvInquiry* inquiry) {
	return toOperation(success(inquiry->live));
}
CrustaceanLiveVersion crustacean_grv_inquiry_live(CrustaceanGrvInquiry* inquiry) {
	const GetRawCommittedVersionReply& live = inquiry->live.get();
	if (SERVER_KNOBS->ENABLE_VERSION_VECTOR) {
		inquiry->proxy->ssVersionVectorCache.applyDelta(live.ssVersionVectorDelta);
	}
	inquiry->reply.locked = live.locked;
	inquiry->reply.metadataVersion = live.metadataVersion;
	return { live.version, live.minKnownCommittedVersion };
}
void crustacean_grv_inquiry_reply(CrustaceanGrvInquiry* inquiry, CrustaceanCall* call, CrustaceanGrvReading reading) {
	const GetReadVersionRequest& request = requestOf(call);
	CrustaceanGrvProxy* proxy = inquiry->proxy;
	GetReadVersionReply& reply = inquiry->reply;
	reply.version = reading.version;
	reply.processBusyTime = reading.busyness;
	reply.midShardSize = inquiry->midShardSize;
	if (SERVER_KNOBS->ENABLE_VERSION_VECTOR) {
		proxy->ssVersionVectorCache.getDelta(request.maxVersion, reply.ssVersionVectorDelta);
		proxy->versionVectorSizeOnGRVReply->addMeasurement(reply.ssVersionVectorDelta.size());
	}
	reply.proxyId = proxy->dbgid;
	reply.proxyTagThrottledDuration = request.proxyTagThrottledDuration;
	inquiry->throttle(request);
	reply.rkBatchThrottled = reading.batchThrottled;
	reply.rkDefaultThrottled = reading.normalThrottled;
	request.reply.send(reply);
}
void crustacean_grv_inquiry_drop(CrustaceanGrvInquiry* inquiry) {
	delete inquiry;
}

int32_t crustacean_rate_source(CrustaceanGrvProxy* proxy, uint64_t* id) {
	const auto& ratekeeper = proxy->db->get().ratekeeper;
	if (ratekeeper.present()) {
		id[0] = ratekeeper.get().id().first();
		id[1] = ratekeeper.get().id().second();
	}
	return ratekeeper.present();
}
CrustaceanOperation* crustacean_rate_ask(CrustaceanGrvProxy* proxy, CrustaceanGrvUsage usage) {
	Future<GetRateInfoReply> reply = brokenPromiseToNever(
	    proxy->db->get().ratekeeper.get().getRateInfo.getReply(GetRateInfoRequest(proxy->proxy.id(),
	                                                                              usage.transactions,
	                                                                              usage.batchTransactions,
	                                                                              usage.version,
	                                                                              proxy->transactionTagCounter,
	                                                                              usage.detailed)));
	proxy->transactionTagCounter.clear();
	return toOperation(map(reply, [proxy](const GetRateInfoReply& rate) {
		proxy->rate = rate;
		return Void();
	}));
}
CrustaceanGrvRuling crustacean_rate_ruling(CrustaceanGrvProxy* proxy) {
	const GetRateInfoReply& rate = proxy->rate;
	return { rate.transactionRate, rate.batchTransactionRate, rate.leaseDuration };
}
void crustacean_rate_adopt(CrustaceanGrvProxy* proxy,
                           int32_t detailed,
                           void* learned,
                           void (*learn)(void* learned, CrustaceanRateItems<CrustaceanGrvQuota>)) {
	GetRateInfoReply& rate = proxy->rate;
	proxy->stats.transactionRateAllowed = rate.transactionRate;
	proxy->stats.batchTransactionRateAllowed = rate.batchTransactionRate;
	++proxy->stats.updatesFromRatekeeper;
	proxy->healthMetrics->update(rate.healthMetrics, detailed, true);
	if (detailed) {
		proxy->detailedHealthMetrics->update(rate.healthMetrics, true, true);
	}
	if (rate.clientThrottledTags.present()) {
		proxy->clientThrottledTags =
		    std::make_shared<const CrustaceanClientThrottles>(std::move(rate.clientThrottledTags.get()));
	}
	if (rate.proxyThrottledTags.present()) {
		std::vector<CrustaceanGrvQuota> quotas;
		quotas.reserve(rate.proxyThrottledTags.get().size());
		for (const auto& [tag, tagRate] : rate.proxyThrottledTags.get()) {
			quotas.push_back({ toCrustaceanTag(tag), tagRate });
		}
		learn(learned, quotas);
	}
}
void crustacean_rate_expire(CrustaceanGrvProxy* proxy) {
	++proxy->stats.leaseTimeouts;
	TraceEvent(SevWarn, "GrvProxyRateLeaseExpired", proxy->proxy.id()).suppressFor(5.0);
}
}
