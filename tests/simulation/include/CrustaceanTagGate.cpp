#include "CrustaceanAllowance.h"
#include "CrustaceanTag.h"
#include "fdbserver/GrvProxyTagThrottler.h"
#include "flow/actorcompiler.h"

struct CrustaceanGate;
struct CrustaceanQuota {
	CrustaceanRateTag tag;
	double rate;
};
struct CrustaceanDismisser {
	void* context;
	void (*dismiss)(void* context, GetReadVersionRequest*, double waited, int32_t rejected);
};
extern "C" {
CrustaceanGate* crustacean_rate_gate_open(CrustaceanRateRelease, double longestWait);
void crustacean_rate_gate_close(CrustaceanGate*);
uint32_t crustacean_rate_gate_size(const CrustaceanGate*);
void crustacean_rate_gate_update_rates(CrustaceanGate*, CrustaceanRateItems<CrustaceanQuota>);
void crustacean_rate_gate_admit(CrustaceanGate*, CrustaceanRateTag, uint32_t count, GetReadVersionRequest*);
void crustacean_rate_gate_release(CrustaceanGate*, double elapsed, CrustaceanDismisser);

void crustacean_rate_version_request_drop(GetReadVersionRequest* request) {
	delete request;
}
}

namespace {

CrustaceanGate* toGate(const std::shared_ptr<void>& gate) {
	return static_cast<CrustaceanGate*>(gate.get());
}

struct Dismissals {
	LatencyBandsMap& latencyBands;
	Deque<GetReadVersionRequest>& batch;
	Deque<GetReadVersionRequest>& standard;

	void add(std::unique_ptr<GetReadVersionRequest> request, double waited, bool rejected) {
		auto const& [tag, count] = *request->tags.begin();
		request->proxyTagThrottledDuration = waited;
		latencyBands.addMeasurement(tag, waited, count);
		if (rejected) {
			request->reply.sendError(proxy_tag_throttled());
		} else {
			ASSERT(request->priority != TransactionPriority::IMMEDIATE);
			(request->priority == TransactionPriority::BATCH ? batch : standard).push_back(*request);
		}
	}
};

} // namespace

GrvProxyTagThrottler::GrvProxyTagThrottler(double maxThrottleDuration)
  : crustacean(crustacean_rate_gate_open(crustaceanRelease(), maxThrottleDuration), crustacean_rate_gate_close),
    maxThrottleDuration(maxThrottleDuration),
    latencyBandsMap("GrvProxyTagThrottler",
                    deterministicRandom()->randomUniqueID(),
                    SERVER_KNOBS->GLOBAL_TAG_THROTTLING_PROXY_LOGGING_INTERVAL,
                    SERVER_KNOBS->GLOBAL_TAG_THROTTLING_MAX_TAGS_TRACKED) {}

void GrvProxyTagThrottler::updateRates(TransactionTagMap<double> const& newRates) {
	std::vector<CrustaceanQuota> quotas;
	quotas.reserve(newRates.size());
	for (const auto& [tag, rate] : newRates) {
		quotas.push_back({ toCrustaceanTag(tag), rate });
	}
	crustacean_rate_gate_update_rates(toGate(crustacean), quotas);
}

void GrvProxyTagThrottler::addRequest(GetReadVersionRequest const& req) {
	ASSERT(req.isTagged());
	auto const& [tag, count] = *req.tags.begin();
	if (req.tags.size() > 1) {
		TraceEvent(SevWarnAlways, "GrvProxyTagThrottler_MultipleTags")
		    .suppressFor(60.0)
		    .detail("NumTags", req.tags.size())
		    .detail("UsingTag", tag);
	}
	crustacean_rate_gate_admit(toGate(crustacean), toCrustaceanTag(tag), count, new GetReadVersionRequest(req));
}

void GrvProxyTagThrottler::releaseTransactions(double elapsed,
                                               Deque<GetReadVersionRequest>& outBatchPriority,
                                               Deque<GetReadVersionRequest>& outDefaultPriority) {
	Dismissals dismissals{ latencyBandsMap, outBatchPriority, outDefaultPriority };
	crustacean_rate_gate_release(
	    toGate(crustacean),
	    elapsed,
	    { &dismissals, [](void* context, GetReadVersionRequest* request, double waited, int32_t rejected) {
		     static_cast<Dismissals*>(context)->add(std::unique_ptr<GetReadVersionRequest>(request), waited, rejected);
	     } });
}

void GrvProxyTagThrottler::addLatencyBandThreshold(double value) {
	latencyBandsMap.addThreshold(value);
}

uint32_t GrvProxyTagThrottler::size() const {
	return crustacean_rate_gate_size(toGate(crustacean));
}
