#include "CrustaceanRateCluster.h"
#include "CrustaceanFlow.h"
#include "CrustaceanTag.h"
#include "CrustaceanThrottling.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/Ratekeeper.h"
#include "fdbserver/TagThrottler.h"
#include "flow/actorcompiler.h"

struct CrustaceanHandle;

struct CrustaceanTagQuota {
	int64_t reserved, total;
};

struct CrustaceanStorageLoad {
	uint64_t id[2];
	CrustaceanKey zone;
	int32_t hasZone, hasRatio;
	double ratio;
	int64_t queue, lag;
	CrustaceanRateItems<CrustaceanBusyTag> reads, writes;
};

struct CrustaceanLimitVisitor {
	void* context;
	void (*visit)(void* context, CrustaceanRateTag, int32_t urgency, CrustaceanLimit);
};

struct CrustaceanRateVisitor {
	void* context;
	void (*visit)(void* context, CrustaceanRateTag, double rate);
};

extern "C" {
CrustaceanHandle* crustacean_rate_throttler_open_quotas(uint64_t first,
                                                   uint64_t second,
                                                   CrustaceanOwnedDatabase*,
                                                   const CrustaceanQuotaKnobs*,
                                                   int32_t sparedZones);
void crustacean_rate_throttler_close(CrustaceanHandle*);
uint64_t crustacean_rate_throttler_monitor(const CrustaceanHandle*, CrustaceanCompletion);
uint64_t crustacean_rate_throttler_revision(const CrustaceanHandle*);
CrustaceanRateCensus crustacean_rate_throttler_census(const CrustaceanHandle*);
void crustacean_rate_throttler_add_requests(const CrustaceanHandle*, CrustaceanRateTag, int32_t count);
void crustacean_rate_throttler_client_limits(const CrustaceanHandle*, CrustaceanLimitVisitor);
void crustacean_rate_throttler_proxy_rates(const CrustaceanHandle*, int32_t proxies, CrustaceanRateVisitor);
uint64_t crustacean_rate_throttler_observe(const CrustaceanHandle*, const CrustaceanStorageLoad*, CrustaceanCompletion);
void crustacean_rate_quotas_set(const CrustaceanHandle*, CrustaceanRateTag, const CrustaceanTagQuota*);
void crustacean_rate_quotas_forget_idle_tags(const CrustaceanHandle*);
uint32_t crustacean_rate_quotas_tracked(const CrustaceanHandle*);
}

namespace {

using BusyTags = std::vector<StorageQueuingMetricsReply::TagInfo>;
using ClientLimits = PrioritizedTransactionTagMap<ClientTagThrottleLimits>;

std::vector<CrustaceanBusyTag> toBusyTags(const BusyTags& tags) {
	std::vector<CrustaceanBusyTag> busy;
	busy.reserve(tags.size());
	for (const auto& tag : tags) {
		busy.push_back({ toCrustaceanTag(tag.tag), tag.rate, tag.fractionalBusyness });
	}
	return busy;
}

CrustaceanHandle* openQuotas(const Database& db, UID id, int sparedZones) {
	CrustaceanQuotaKnobs knobs;
	return crustacean_rate_throttler_open_quotas(id.first(), id.second(), toOwned(db), &knobs, sparedZones);
}

class RustThrottler : NonCopyable {
public:
	explicit RustThrottler(CrustaceanHandle* handle) : handle(handle) {}
	~RustThrottler() { crustacean_rate_throttler_close(handle); }

	Future<Void> monitorThrottlingChanges() {
		return CrustaceanActor<Void>::run(
		    [this](CrustaceanCompletion completion) { return crustacean_rate_throttler_monitor(handle, completion); });
	}

	void addRequests(const TransactionTag& tag, int count) {
		crustacean_rate_throttler_add_requests(handle, toCrustaceanTag(tag), count);
	}
	uint64_t revision() const { return crustacean_rate_throttler_revision(handle); }
	CrustaceanRateCensus census() const { return crustacean_rate_throttler_census(handle); }

	ClientLimits getClientRates() {
		ClientLimits limits;
		crustacean_rate_throttler_client_limits(
		    handle, { &limits, [](void* context, CrustaceanRateTag tag, int32_t urgency, CrustaceanLimit limit) {
			             auto& limits = *static_cast<ClientLimits*>(context);
			             limits[TransactionPriority(urgency)][TransactionTag(toRef(tag.text))] =
			                 ClientTagThrottleLimits(limit.rate, limit.expiration);
		             } });
		return limits;
	}

	TransactionTagMap<double> getProxyRates(int proxies) {
		TransactionTagMap<double> rates;
		crustacean_rate_throttler_proxy_rates(
		    handle, proxies, { &rates, [](void* context, CrustaceanRateTag tag, double rate) {
			                      auto& rates = *static_cast<TransactionTagMap<double>*>(context);
			                      rates[TransactionTag(toRef(tag.text))] = rate;
		                      } });
		return rates;
	}

	Future<Void> observe(const StorageQueueInfo& storage) {
		auto reads = toBusyTags(storage.busiestReadTags);
		auto writes = toBusyTags(storage.busiestWriteTags);
		Optional<Standalone<StringRef>> zone = storage.locality.zoneId();
		Standalone<StringRef> zoneName = zone.present() ? zone.get() : Standalone<StringRef>();
		auto ratio = storage.getTagThrottlingRatio(SERVER_KNOBS->AUTO_TAG_THROTTLE_STORAGE_QUEUE_BYTES,
		                                           SERVER_KNOBS->AUTO_TAG_THROTTLE_SPRING_BYTES_STORAGE_SERVER);
		CrustaceanStorageLoad load{ { storage.id.first(), storage.id.second() },
			                        toCrustacean(zoneName),
			                        zone.present(),
			                        ratio.present(),
			                        ratio.orDefault(0),
			                        storage.getStorageQueueBytes(),
			                        storage.getDurabilityLag(),
			                        reads,
			                        writes };
		return CrustaceanActor<Void>::run([this, &load](CrustaceanCompletion completion) {
			return crustacean_rate_throttler_observe(handle, &load, completion);
		});
	}

	CrustaceanHandle* const handle;
};

} // namespace

class GlobalTagThrottlerImpl : public RustThrottler {
public:
	GlobalTagThrottlerImpl(const Database& db, UID id, int sparedZones) : RustThrottler(openQuotas(db, id, sparedZones)) {}
};

GlobalTagThrottler::GlobalTagThrottler(Database db, UID id, int maxFallingBehind)
  : impl(PImpl<GlobalTagThrottlerImpl>::create(db, id, maxFallingBehind)) {}
GlobalTagThrottler::~GlobalTagThrottler() = default;
Future<Void> GlobalTagThrottler::monitorThrottlingChanges() {
	return impl->monitorThrottlingChanges();
}
void GlobalTagThrottler::addRequests(TransactionTag tag, int count) {
	impl->addRequests(tag, count);
}
uint64_t GlobalTagThrottler::getThrottledTagChangeId() const {
	return impl->revision();
}
PrioritizedTransactionTagMap<ClientTagThrottleLimits> GlobalTagThrottler::getClientRates() {
	return impl->getClientRates();
}
TransactionTagMap<double> GlobalTagThrottler::getProxyRates(int numProxies) {
	return impl->getProxyRates(numProxies);
}
int64_t GlobalTagThrottler::autoThrottleCount() const {
	return impl->census().automatic;
}
uint32_t GlobalTagThrottler::busyReadTagCount() const {
	return impl->census().busyReads;
}
uint32_t GlobalTagThrottler::busyWriteTagCount() const {
	return impl->census().busyWrites;
}
int64_t GlobalTagThrottler::manualThrottleCount() const {
	return impl->census().manual;
}
bool GlobalTagThrottler::isAutoThrottlingEnabled() const {
	return impl->census().automation;
}
Future<Void> GlobalTagThrottler::tryUpdateAutoThrottling(StorageQueueInfo const& storage) {
	return impl->observe(storage);
}
void GlobalTagThrottler::setQuota(TransactionTagRef tag, ThrottleApi::TagQuotaValue const& quota) {
	CrustaceanTagQuota limits{ quota.reservedQuota, quota.totalQuota };
	crustacean_rate_quotas_set(impl->handle, toCrustaceanTag(tag), &limits);
}
void GlobalTagThrottler::removeQuota(TransactionTagRef tag) {
	crustacean_rate_quotas_set(impl->handle, toCrustaceanTag(tag), nullptr);
}
void GlobalTagThrottler::removeExpiredTags() {
	crustacean_rate_quotas_forget_idle_tags(impl->handle);
}
uint32_t GlobalTagThrottler::tagsTracked() const {
	return crustacean_rate_quotas_tracked(impl->handle);
}
