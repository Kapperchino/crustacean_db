#include "CrustaceanTag.h"
#include "fdbclient/NativeAPI.actor.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/TransactionTagCounter.h"
#include "flow/actorcompiler.h"

struct CrustaceanCounter;
struct CrustaceanTagObserver {
	void* context;
	void (*observe)(void* context, CrustaceanBusyTag);
};
extern "C" {
CrustaceanCounter* crustacean_rate_counter_open(uint64_t first, uint64_t second, int64_t tracked);
void crustacean_rate_counter_close(CrustaceanCounter*);
void crustacean_rate_counter_add(CrustaceanCounter*, CrustaceanRateItems<CrustaceanRateTag>, uint64_t cost);
void crustacean_rate_counter_start_interval(CrustaceanCounter*, double sampleRate, int64_t leastRate, CrustaceanTagObserver);
}

class TransactionTagCounterImpl : NonCopyable {
public:
	explicit TransactionTagCounterImpl(UID id)
	  : counter(crustacean_rate_counter_open(id.first(), id.second(), SERVER_KNOBS->SS_THROTTLE_TAGS_TRACKED)) {}
	~TransactionTagCounterImpl() { crustacean_rate_counter_close(counter); }

	void addRequest(const TagSet& tags, int64_t bytes) {
		std::vector<CrustaceanRateTag> names;
		names.reserve(tags.size());
		std::transform(tags.begin(), tags.end(), std::back_inserter(names), toCrustaceanTag);
		crustacean_rate_counter_add(counter, names, getReadOperationCost(bytes));
	}

	void startNewInterval() {
		busiest.clear();
		crustacean_rate_counter_start_interval(
		    counter,
		    CLIENT_KNOBS->READ_TAG_SAMPLE_RATE,
		    SERVER_KNOBS->MIN_TAG_READ_PAGES_RATE,
		    { &busiest, [](void* context, CrustaceanBusyTag busy) {
			     static_cast<decltype(busiest)*>(context)->emplace_back(toRef(busy.tag.text), busy.rate, busy.busyness);
		     } });
	}

	const std::vector<StorageQueuingMetricsReply::TagInfo>& getBusiestTags() const { return busiest; }

private:
	CrustaceanCounter* const counter;
	std::vector<StorageQueuingMetricsReply::TagInfo> busiest;
};

TransactionTagCounter::TransactionTagCounter(UID id) : impl(PImpl<TransactionTagCounterImpl>::create(id)) {}
TransactionTagCounter::~TransactionTagCounter() = default;
void TransactionTagCounter::addRequest(Optional<TagSet> const& tags, int64_t bytes) {
	if (tags.present()) {
		impl->addRequest(tags.get(), bytes);
	}
}
void TransactionTagCounter::startNewInterval() {
	impl->startNewInterval();
}
std::vector<StorageQueuingMetricsReply::TagInfo> const& TransactionTagCounter::getBusiestTags() const {
	return impl->getBusiestTags();
}
