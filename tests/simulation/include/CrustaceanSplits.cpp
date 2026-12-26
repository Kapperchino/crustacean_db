#include "CrustaceanSplits.h"

static CrustaceanCollector<CrustaceanKey> into(Standalone<VectorRef<KeyRef>>& keys) {
	return { &keys, [](void* keys, CrustaceanKey key) {
		        auto& collected = *static_cast<Standalone<VectorRef<KeyRef>>*>(keys);
		        collected.push_back_deep(collected.arena(), toRef(key));
	        } };
}

static std::vector<CrustaceanKey> toCrustacean(const VectorRef<KeyRef>& keys) {
	std::vector<CrustaceanKey> items;
	items.reserve(keys.size());
	for (const auto& key : keys) {
		items.push_back(toCrustacean(key));
	}
	return items;
}

CrustaceanSplitRules::CrustaceanSplitRules(const KeyRef& last, const StorageMetrics& used)
  : splits(crustacean_splits_after(toCrustacean(last), toCrustacean(used))) {}

CrustaceanSplitRules::CrustaceanSplitRules(const KeyRef& begin) : splits(crustacean_splits_starting_at(toCrustacean(begin))) {}

void CrustaceanSplitRules::take(const SplitMetricsReply& reply) {
	const auto points = toCrustacean(reply.splits);
	const int32_t code =
	    crustacean_splits_take(splits.get(), { points.data(), points.size() }, toCrustacean(reply.used));
	if (code != error_code_success) {
		ASSERT_WE_THINK(false);
		throw Error::fromCode(code);
	}
}

void CrustaceanSplitRules::dropSmallEnd(const StorageMetrics& limit, double share) {
	crustacean_splits_drop_small_end(splits.get(), toCrustacean(limit), share);
}

StorageMetrics CrustaceanSplitRules::used() const {
	return fromCrustacean(crustacean_splits_used(splits.get()));
}

Key CrustaceanSplitRules::last() const {
	Standalone<VectorRef<KeyRef>> keys;
	crustacean_splits_last(splits.get(), into(keys));
	return Key(keys[0], keys.arena());
}

Standalone<VectorRef<KeyRef>> CrustaceanSplitRules::points() const {
	Standalone<VectorRef<KeyRef>> keys;
	crustacean_splits_points(splits.get(), into(keys));
	return keys;
}

Standalone<VectorRef<KeyRef>> crustaceanJoinSplits(const KeyRangeRef& keys,
                                                   const std::vector<KeyRef>& begins,
                                                   const std::vector<VectorRef<KeyRef>>& points) {
	std::vector<std::vector<CrustaceanKey>> items;
	std::vector<CrustaceanChunk> chunks;
	items.reserve(begins.size());
	chunks.reserve(begins.size());
	for (size_t i = 0; i < begins.size(); i++) {
		items.push_back(toCrustacean(points[i]));
		chunks.push_back({ toCrustacean(begins[i]), { items.back().data(), items.back().size() } });
	}
	Standalone<VectorRef<KeyRef>> joined;
	crustacean_splits_join(
	    toCrustacean(keys.begin), toCrustacean(keys.end), { chunks.data(), chunks.size() }, into(joined));
	return joined;
}
