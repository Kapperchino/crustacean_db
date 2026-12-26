#pragma once
#include "CrustaceanMetadata.h"
#include "CrustaceanMeasure.h"
#include <memory>

struct CrustaceanSplitting;

struct CrustaceanChunk {
	CrustaceanKey begin;
	CrustaceanItems<CrustaceanKey> points;
};

struct CrustaceanExclusionCheck {
	int32_t tolerance, excluded, safe;
};

extern "C" {
CrustaceanSplitting* crustacean_splits_after(CrustaceanKey last, CrustaceanMetrics used);
CrustaceanSplitting* crustacean_splits_starting_at(CrustaceanKey begin);
void crustacean_splits_close(CrustaceanSplitting*);
int32_t crustacean_splits_take(CrustaceanSplitting*, CrustaceanItems<CrustaceanKey> points, CrustaceanMetrics used);
void crustacean_splits_drop_small_end(CrustaceanSplitting*, CrustaceanMetrics limit, double share);
CrustaceanMetrics crustacean_splits_used(const CrustaceanSplitting*);
void crustacean_splits_last(const CrustaceanSplitting*, CrustaceanCollector<CrustaceanKey>);
void crustacean_splits_points(const CrustaceanSplitting*, CrustaceanCollector<CrustaceanKey>);
void crustacean_splits_join(CrustaceanKey begin,
                            CrustaceanKey end,
                            CrustaceanItems<CrustaceanChunk> chunks,
                            CrustaceanCollector<CrustaceanKey>);
int32_t crustacean_measure_trouble(int32_t code);
CrustaceanExclusionCheck crustacean_exclusion_check(CrustaceanItems<int32_t> coordinators);
}

class CrustaceanSplitRules {
public:
	CrustaceanSplitRules() = default;
	CrustaceanSplitRules(const KeyRef& last, const StorageMetrics& used);
	explicit CrustaceanSplitRules(const KeyRef& begin);

	void take(const SplitMetricsReply& reply);
	void dropSmallEnd(const StorageMetrics& limit, double share);
	StorageMetrics used() const;
	Key last() const;
	Standalone<VectorRef<KeyRef>> points() const;

private:
	struct Close {
		void operator()(CrustaceanSplitting* splits) const { crustacean_splits_close(splits); }
	};
	std::unique_ptr<CrustaceanSplitting, Close> splits;
};

Standalone<VectorRef<KeyRef>> crustaceanJoinSplits(const KeyRangeRef& keys,
                                                   const std::vector<KeyRef>& begins,
                                                   const std::vector<VectorRef<KeyRef>>& points);
