#pragma once

struct CrustaceanPlot {
	uint32_t tenure;
	uint64_t shard;
	uint64_t desired;
};

extern "C" void crustacean_storage_estates(CrustaceanPlot const* plots,
                                           size_t count,
                                           void* context,
                                           void (*receive)(void*, size_t, size_t));

template <class Value, class ToPlot, class Merge>
void mergeRanges(KeyRangeMap<Reference<Value>>& ranges, KeyRangeRef keys, ToPlot toPlot, Merge merge) {
	auto near = ranges.intersectingRanges(keys);
	auto all = ranges.ranges();
	auto begin = near.begin();
	if (begin != all.begin()) {
		--begin;
	}
	auto end = near.end();
	if (end != all.end()) {
		++end;
	}
	std::vector<Reference<Value>> values;
	std::vector<CrustaceanPlot> plots;
	for (auto range = begin; range != end; ++range) {
		values.push_back(range->value());
		plots.push_back(toPlot(*range->value()));
	}
	const auto receive = [&](size_t first, size_t last) { merge(&values[first], &values[last - 1]); };
	crustacean_storage_estates(
	    plots.data(),
	    plots.size(),
	    const_cast<void*>(static_cast<void const*>(&receive)),
	    [](void* context, size_t first, size_t last) {
		    (*static_cast<decltype(receive)*>(context))(first, last);
	    });
}
