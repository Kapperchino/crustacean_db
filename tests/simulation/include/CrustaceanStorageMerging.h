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

static uint32_t toTenure(ShardInfo const& shard) {
	return shard.notAssigned() ? 0 : shard.isReadable() ? 1 : 2;
}

template <class ToPlot, class Merge>
void mergeShards(StorageServer* data, KeyRangeRef keys, ToPlot toPlot, Merge merge) {
	auto near = data->shards.intersectingRanges(keys);
	auto all = data->shards.ranges();
	auto begin = near.begin();
	if (begin != all.begin()) {
		--begin;
	}
	auto end = near.end();
	if (end != all.end()) {
		++end;
	}
	std::vector<Reference<ShardInfo>> shards;
	std::vector<CrustaceanPlot> plots;
	for (auto shard = begin; shard != end; ++shard) {
		shards.push_back(shard->value());
		plots.push_back(toPlot(*shard->value()));
	}
	const auto receive = [&](size_t first, size_t last) { data->addShard(merge(&shards[first], &shards[last - 1])); };
	crustacean_storage_estates(
	    plots.data(),
	    plots.size(),
	    const_cast<void*>(static_cast<void const*>(&receive)),
	    [](void* context, size_t first, size_t last) {
		    (*static_cast<decltype(receive)*>(context))(first, last);
	    });
}

void coalesceShards(StorageServer* data, KeyRangeRef keys) {
	mergeShards(
	    data,
	    keys,
	    [](ShardInfo const& shard) { return CrustaceanPlot{ toTenure(shard), 0, 0 }; },
	    [data](Reference<ShardInfo> const* first, Reference<ShardInfo> const* last) {
		    const KeyRangeRef range((*first)->keys.begin, (*last)->keys.end);
		    return (*first)->isReadable() ? ShardInfo::newReadWrite(range, data) : ShardInfo::newNotAssigned(range);
	    });
}

void coalescePhysicalShards(StorageServer* data, KeyRangeRef keys) {
	mergeShards(
	    data,
	    keys,
	    [](ShardInfo const& shard) {
		    return CrustaceanPlot{ shard.version == invalidVersion ? 2 : toTenure(shard),
			                       shard.shardId,
			                       shard.desiredShardId };
	    },
	    [data](Reference<ShardInfo> const* first, Reference<ShardInfo> const* last) {
		    ShardInfo* merged = data->shards.rangeContaining((*first)->keys.begin).value().extractPtr();
		    for (auto next = first + 1; next <= last; ++next) {
			    ASSERT(merged->mergeWith(next->getPtr()));
		    }
		    return merged;
	    });
}
