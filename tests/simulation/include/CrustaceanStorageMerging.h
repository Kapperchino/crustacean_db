#pragma once
#include "CrustaceanMerging.h"

static uint32_t toTenure(ShardInfo const& shard) {
	return shard.notAssigned() ? 0 : shard.isReadable() ? 1 : 2;
}

void coalesceShards(StorageServer* data, KeyRangeRef keys) {
	mergeRanges(
	    data->shards,
	    keys,
	    [](ShardInfo const& shard) { return CrustaceanPlot{ toTenure(shard), 0, 0 }; },
	    [data](Reference<ShardInfo> const* first, Reference<ShardInfo> const* last) {
		    const KeyRangeRef range((*first)->keys.begin, (*last)->keys.end);
		    data->addShard((*first)->isReadable() ? ShardInfo::newReadWrite(range, data)
		                                      : ShardInfo::newNotAssigned(range));
	    });
}

void coalescePhysicalShards(StorageServer* data, KeyRangeRef keys) {
	mergeRanges(
	    data->shards,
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
		    data->addShard(merged);
	    });
}
