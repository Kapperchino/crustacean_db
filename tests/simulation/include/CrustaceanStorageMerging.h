#pragma once

void coalesceShards(StorageServer* data, KeyRangeRef keys) {
	data->shards.merge(keys, data->shardAware, false);
}

void coalescePhysicalShards(StorageServer* data, KeyRangeRef keys) {
	data->shards.merge(keys, data->shardAware, true);
}
