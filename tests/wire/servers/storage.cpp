#include "fdbclient/Audit.h"
#include "fdbclient/GrvProxyInterface.h"
#include "fdbclient/StorageCheckpoint.h"
#include "fdbclient/StorageServerInterface.h"

#include "../harness.h"
#include "areas.h"
#include "values.h"

namespace {

void endpoints() {
	StorageServerInterface server(uid(1));
	open(server.getValue, 2);
	server = reload(server);
	answer("storage_endpoints",
	       std::vector<Endpoint>{ server.getKey.getEndpoint(),
	                              server.getKeyValues.getEndpoint(),
	                              server.getShardState.getEndpoint(),
	                              server.waitMetrics.getEndpoint(),
	                              server.splitMetrics.getEndpoint(),
	                              server.getStorageMetrics.getEndpoint(),
	                              server.waitFailure.getEndpoint(),
	                              server.getQueuingMetrics.getEndpoint(),
	                              server.getKeyValueStoreType.getEndpoint(),
	                              server.watchValue.getEndpoint(),
	                              server.getReadHotRanges.getEndpoint(),
	                              server.getRangeSplitPoints.getEndpoint(),
	                              server.getKeyValuesStream.getEndpoint(),
	                              server.getMappedKeyValues.getEndpoint(),
	                              server.changeFeedStream.getEndpoint(),
	                              server.overlappingChangeFeeds.getEndpoint(),
	                              server.changeFeedPop.getEndpoint(),
	                              server.changeFeedVersionUpdate.getEndpoint(),
	                              server.checkpoint.getEndpoint(),
	                              server.fetchCheckpoint.getEndpoint(),
	                              server.fetchCheckpointKeyValues.getEndpoint(),
	                              server.updateCommitCostRequest.getEndpoint(),
	                              server.auditStorage.getEndpoint(),
	                              server.getHotShards.getEndpoint(),
	                              server.getCheckSum.getEndpoint() });

	GrvProxyInterface grv;
	open(grv.getConsistentReadVersion, 3);
	grv = reload(grv);
	answer("grv_proxy_endpoints",
	       std::vector<Endpoint>{ grv.waitFailure.getEndpoint(),
	                              grv.getHealthMetrics.getEndpoint(),
	                              grv.refreshGlobalConfig.getEndpoint() });

	CommitProxyInterface commit;
	open(commit.commit, 4);
	commit = reload(commit);
	answer("commit_proxy_endpoints",
	       std::vector<Endpoint>{ commit.getConsistentReadVersion.getEndpoint(),
	                              commit.getKeyServersLocations.getEndpoint(),
	                              commit.getStorageServerRejoinInfo.getEndpoint(),
	                              commit.waitFailure.getEndpoint(),
	                              commit.txnState.getEndpoint(),
	                              commit.getHealthMetrics.getEndpoint(),
	                              commit.proxySnapReq.getEndpoint(),
	                              commit.exclusionSafetyCheckReq.getEndpoint(),
	                              commit.getDDMetrics.getEndpoint(),
	                              commit.expireIdempotencyId.getEndpoint(),
	                              commit.getTenantId.getEndpoint(),
	                              commit.getBlobGranuleLocations.getEndpoint() });
}

void state() {
	UpdateCommitCostRequest cost;
	cost.ratekeeperID = uid(5);
	cost.postTime = 6.5;
	cost.elapsed = 7.5;
	cost.busiestTag = "busiest"_sr;
	cost.opsSum = 8;
	cost.costSum = 9;
	cost.totalWriteCosts = 10;
	cost.reported = true;
	visit("update_commit_cost", awaiting(cost, 11));

	visit("get_shard_state", awaiting(GetShardStateRequest(range(0), GetShardStateRequest::READABLE, true), 12));
	each_answer("shard_state", [](int size) {
		GetShardStateReply reply(13, 14);
		reply.shards = many(size, [](int index) {
			return StorageServerShard(range(index),
			                          15 + index,
			                          16 + index,
			                          17 + index,
			                          StorageServerShard::ShardState(3 + index),
			                          maybe(index, uid(18 + index)));
		});
		return reply;
	});

	visit("get_queuing_metrics", awaiting(StorageQueuingMetricsRequest(), 21));
	each_answer("queuing_metrics", [](int size) {
		StorageQueuingMetricsReply reply;
		reply.localTime = 22.5;
		reply.instanceID = 23;
		reply.bytesDurable = 24;
		reply.bytesInput = 25;
		reply.storageBytes = StorageBytes(26, 27, 28, 29);
		reply.version = 30;
		reply.durableVersion = 31;
		reply.cpuUsage = 32.5;
		reply.diskUsage = 33.5;
		reply.localRateLimit = 34.5;
		reply.busiestTags = many(size, [](int index) {
			return StorageQueuingMetricsReply::TagInfo(numbered("tag", index), 35.5 + index, 36.5 + index);
		});
		return reply;
	});

	visit("get_hot_shards", awaiting(GetHotShardsRequest(), 37));
	each_answer("hot_shards", [](int size) {
		GetHotShardsReply reply;
		reply.hotShards = many(size, range);
		return reply;
	});

	each("get_check_sum", [](int size) {
		GetStorageCheckSumRequest request;
		request.ranges = many(size, [](int index) {
			return std::pair<KeyRange, Optional<Version>>(range(index), maybe(index, Version(38 + index)));
		});
		request.actionId = maybe(size, uid(39));
		request.checkSumMethod = 40;
		return awaiting(request, 41);
	});
	each_answer("check_sum", [](int size) {
		GetStorageCheckSumReply reply;
		reply.checkSums =
		    many(size, [](int index) { return CheckSumMetaData(range(index), 42 + index, numbered("sum", index)); });
		reply.checkSumMethod = 43;
		return reply;
	});

	each("get_rejoin_info",
	     [](int size) { return awaiting(GetStorageServerRejoinInfoRequest(uid(44), maybe(size, Value("dc"_sr))), 45); });
	each_answer("rejoin_info", [](int size) {
		GetStorageServerRejoinInfoReply reply;
		reply.version = 46;
		reply.tag = Tag(1, 547);
		reply.newTag = maybe(size, Tag(2, 548));
		reply.newLocality = true;
		reply.history =
		    many(size, [](int index) { return std::pair<Version, Tag>(49 + index, Tag(index - 5, 550 + index)); });
		reply.encryptMode = EncryptionAtRestMode::CLUSTER_AWARE;
		return reply;
	});
	visit("get_store_type", reply<KeyValueStoreType>(51));
	answer("store_type", KeyValueStoreType(KeyValueStoreType::SSD_SHARDED_ROCKSDB));
}

void audits() {
	AuditStorageState state;
	state.id = uid(52);
	state.ddId = uid(53);
	state.auditServerId = uid(54);
	state.range = range(0);
	state.setType(AuditType::ValidateStorageServerShard);
	state.setPhase(AuditPhase::Failed);
	state.engineType = KeyValueStoreType::SSD_REDWOOD_V1;
	state.error = "inconsistent";
	answer("audited", state);
	each("audit", [](int size) {
		AuditStorageRequest request(uid(55), range(1), AuditType::ValidateReplica);
		request.ddId = uid(56);
		request.targetServers = many(size, [](int index) { return uid(57 + index); });
		return awaiting(request, 60);
	});
	TriggerAuditRequest trigger(AuditType::ValidateHA, range(0), KeyValueStoreType::MEMORY);
	trigger.id = uid(61);
	trigger.cancel = true;
	visit("trigger_audit", awaiting(trigger, 62));
	answer("audit_triggered", uid(63));
}

CheckpointMetaData checkpoint(int size) {
	CheckpointMetaData checkpoint;
	checkpoint.version = 64;
	checkpoint.ranges = many(size, range);
	checkpoint.setFormat(RocksDB);
	checkpoint.src = many(size, [](int index) { return uid(65 + index); });
	checkpoint.checkpointID = uid(68);
	checkpoint.setState(CheckpointMetaData::Deleting);
	checkpoint.bytesSampleFile = maybe(size, std::string("sample.sst"));
	checkpoint.serializedCheckpoint = "serialized"_sr;
	checkpoint.actionId = maybe(size, uid(69));
	checkpoint.dir = "/checkpoints/one";
	return checkpoint;
}

void checkpoints() {
	each_answer("checkpoint", checkpoint);
	each("get_checkpoint", [](int size) {
		GetCheckpointRequest request;
		request.version = 70;
		request.ranges = many(size, range);
		request.format = DataMoveRocksCF;
		request.actionId = maybe(size, uid(71));
		return awaiting(request, 72);
	});
	FetchCheckpointRequest fetch;
	fetch.checkpointID = uid(73);
	fetch.token = "token"_sr;
	visit("fetch_checkpoint", awaiting(fetch, 74));
	each_answer("checkpoint_part", [](int size) {
		FetchCheckpointReply reply;
		reply.acknowledgeToken = maybe(size, uid(75));
		reply.sequence = 76;
		reply.token = "token"_sr;
		reply.data = "data"_sr;
		return reply;
	});
	FetchCheckpointKeyValuesRequest rows;
	rows.checkpointID = uid(77);
	rows.range = range(1);
	visit("fetch_checkpoint_rows", awaiting(rows, 78));
	each_answer("checkpoint_rows", [](int size) {
		FetchCheckpointKeyValuesStreamReply reply;
		reply.acknowledgeToken = maybe(size, uid(79));
		reply.sequence = 80;
		reply.data = ::rows(reply.arena, size);
		return reply;
	});
}

void feeds() {
	each_answer("feed", [](int size) {
		ChangeFeedStreamReply reply;
		reply.acknowledgeToken = maybe(size, uid(81));
		reply.sequence = 82;
		reply.mutations = packed<MutationsAndVersionRef>(reply.arena, size, [&](int index) {
			return MutationsAndVersionRef(mutations(reply.arena, index), 83 + index, 84 + index);
		});
		reply.atLatestVersion = true;
		reply.minStreamVersion = 85;
		reply.popVersion = 86;
		return reply;
	});
	each("get_feed", [](int size) {
		ChangeFeedStreamRequest request;
		request.spanContext = span();
		request.rangeID = "feed"_sr;
		request.begin = 87;
		request.end = 88;
		request.range = range(0);
		request.replyBufferSize = 89;
		request.canReadPopped = false;
		request.id = uid(90);
		request.options = maybe(size, options());
		request.encrypted = true;
		return awaiting(request, 91);
	});
	visit("pop_feed", awaiting(ChangeFeedPopRequest("feed"_sr, 92, range(0)), 93));
	each_answer("overlapping_feeds", [](int size) {
		OverlappingChangeFeedsReply reply;
		reply.feeds = packed<OverlappingChangeFeedEntry>(reply.arena, size, [](int index) {
			return OverlappingChangeFeedEntry(numbered("feed", index), range(index), 94 + index, 95 + index, 96 + index);
		});
		reply.feedMetadataVersion = 97;
		return reply;
	});
	OverlappingChangeFeedsRequest overlapping(range(1));
	overlapping.minVersion = 98;
	visit("get_overlapping_feeds", awaiting(overlapping, 99));
	answer("feed_version_updated", ChangeFeedVersionUpdateReply(100));
	visit("update_feed_version", awaiting(ChangeFeedVersionUpdateRequest(101), 102));
}

}

void storage() {
	endpoints();
	state();
	audits();
	checkpoints();
	feeds();
}
