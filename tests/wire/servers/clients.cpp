#include "fdbclient/ClusterInterface.h"
#include "fdbclient/CommitProxyInterface.h"
#include "fdbclient/CoordinationInterface.h"
#include "fdbclient/GlobalConfig.h"
#include "fdbclient/StorageServerInterface.h"

#include "../harness.h"
#include "areas.h"
#include "values.h"

namespace {

Optional<TagSet> transactionTags(int size) {
	TagSet tags;
	for (int index = 0; index < size; ++index) {
		tags.addTag(numbered("tag", index));
	}
	return maybe(size, tags);
}

Optional<ReadOptions> readOptions(int size) {
	ReadOptions options;
	options.type = ReadType::EAGER;
	options.cacheResult = false;
	options.lockAware = size == 1;
	options.debugID = maybe(size - 1, uid(100));
	options.consistencyCheckStartVersion = maybe(size - 1, Version(101));
	return maybe(size, options);
}

StorageServerInterface storage(int index) {
	StorageServerInterface server(uid(110 + index));
	server.locality = locality(index);
	server.getValue = PublicRequestStream<GetValueRequest>(endpoint(120 + index));
	server.tssPairID = maybe(index, uid(130 + index));
	if (index == 1) {
		server.startAcceptingRequests();
	}
	return server;
}

void opening() {
	each_answer("client_workers", [](int size) {
		return many(size, [](int index) {
			ClientWorkerInterface worker;
			open(worker.reboot, 1 + index);
			open(worker.profiler, 4 + index);
			open(worker.setFailureInjection, 7 + index);
			return worker;
		});
	});
	each("open_database", [](int size) {
		OpenDatabaseCoordRequest open;
		open.traceLogGroup = "group"_sr;
		open.issues = packed<StringRef>(size, [](int index) { return numbered("issue", index); });
		open.supportedVersions = packed<ClientVersionRef>(size, [](int index) {
			return ClientVersionRef(numbered("7.3.", index), numbered("source", index), numbered("protocol", index));
		});
		open.knownClientInfoID = uid(10);
		open.clusterKey = "test:test"_sr;
		open.hostnames = many(size, [](int index) {
			return Hostname("host" + std::to_string(index), std::to_string(4500 + index), index == 1);
		});
		open.coordinators = many(size, address);
		open.internal = size == 1;
		return awaiting(open, 11);
	});
	each_answer("global_config", [](int size) {
		Arena arena;
		RangeResultRef result(rows(arena, size), size == 1, maybe(size, KeyRef("through"_sr)));
		result.readToBegin = size == 3;
		result.readThroughEnd = size == 0;
		return GlobalConfigRefreshReply(arena, 12, result);
	});
}

void committing() {
	each("get_read_version", [](int size) {
		TransactionTagMap<uint32_t> tags;
		for (int index = 0; index < size; ++index) {
			tags[numbered("tag", index)] = 13 + index;
		}
		return awaiting(
		    GetReadVersionRequest(span(),
		                          16,
		                          TransactionPriority::BATCH,
		                          17,
		                          GetReadVersionRequest::PRIORITY_BATCH | 1,
		                          tags,
		                          maybe(size, uid(18))),
		    19);
	});
	each_answer("read_version", [](int size) {
		GetReadVersionReply reply;
		reply.processBusyTime = 20;
		reply.version = 21;
		reply.locked = size == 1;
		reply.metadataVersion = maybe(size, Value("metadata"_sr));
		reply.midShardSize = 22;
		reply.rkDefaultThrottled = size == 1;
		reply.rkBatchThrottled = size != 1;
		for (int index = 0; index < size; ++index) {
			reply.tagThrottleInfo[numbered("tag", index)] = ClientTagThrottleLimits(23.5 + index, now() + 32 + index);
		}
		reply.proxyTagThrottledDuration = 24.5;
		reply.proxyId = uid(25);
		if (size > 0) {
			reply.ssVersionVectorDelta.setVersion(Tag(0, 326), 27);
		}
		return reply;
	});
	each("get_locations", [](int size) {
		Arena arena;
		return awaiting(GetKeyServerLocationsRequest(
		                    span(), tenant(), "begin"_sr, maybe(size, KeyRef("end"_sr)), 28, size == 1, 29, arena),
		                30);
	});
	each_answer("locations", [](int size) {
		GetKeyServerLocationsReply reply;
		reply.results = many(size, [](int index) {
			return std::pair<KeyRangeRef, std::vector<StorageServerInterface>>(range(index), many(index, storage));
		});
		reply.resultsTssMapping = many(size, [](int index) {
			return std::pair<UID, StorageServerInterface>(uid(31 + index), storage(index));
		});
		reply.resultsTagMapping =
		    many(size, [](int index) { return std::pair<UID, Tag>(uid(34 + index), Tag(index - 5, 337 + index)); });
		return reply;
	});
	each("commit", [](int size) {
		CommitTransactionRequest commit(span());
		Arena& arena = commit.arena;
		commit.transaction.read_conflict_ranges = packed<KeyRangeRef>(arena, size, range);
		commit.transaction.write_conflict_ranges = packed<KeyRangeRef>(arena, size, range);
		commit.transaction.mutations = mutations(arena, size);
		commit.transaction.read_snapshot = 40;
		commit.transaction.report_conflicting_keys = size == 1;
		commit.transaction.lock_aware = size != 1;
		commit.transaction.spanContext = maybe(size, span());
		commit.transaction.tenantIds =
		    maybe(size, packed<int64_t>(arena, size - 1, [](int index) { return int64_t(41 + index); }));
		commit.flags = 44;
		commit.debugID = maybe(size, uid(45));
		ClientTrCommitCostEstimation cost;
		cost.opsCount = 46;
		cost.writeCosts = 47;
		cost.expensiveCostEstCount = 48;
		for (int index = 0; index < size - 1; ++index) {
			cost.clearIdxCosts.push_back({ 49 + index, 51 + index });
		}
		commit.commitCostEstimation = maybe(size, cost);
		commit.tagSet = transactionTags(size);
		commit.tenantInfo = tenant();
		return awaiting(commit, 53);
	});
	each_answer("committed", [](int size) {
		return CommitID(54,
		                555,
		                maybe(size, Value("metadata"_sr)),
		                maybe(size, packed<int>(size - 1, [](int index) { return 56 + index; })));
	});
	each("take_snapshot", [](int size) {
		ProxySnapRequest request("payload"_sr, uid(58), Optional<UID>());
		request.debugID = maybe(size, uid(59));
		return awaiting(request, 60);
	});
	each("get_exclusion_safety",
	     [](int size) { return awaiting(ExclusionSafetyCheckRequest(many(size, sample::exclusion)), 61); });
	each_answer("shard_metrics", [](int size) {
		GetDDMetricsReply reply;
		reply.storageMetricsList = packed<DDMetricsRef>(
		    size, [](int index) { return DDMetricsRef(62 + index, 65 + index, numbered("begin", index)); });
		return reply;
	});
}

KeySelectorRef selector(int index) {
	return KeySelectorRef(numbered("selector", index), index == 1, index - 1);
}

void reading() {
	each("get_value", [](int size) {
		return awaiting(GetValueRequest(span(),
		                                tenant(),
		                                "key"_sr,
		                                68,
		                                transactionTags(size),
		                                readOptions(size),
		                                VersionVector(69)),
		                70);
	});
	each("get_key", [](int size) {
		return awaiting(GetKeyRequest(span(),
		                              tenant(),
		                              selector(size),
		                              71,
		                              transactionTags(size),
		                              readOptions(size),
		                              VersionVector(72)),
		                73);
	});
	each_answer("key", [](int size) {
		GetKeyReply reply(selector(size), size == 1);
		reply.penalty = 74.5;
		reply.error = maybe(size, Error(wrong_shard_server()));
		return reply;
	});
	each("get_range", [](int size) {
		GetKeyValuesRequest request;
		request.spanContext = span();
		request.tenantInfo = tenant();
		request.begin = selector(0);
		request.end = selector(1);
		request.version = 75;
		request.limit = 76;
		request.limitBytes = 77;
		request.tags = transactionTags(size);
		request.options = readOptions(size);
		return awaiting(request, 78);
	});
	each_answer("range", [](int size) {
		GetKeyValuesReply reply;
		reply.penalty = 79.5;
		reply.error = maybe(size, Error(transaction_too_old()));
		reply.data = VectorRef<KeyValueRef, VecSerStrategy::String>(rows(reply.arena, size));
		reply.version = 80;
		reply.more = size == 1;
		reply.cached = size != 1;
		return reply;
	});
	each("get_stream", [](int size) {
		GetKeyValuesStreamRequest request;
		request.spanContext = span();
		request.tenantInfo = tenant();
		request.begin = selector(0);
		request.end = selector(1);
		request.version = 81;
		request.limit = 82;
		request.limitBytes = 83;
		request.tags = transactionTags(size);
		request.options = readOptions(size);
		return awaiting(request, 84);
	});
	each_answer("stream", [](int size) {
		GetKeyValuesStreamReply reply;
		reply.acknowledgeToken = maybe(size, uid(85));
		reply.sequence = 86;
		reply.data = VectorRef<KeyValueRef, VecSerStrategy::String>(rows(reply.arena, size));
		reply.version = 87;
		reply.more = size == 1;
		reply.cached = size != 1;
		return reply;
	});
	each("get_mapped", [](int size) {
		GetMappedKeyValuesRequest request;
		request.spanContext = span();
		request.tenantInfo = tenant();
		request.begin = selector(0);
		request.end = selector(1);
		request.mapper = "mapper"_sr;
		request.version = 88;
		request.limit = 89;
		request.limitBytes = 90;
		request.tags = transactionTags(size);
		request.options = readOptions(size);
		return awaiting(request, 91);
	});
	each_answer("mapped", [](int size) {
		GetMappedKeyValuesReply reply;
		reply.penalty = 92.5;
		reply.error = maybe(size, Error(wrong_shard_server()));
		reply.version = 93;
		reply.more = size == 1;
		reply.cached = size != 1;
		for (int index = 0; index < size; ++index) {
			MappedKeyValueRef row;
			row.key = numbered("index", index);
			row.value = numbered("entry", index);
			if (index == 1) {
				GetRangeReqAndResultRef many;
				many.begin = selector(0);
				many.end = selector(1);
				many.result = RangeResultRef(rows(reply.arena, 2), true, Optional<KeyRef>("through"_sr));
				row.reqAndResult = many;
			} else {
				GetValueReqAndResultRef one;
				one.key = numbered("record", index);
				one.result = maybe(index, ValueRef("value"_sr));
				row.reqAndResult = one;
			}
			reply.data.push_back_deep(reply.arena, row);
		}
		return reply;
	});
	each("watch", [](int size) {
		return awaiting(WatchValueRequest(span(),
		                                  tenant(),
		                                  "key"_sr,
		                                  maybe(size, Value("value"_sr)),
		                                  94,
		                                  transactionTags(size),
		                                  maybe(size, uid(95))),
		                96);
	});
}

StorageMetrics metrics(int64_t base) {
	StorageMetrics metrics;
	metrics.bytes = base;
	metrics.bytesWrittenPerKSecond = base + 1;
	metrics.iosPerKSecond = base + 2;
	metrics.bytesReadPerKSecond = base + 3;
	metrics.opsReadPerKSecond = base + 4;
	return metrics;
}

void measuring() {
	each("split_metrics", [](int size) {
		return awaiting(
		    SplitMetricsRequest(range(0), metrics(200), metrics(210), metrics(220), size == 1, maybe(size, 97)), 98);
	});
	each_answer("splits", [](int size) {
		SplitMetricsReply reply;
		reply.splits = packed<KeyRef>(size, [](int index) { return numbered("split", index); });
		reply.used = metrics(230);
		reply.more = size == 1;
		return reply;
	});
	each_answer("split_points", [](int size) {
		SplitRangeReply reply;
		reply.splitPoints = packed<KeyRef>(size, [](int index) { return numbered("point", index); });
		return reply;
	});
	each_answer("hot_ranges", [](int size) {
		ReadHotSubRangeReply reply;
		reply.readHotRanges = packed<ReadHotRangeWithMetrics>(size, [](int index) {
			return ReadHotRangeWithMetrics(range(index), int64_t(4), 8.0 + 4 * index, 16.0);
		});
		return reply;
	});
}

}

void clients() {
	opening();
	committing();
	reading();
	measuring();
}
