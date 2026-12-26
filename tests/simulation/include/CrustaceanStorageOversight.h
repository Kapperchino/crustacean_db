#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanMetadata.h"

enum class CrustaceanStanding : uint32_t { Unassigned, Pending, Satisfied };

class CrustaceanShardInquiry : NonCopyable {
public:
	CrustaceanShardInquiry(StorageServer* data, GetShardStateRequest const& request) : data(data), request(request) {}

	bool forReading() const { return request.mode == GetShardStateRequest::READABLE; }
	CrustaceanStanding standing(ShardInfo const& shard) const {
		if (!shard.assigned()) {
			return CrustaceanStanding::Unassigned;
		}
		const bool satisfied = forReading() ? shard.isReadable() : shard.isFetched();
		return satisfied ? CrustaceanStanding::Satisfied : CrustaceanStanding::Pending;
	}
	Future<Void> improved(ShardInfo const& shard) const {
		ASSERT(shard.adding || shard.moveInShard);
		if (shard.adding) {
			return forReading() ? shard.adding->readWrite.getFuture() : shard.adding->fetchComplete.getFuture();
		}
		return forReading() ? shard.moveInShard->readWrite.getFuture() : shard.moveInShard->fetchComplete.getFuture();
	}

	StorageServer* const data;
	GetShardStateRequest request;
	std::vector<Future<Void>> changes;
};

class CrustaceanFetchRecords : NonCopyable {
public:
	explicit CrustaceanFetchRecords(StorageServer* data) : data(data) {}

	StorageServer* const data;
	KeyRange longest;
};

struct CrustaceanFetchTuning {
	double interval;
	double tooLong;
};
struct CrustaceanFetches {
	int32_t running;
	double longest;
	CrustaceanSpan range;
};
struct CrustaceanHeldShard {
	CrustaceanSpan range;
	CrustaceanKey shard;
};

inline CrustaceanSpan toHeldSpan(KeyRangeRef const& range) {
	return { toCrustacean(range.begin), toCrustacean(range.end) };
}

extern "C" {
void crustacean_shard_inquiry_drop(CrustaceanShardInquiry* self) {
	delete self;
}
void crustacean_shard_inquiry_standings(CrustaceanShardInquiry* self, CrustaceanCollector<CrustaceanStanding> found) {
	for (auto shard : self->data->shards.intersectingRanges(self->request.keys)) {
		found(self->standing(*shard.value()));
	}
}
void crustacean_shard_inquiry_await_shard(CrustaceanShardInquiry* self, size_t index) {
	auto shard = self->data->shards.intersectingRanges(self->request.keys).begin();
	std::advance(shard, index);
	self->changes.push_back(self->improved(*shard.value()));
}
void crustacean_shard_inquiry_await_assignment(CrustaceanShardInquiry* self) {
	self->changes.push_back(delay(SERVER_KNOBS->SHARD_READY_DELAY));
}
CrustaceanOperation* crustacean_shard_inquiry_settled(CrustaceanShardInquiry* self) {
	return awaited(waitForAll(std::exchange(self->changes, {})));
}
void crustacean_shard_inquiry_answer(CrustaceanShardInquiry* self) {
	GetShardStateReply reply(self->data->version.get(), self->data->durableVersion.get());
	if (self->request.includePhysicalShard) {
		reply.shards = self->data->getStorageServerShards(self->request.keys);
	}
	self->request.reply.send(reply);
}
void crustacean_shard_inquiry_expire(CrustaceanShardInquiry* self) {
	self->data->sendErrorWithPenalty(self->request.reply, timed_out(), self->data->getPenalty());
}
uint64_t crustacean_shard_inquiry_run(CrustaceanShardInquiry*, const uint64_t server[2], CrustaceanCompletion);

void crustacean_fetch_records_drop(CrustaceanFetchRecords* self) {
	delete self;
}
CrustaceanFetchTuning crustacean_fetch_records_tuning(CrustaceanFetchRecords*) {
	return { SERVER_KNOBS->DD_METRICS_REPORT_INTERVAL, SERVER_KNOBS->FETCH_KEYS_TOO_LONG_TIME_CRITERIA };
}
int32_t crustacean_fetch_records_running(CrustaceanFetchRecords* self) {
	return self->data->currentRunningFetchKeys.numRunning();
}
CrustaceanFetches crustacean_fetch_records_fetches(CrustaceanFetchRecords* self) {
	auto [seconds, range] = self->data->currentRunningFetchKeys.longestTime();
	self->longest = range;
	return { self->data->currentRunningFetchKeys.numRunning(), seconds, toHeldSpan(self->longest) };
}
uint64_t crustacean_fetch_records_run(CrustaceanFetchRecords*, const uint64_t server[2], CrustaceanCompletion);

double crustacean_sharded_engine_interval(StorageServer*) {
	return SERVER_KNOBS->STORAGE_SHARD_CONSISTENCY_CHECK_INTERVAL;
}
int32_t crustacean_sharded_engine_is_changing(StorageServer* data) {
	return !data->pendingAddRanges.empty() || !data->pendingRemoveRanges.empty();
}
void crustacean_sharded_engine_assigned(StorageServer* data, CrustaceanCollector<CrustaceanHeldShard> found) {
	for (auto shard : data->shards.ranges()) {
		const std::string id =
		    shard.value() && shard.value()->assigned() ? format("%016llx", shard.value()->shardId) : std::string();
		found({ toHeldSpan(shard.range()), toCrustacean(StringRef(id)) });
	}
}
void crustacean_sharded_engine_stored(StorageServer* data, CrustaceanCollector<CrustaceanHeldShard> found) {
	auto stored = data->storage.getExistingRanges();
	for (auto shard : stored.ranges()) {
		const std::string id = shard.value();
		found({ toHeldSpan(shard.range()), toCrustacean(StringRef(id)) });
	}
}
uint64_t crustacean_sharded_engine_run(StorageServer*, const uint64_t server[2], CrustaceanCompletion);
}

Future<Void> getShardStateQ(StorageServer* data, GetShardStateRequest const& req) {
	ASSERT(req.mode != GetShardStateRequest::NO_WAIT);
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_shard_inquiry_run(new CrustaceanShardInquiry(data, req), server, completion);
	});
}
Future<Void> reportStorageServerState(StorageServer* const& data) {
	if (!SERVER_KNOBS->REPORT_DD_METRICS) {
		return Void();
	}
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_fetch_records_run(new CrustaceanFetchRecords(data), server, completion);
	});
}
Future<Void> storageEngineConsistencyCheck(StorageServer* const& data) {
	if (SERVER_KNOBS->STORAGE_SHARD_CONSISTENCY_CHECK_INTERVAL <= 0.0 ||
	    data->storage.getKeyValueStoreType() != KeyValueStoreType::SSD_SHARDED_ROCKSDB) {
		return Void();
	}
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_sharded_engine_run(data, server, completion); });
}
