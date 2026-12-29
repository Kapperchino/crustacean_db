#pragma once
#include "CrustaceanFlow.h"

class CrustaceanRangeReading : NonCopyable {
public:
	CrustaceanRangeReading(PromiseStream<RangeResult> results, Transaction* transaction, KeyRange keys)
	  : results(results), transaction(transaction), keys(keys), begin(firstGreaterOrEqual(this->keys.begin)),
	    end(firstGreaterOrEqual(this->keys.end)) {}

	PromiseStream<RangeResult> results;
	Transaction* const transaction;
	const KeyRange keys;
	KeySelectorRef begin;
	const KeySelectorRef end;
	RangeResult page;
};

class CrustaceanGranuleReading : NonCopyable {
public:
	CrustaceanGranuleReading(PromiseStream<RangeResult> results,
	                         Transaction* transaction,
	                         KeyRange keys,
	                         Version version,
	                         Reference<BlobConnectionProvider> connection)
	  : results(results), transaction(transaction), keys(keys), version(version), connection(connection) {}

	PromiseStream<RangeResult> results;
	Transaction* const transaction;
	const KeyRange keys;
	const Version version;
	const Reference<BlobConnectionProvider> connection;
	Standalone<VectorRef<BlobGranuleChunkRef>> chunks;
	RangeResult rows;
};

struct CrustaceanSlowFetch {
	int32_t phase;
	CrustaceanSpan range;
};

extern "C" {
void crustacean_range_reading_drop(CrustaceanRangeReading* self) {
	delete self;
}
int32_t crustacean_range_reading_streams(CrustaceanRangeReading*) {
	return SERVER_KNOBS->FETCH_USING_STREAMING;
}
CrustaceanOperation* crustacean_range_reading_stream(CrustaceanRangeReading* self) {
	return awaited(guarded([&]() -> Future<Void> {
		return self->transaction->getRangeStream(self->results, self->keys, GetRangeLimits(), Snapshot::True);
	}));
}
CrustaceanOperation* crustacean_range_reading_read(CrustaceanRangeReading* self) {
	return awaited(guarded([&]() -> Future<Void> {
		GetRangeLimits limits(GetRangeLimits::ROW_LIMIT_UNLIMITED, SERVER_KNOBS->FETCH_BLOCK_BYTES);
		limits.minRows = 0;
		return map(self->transaction->getRange(self->begin, self->end, limits, Snapshot::True),
		           [self](const RangeResult& page) {
			           self->page = page;
			           return Void();
		           });
	}));
}
int32_t crustacean_range_reading_send(CrustaceanRangeReading* self) {
	self->results.send(self->page);
	if (self->page.more) {
		self->begin = self->page.nextBeginKeySelector();
	}
	return self->page.more;
}
void crustacean_range_reading_finish(CrustaceanRangeReading* self) {
	self->results.sendError(end_of_stream());
}
void crustacean_range_reading_fail(CrustaceanRangeReading* self, CrustaceanOutcome fault) {
	self->results.sendError(toError(fault));
}
uint64_t crustacean_range_reading_run(CrustaceanRangeReading*, CrustaceanCompletion);

void crustacean_granule_reading_drop(CrustaceanGranuleReading* self) {
	delete self;
}
CrustaceanOperation* crustacean_granule_reading_list(CrustaceanGranuleReading* self) {
	return awaited(guarded([&]() -> Future<Void> {
		ASSERT(self->connection.isValid());
		return map(self->transaction->readBlobGranules(self->keys, 0, self->version),
		           [self](const Standalone<VectorRef<BlobGranuleChunkRef>>& chunks) {
			           TraceEvent(SevDebug, "ReadBlobGranules")
			               .detail("Keys", self->keys)
			               .detail("Chunks", chunks.size())
			               .detail("FetchVersion", self->version);
			           self->chunks = chunks;
			           return Void();
		           });
	}));
}
size_t crustacean_granule_reading_listed(CrustaceanGranuleReading* self) {
	return self->chunks.size();
}
CrustaceanOperation* crustacean_granule_reading_recover(CrustaceanGranuleReading* self, CrustaceanOutcome fault) {
	return awaited(guarded([&]() -> Future<Void> { return self->transaction->onError(toError(fault)); }));
}
int32_t crustacean_granule_reading_covers(CrustaceanGranuleReading* self) {
	return !self->chunks.empty() && isRangeFullyCovered(self->keys, self->chunks);
}
CrustaceanOperation* crustacean_granule_reading_read(CrustaceanGranuleReading* self, size_t granule) {
	return awaited(guarded([&]() -> Future<Void> {
		return map(readBlobGranule(self->chunks[granule], self->keys, 0, self->version, self->connection),
		           [self](const RangeResult& rows) {
			           self->rows = rows;
			           return Void();
		           });
	}));
}
CrustaceanOutcome crustacean_granule_reading_send(CrustaceanGranuleReading* self, size_t granule, int32_t isPart) {
	return attempted([&] {
		const KeyRangeRef range = self->chunks[granule].keyRange;
		TraceEvent(SevDebug, "ReadBlobData")
		    .detail("Rows", self->rows.size())
		    .detail("ChunkRange", range)
		    .detail("FetchVersion", self->version);
		ASSERT(!self->rows.more);
		self->rows.more = isPart != 0;
		if (isPart) {
			self->rows.readThrough = KeyRef(self->rows.arena(), range.end);
		}
		self->results.send(self->rows);
	});
}
void crustacean_granule_reading_finish(CrustaceanGranuleReading* self) {
	self->results.sendError(end_of_stream());
}
void crustacean_granule_reading_fail(CrustaceanGranuleReading* self, CrustaceanOutcome fault) {
	const Error error = toError(fault);
	TraceEvent(SevWarn, "ReadBlobDataFailure")
	    .suppressFor(5.0)
	    .detail("Keys", self->keys)
	    .detail("FetchVersion", self->version)
	    .detail("Error", error.what());
	self->transaction->reset();
	self->transaction->setVersion(self->version);
	self->results.sendError(error);
}
uint64_t crustacean_granule_reading_run(CrustaceanGranuleReading*, CrustaceanCompletion);

CrustaceanSlowFetch crustacean_slow_fetch_describe(AddingShard* shard) {
	return { int32_t(shard->phase), toSpan(shard->keys.begin, shard->keys.end) };
}
double crustacean_slow_fetch_too_long() {
	return SERVER_KNOBS->FETCH_KEYS_TOO_LONG_TIME_CRITERIA;
}
uint64_t crustacean_slow_fetch_run(AddingShard*, CrustaceanCompletion);
}

Future<Void> tryGetRange(PromiseStream<RangeResult> results, Transaction* transaction, KeyRange keys) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_range_reading_run(new CrustaceanRangeReading(results, transaction, keys), completion);
	});
}

Future<Void> tryGetRangeFromBlob(PromiseStream<RangeResult> results,
                                 Transaction* transaction,
                                 KeyRange keys,
                                 Version version,
                                 Reference<BlobConnectionProvider> connection) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_granule_reading_run(
		    new CrustaceanGranuleReading(results, transaction, keys, version, connection), completion);
	});
}

Future<Void> logFetchKeysWarning(AddingShard* shard) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_slow_fetch_run(shard, completion); });
}
