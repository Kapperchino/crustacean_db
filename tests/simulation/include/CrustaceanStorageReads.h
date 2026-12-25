#pragma once
#include "CrustaceanDatabase.h"
#include "CrustaceanFlow.h"
#include "CrustaceanWindow.h"

struct CrustaceanStorageRows {
	const KeyValueRef* first;
	size_t count;
};
struct CrustaceanStorageStored {
	CrustaceanStorageRows rows;
	int64_t logicalBytes;
	uint32_t more;
};
struct CrustaceanStorageSelector {
	CrustaceanKey key;
	int32_t offset;
	uint32_t afterKey;
};
struct CrustaceanStorageLimits {
	int32_t rows, bytes;
};
struct CrustaceanStorageSelected {
	CrustaceanStorageSelector begin, end;
	CrustaceanStorageLimits limits;
};
struct CrustaceanStorageClock {
	uint64_t server[2];
	int64_t newest, oldest;
	double patience;
	uint32_t behind;
};
struct CrustaceanStorageTuning {
	int64_t emptyReadBytes;
	uint32_t samplesReads;
	int32_t searchBytes, leastSearchBytes, pageBytes;
};
struct CrustaceanStorageWanted {
	int64_t committed, read;
};
enum class CrustaceanStoragePlace : uint32_t { ReadValue, ReadRange, ReadStream, ReadKey, ReadMapped, Gather, Locate, Wait };
enum class CrustaceanStorageSubject : uint32_t { User, System };
static_assert(sizeof(KeyValueRef) == 24 && alignof(KeyValueRef) == 4);

inline uint64_t encode(const PriorityMultiLock::Lock& permit) {
	return reinterpret_cast<uint64_t>(new PriorityMultiLock::Lock(permit));
}

inline CrustaceanStorageSelector toStorageSelector(KeySelectorRef const& selector) {
	return { toCrustacean(selector.getKey()), selector.offset, uint32_t(selector.orEqual) };
}
inline KeyRangeRef toStorageRange(CrustaceanSpan const& span) {
	return KeyRangeRef(toRef(span.begin), toRef(span.end));
}

inline Location toStorageLocation(CrustaceanStoragePlace place) {
	switch (place) {
	case CrustaceanStoragePlace::ReadValue:
		return "SS:getValue"_loc;
	case CrustaceanStoragePlace::ReadRange:
		return "SS:getKeyValues"_loc;
	case CrustaceanStoragePlace::ReadStream:
		return "SS:getKeyValuesStream"_loc;
	case CrustaceanStoragePlace::ReadKey:
		return "SS:getKey"_loc;
	case CrustaceanStoragePlace::ReadMapped:
		return "SS:getMappedKeyValues"_loc;
	case CrustaceanStoragePlace::Gather:
		return "SS:readRange"_loc;
	case CrustaceanStoragePlace::Locate:
		return "SS.findKey"_loc;
	case CrustaceanStoragePlace::Wait:
		return "SS:WaitForVersion"_loc;
	}
	UNREACHABLE();
}

class CrustaceanStorageTray : NonCopyable {
public:
	CrustaceanStorageTray(bool cached, int hiddenPrefix) : hiddenPrefix(hiddenPrefix) {
		reply.cached = cached;
		reply.data.invalidate();
	}

	void append(const KeyValueRef* first, size_t count) {
		if (hiddenPrefix) {
			for (const KeyValueRef& row : VectorRef<KeyValueRef>(const_cast<KeyValueRef*>(first), count)) {
				reply.data.push_back(reply.arena, visible(row));
			}
		} else {
			reply.data.append(reply.arena, first, count);
		}
	}
	void add(KeyValueRef const& row) { reply.data.push_back_deep(reply.arena, visible(row)); }

	GetKeyValuesReply reply;

private:
	KeyValueRef visible(KeyValueRef const& row) const { return KeyValueRef(row.key.substr(hiddenPrefix), row.value); }

	const int hiddenPrefix;
};

class CrustaceanStorageVisit : NonCopyable {
public:
	CrustaceanStorageVisit(StorageServer* data, SpanContext context, Optional<ReadOptions> const& options)
	  : data(data), context(context), options(options) {}
	virtual ~CrustaceanStorageVisit() {}

	virtual void take(CrustaceanStorageTray&, int64_t bytesLeft) { UNREACHABLE(); }
	virtual void take(KeyRef key, int offset) { UNREACHABLE(); }

	StorageServer* const data;
	const SpanContext context;
	const Optional<ReadOptions> options;
};

class CrustaceanStorageGathering final : public CrustaceanStorageVisit {
public:
	CrustaceanStorageGathering(StorageServer* data,
	                    SpanContext context,
	                    Optional<ReadOptions> const& options,
	                    GetKeyValuesReply* reply,
	                    int* bytesLeft)
	  : CrustaceanStorageVisit(data, context, options), reply(reply), bytesLeft(bytesLeft) {}

	void take(CrustaceanStorageTray& tray, int64_t left) override {
		*reply = std::move(tray.reply);
		*bytesLeft = left;
	}

private:
	GetKeyValuesReply* const reply;
	int* const bytesLeft;
};

class CrustaceanStorageLocating final : public CrustaceanStorageVisit {
public:
	CrustaceanStorageLocating(StorageServer* data,
	                   SpanContext context,
	                   Optional<ReadOptions> const& options,
	                   Key* found,
	                   int* offset)
	  : CrustaceanStorageVisit(data, context, options), found(found), offset(offset) {}

	void take(KeyRef key, int missing) override {
		*found = key;
		*offset = missing;
	}

private:
	Key* const found;
	int* const offset;
};

class CrustaceanStorageReadRequest : public CrustaceanStorageVisit {
public:
	using CrustaceanStorageVisit::CrustaceanStorageVisit;

	virtual CrustaceanStorageWanted wanted() = 0;
	virtual TenantInfo const& tenant() const = 0;
	virtual const char* debugging() const { return "TransactionDebug"; }
	virtual double askedAt() const = 0;
	virtual void count(CrustaceanStorageSubject) = 0;
	virtual void charge(int64_t bytes) = 0;
	virtual void leave(int64_t bytes, int64_t farthestOffset) = 0;
	virtual CrustaceanOutcome refuse(CrustaceanOutcome) = 0;
	virtual void admitEnds(KeyRef begin, KeyRef end) {}

	void enter(CrustaceanStorageSubject subject) {
		count(subject);
		++data->counters.allQueries;
		if (subject == CrustaceanStorageSubject::System) {
			++data->counters.systemKeyQueries;
		}
		data->maxQueryQueue =
		    std::max<int>(data->maxQueryQueue,
		                  data->counters.allQueries.getValue() - data->counters.finishedQueries.getValue());
	}
	void leftQueue() {
		queueWaitEnd = g_network->timer();
		data->counters.readQueueWaitSample.addMeasurement(queueWaitEnd - askedAt());
	}
	void gotVersion() { data->counters.readVersionWaitSample.addMeasurement(g_network->timer() - queueWaitEnd); }
	void mark(const char* stage) const {
		if (options.present() && options.get().debugID.present()) {
			g_traceBatch.addEvent(debugging(), options.get().debugID.get().first(), stage);
		}
	}

	KeyRange served;

private:
	double queueWaitEnd = 0;
};

template <class Request>
class CrustaceanStorageRead : public CrustaceanStorageReadRequest {
public:
	CrustaceanStorageRead(StorageServer* data, Request const& request)
	  : CrustaceanStorageReadRequest(data, request.spanContext, request.options), request(request) {}

	CrustaceanStorageWanted wanted() override {
		return { getLatestCommitVersion(request.ssLatestCommitVersions, data->tag), request.version };
	}
	TenantInfo const& tenant() const override { return request.tenantInfo; }
	double askedAt() const override { return request.requestTime(); }
	void charge(int64_t bytes) override { data->transactionTagCounter.addRequest(request.tags, bytes); }

	Request request;

protected:
	CrustaceanOutcome refuseWithPenalty(CrustaceanOutcome refusal) {
		const Error error = toError(refusal);
		if (!canReplyWith(error)) {
			return refusal;
		}
		data->sendErrorWithPenalty(request.reply, error, data->getPenalty());
		return { 0, CrustaceanState::Ready, 0, 0 };
	}
	void leaveAfter(LatencySample& sample, int64_t bytes, int64_t farthestOffset) {
		++data->counters.finishedQueries;
		const double duration = g_network->timer() - askedAt();
		data->counters.readLatencySample.addMeasurement(duration);
		sample.addMeasurement(duration);
		if (data->latencyBandConfig.present()) {
			const auto& limits = data->latencyBandConfig.get().readConfig;
			const int unlimited = std::numeric_limits<int>::max();
			data->counters.readLatencyBands.addMeasurement(
			    duration,
			    1,
			    Filtered(bytes > limits.maxReadBytes.orDefault(unlimited) ||
			             farthestOffset > limits.maxKeySelectorOffset.orDefault(unlimited)));
		}
	}
};

template <>
inline double CrustaceanStorageRead<GetKeyValuesStreamRequest>::askedAt() const {
	UNREACHABLE();
}

class CrustaceanStorageValueRead final : public CrustaceanStorageRead<GetValueRequest> {
public:
	using CrustaceanStorageRead::CrustaceanStorageRead;

	const char* debugging() const override { return "GetValueDebug"; }
	void count(CrustaceanStorageSubject) override { ++data->counters.getValueQueries; }
	CrustaceanOutcome refuse(CrustaceanOutcome refusal) override { return refuseWithPenalty(refusal); }
	void leave(int64_t bytes, int64_t farthestOffset) override {
		leaveAfter(data->counters.readValueLatencySample, bytes, farthestOffset);
	}
	void answer(KeyRef key, Optional<Value> const& value) {
		GetValueReply reply(value, data->cachedRangeMap[key]);
		reply.penalty = data->getPenalty();
		request.reply.send(reply);
	}
};

class CrustaceanStorageKeyRead final : public CrustaceanStorageRead<GetKeyRequest> {
public:
	using CrustaceanStorageRead::CrustaceanStorageRead;

	void count(CrustaceanStorageSubject) override { ++data->counters.getKeyQueries; }
	CrustaceanOutcome refuse(CrustaceanOutcome refusal) override { return refuseWithPenalty(refusal); }
	void leave(int64_t bytes, int64_t farthestOffset) override {
		leaveAfter(data->counters.readKeyLatencySample, bytes, farthestOffset);
	}
	void answer(KeyRef found, KeySelectorRef reached) {
		GetKeyReply reply(KeySelector(reached), data->cachedRangeMap[found]);
		reply.penalty = data->getPenalty();
		request.reply.send(reply);
	}
};

class CrustaceanStorageRangeRead final : public CrustaceanStorageRead<GetKeyValuesRequest> {
public:
	using CrustaceanStorageRead::CrustaceanStorageRead;

	void count(CrustaceanStorageSubject subject) override {
		++data->counters.getRangeQueries;
		if (subject == CrustaceanStorageSubject::System) {
			++data->counters.getRangeSystemKeyQueries;
		}
	}
	CrustaceanOutcome refuse(CrustaceanOutcome refusal) override { return refuseWithPenalty(refusal); }
	void leave(int64_t bytes, int64_t farthestOffset) override {
		leaveAfter(data->counters.readRangeLatencySample, bytes, farthestOffset);
	}
	void startReading() { readingSince = g_network->timer(); }
	void finishReading() {
		data->counters.kvReadRangeLatencySample.addMeasurement(g_network->timer() - readingSince);
	}
	void answer(GetKeyValuesReply& reply) {
		reply.penalty = data->getPenalty();
		request.reply.send(reply);
	}

private:
	double readingSince = 0;
};

class CrustaceanStorageStreamRead final : public CrustaceanStorageRead<GetKeyValuesStreamRequest> {
public:
	using CrustaceanStorageRead::CrustaceanStorageRead;

	void count(CrustaceanStorageSubject) override {
		request.reply.setByteLimit(SERVER_KNOBS->RANGESTREAM_LIMIT_BYTES);
		++data->counters.getRangeStreamQueries;
	}
	CrustaceanOutcome refuse(CrustaceanOutcome refusal) override {
		const Error error = toError(refusal);
		if (error.code() != error_code_operation_obsolete) {
			if (!canReplyWith(error)) {
				return refusal;
			}
			request.reply.sendError(error);
		}
		return { 0, CrustaceanState::Ready, 0, 0 };
	}
	void leave(int64_t, int64_t) override { ++data->counters.finishedQueries; }
};

extern "C" {
void crustacean_storage_visit_drop(CrustaceanStorageVisit* visit) {
	delete visit;
}
CrustaceanStorageClock crustacean_storage_visit_clock(CrustaceanStorageVisit* visit) {
	StorageServer* data = visit->data;
	return { { data->thisServerID.first(), data->thisServerID.second() },
		     data->version.get(),
		     data->oldestVersion.get(),
		     SERVER_KNOBS->FUTURE_VERSION_DELAY,
		     uint32_t(data->behind || data->versionBehind) };
}
CrustaceanOperation* crustacean_storage_visit_reaching(CrustaceanStorageVisit* visit, int64_t version) {
	return awaited(visit->data->version.whenAtLeast(version));
}
Span* crustacean_storage_visit_span(CrustaceanStorageVisit* visit, CrustaceanStoragePlace place, Span* parent) {
	return new Span(toStorageLocation(place), parent ? parent->context : visit->context);
}
void crustacean_storage_span_drop(Span* span) {
	delete span;
}
CrustaceanStorageTuning crustacean_storage_visit_tuning(CrustaceanStorageVisit*) {
	return { SERVER_KNOBS->EMPTY_READ_PENALTY,
		     uint32_t(SERVER_KNOBS->READ_SAMPLING_ENABLED),
		     int32_t(SERVER_KNOBS->STORAGE_LIMIT_BYTES),
		     int32_t(SERVER_KNOBS->BUGGIFY_LIMIT_BYTES),
		     int32_t(CLIENT_KNOBS->REPLY_BYTE_LIMIT) };
}
const CrustaceanRecent* crustacean_storage_visit_window(CrustaceanStorageVisit* visit) {
	return visit->data->data().handle();
}
uint32_t crustacean_storage_visit_may_shrink_search(CrustaceanStorageVisit*) {
	return g_network->isSimulated() && g_simulator->tssMode == ISimulator::TSSMode::Disabled;
}
CrustaceanOperation* crustacean_storage_visit_stored_value(CrustaceanStorageVisit* visit, CrustaceanKey key) {
	return awaited(visit->data->storage.readValue(toRef(key), visit->options));
}
void crustacean_storage_visit_loaded(CrustaceanStorageVisit* visit, int64_t bytes) {
	visit->data->counters.kvGetBytes += bytes;
}
CrustaceanOperation* crustacean_storage_visit_stored_rows(CrustaceanStorageVisit* visit,
                                                  CrustaceanKey begin,
                                                  CrustaceanKey end,
                                                  int32_t limit,
                                                  int32_t bytes) {
	return awaited(
	    visit->data->storage.readRange(KeyRangeRef(toRef(begin), toRef(end)), limit, bytes, visit->options));
}
void crustacean_storage_visit_scanned(CrustaceanStorageVisit* visit, int64_t logicalBytes, int64_t limitBytes) {
	visit->data->counters.kvScanBytes += logicalBytes;
	visit->data->readRangeBytesLimitHistogram->sample(limitBytes);
}
void crustacean_storage_visit_gathered(CrustaceanStorageVisit* visit,
                                       CrustaceanSpan range,
                                       int64_t volume,
                                       size_t rows) {
	visit->data->readRangePrefixLengthHistogram->sampleRecordCounter(toStorageRange(range).prefixLength());
	visit->data->readRangeBytesReturnedHistogram->sample(volume);
	visit->data->readRangeKVPairsReturnedHistogram->sample(rows);
}
CrustaceanStorageTray* crustacean_storage_visit_tray(CrustaceanStorageVisit* visit,
                                                     CrustaceanSpan range,
                                                     size_t hiddenPrefix) {
	auto cached = visit->data->cachedRangeMap.rangeContaining(toRef(range.begin));
	return new CrustaceanStorageTray(cached.value() && cached->range().end >= toRef(range.end), hiddenPrefix);
}
void crustacean_storage_visit_sample_read(CrustaceanStorageVisit* visit, CrustaceanKey key, int64_t bytes) {
	visit->data->metrics.notifyBytesReadPerKSecond(toRef(key), bytes);
}
void crustacean_storage_visit_take_rows(CrustaceanStorageVisit* visit, CrustaceanStorageTray* tray, int64_t bytesLeft) {
	visit->take(*tray, bytesLeft);
}
void crustacean_storage_visit_take_key(CrustaceanStorageVisit* visit, CrustaceanKey key, int32_t offset) {
	visit->take(toRef(key), offset);
}

CrustaceanStorageStored crustacean_storage_stored_view(const RangeResult* stored) {
	return { { stored->begin(), size_t(stored->size()) }, int64_t(stored->logicalSize()), uint32_t(stored->more) };
}
void crustacean_storage_stored_drop(RangeResult* stored) {
	delete stored;
}

CrustaceanStorageRows crustacean_storage_tray_rows(const CrustaceanStorageTray* tray) {
	return { tray->reply.data.begin(), size_t(tray->reply.data.size()) };
}
void crustacean_storage_tray_keep(CrustaceanStorageTray* tray, const RangeResult* stored) {
	tray->reply.arena.dependsOn(stored->arena());
}
void crustacean_storage_tray_append(CrustaceanStorageTray* tray,
                                    const RangeResult* stored,
                                    size_t first,
                                    size_t count) {
	tray->append(stored->begin() + first, count);
}
void crustacean_storage_tray_add(CrustaceanStorageTray* tray, CrustaceanKey key, CrustaceanKey value) {
	tray->add(KeyValueRef(toRef(key), toRef(value)));
}
void crustacean_storage_tray_close(CrustaceanStorageTray* tray, int64_t version, uint32_t more) {
	tray->reply.version = version;
	tray->reply.more = more;
}
void crustacean_storage_tray_drop(CrustaceanStorageTray* tray) {
	delete tray;
}

CrustaceanStorageWanted crustacean_storage_request_wanted(CrustaceanStorageReadRequest* request) {
	return request->wanted();
}
CrustaceanKey crustacean_storage_request_tenant(const CrustaceanStorageReadRequest* request) {
	return request->tenant().hasTenant() ? toCrustacean(request->tenant().prefix.get()) : CrustaceanKey{};
}
void crustacean_storage_request_enter(CrustaceanStorageReadRequest* request, CrustaceanStorageSubject subject) {
	request->enter(subject);
}
CrustaceanOperation* crustacean_storage_request_turn(CrustaceanStorageReadRequest* request) {
	return awaited(request->data->getQueryDelay());
}
CrustaceanOperation* crustacean_storage_request_permit(CrustaceanStorageReadRequest* request) {
	return awaited(request->data->getReadLock(request->options));
}
void crustacean_storage_permit_drop(PriorityMultiLock::Lock* permit) {
	delete permit;
}
void crustacean_storage_request_mark(const CrustaceanStorageReadRequest* request, const char* stage) {
	request->mark(stage);
}
void crustacean_storage_request_left_queue(CrustaceanStorageReadRequest* request) {
	request->leftQueue();
}
void crustacean_storage_request_got_version(CrustaceanStorageReadRequest* request) {
	request->gotVersion();
}
CrustaceanOutcome crustacean_storage_request_admit_tenant(CrustaceanStorageReadRequest* request, int64_t version) {
	return attempted([&] {
		request->data->checkTenantEntry(
		    version, request->tenant(), request->options.present() && request->options.get().lockAware);
	});
}
CrustaceanOutcome crustacean_storage_request_admit_ends(CrustaceanStorageReadRequest* request,
                                                        CrustaceanKey begin,
                                                        CrustaceanKey end) {
	return attempted([&] { request->admitEnds(toRef(begin), toRef(end)); });
}
uint64_t crustacean_storage_request_epoch(const CrustaceanStorageReadRequest* request) {
	return request->data->shardChangeCounter;
}
uint32_t crustacean_storage_request_serves(CrustaceanStorageReadRequest* request, CrustaceanKey key) {
	return request->data->shards[toRef(key)]->isReadable();
}
CrustaceanOutcome crustacean_storage_request_served_around(CrustaceanStorageReadRequest* request,
                                                   CrustaceanStorageSelector sought,
                                                   CrustaceanSpan* served) {
	return attempted([&] {
		KeySelectorRef selector;
		selector.setKeyUnlimited(toRef(sought.key));
		selector.orEqual = sought.afterKey;
		selector.offset = sought.offset;
		request->served = getShardKeyRange(request->data, selector);
		*served = toSpan(request->served.begin, request->served.end);
	});
}
CrustaceanOutcome crustacean_storage_request_key_stayed(CrustaceanStorageReadRequest* request,
                                                        uint64_t since,
                                                        CrustaceanKey key) {
	return attempted([&] { request->data->checkChangeCounter(since, toRef(key)); });
}
CrustaceanOutcome crustacean_storage_request_range_stayed(CrustaceanStorageReadRequest* request,
                                                          uint64_t since,
                                                          CrustaceanSpan range) {
	return attempted([&] { request->data->checkChangeCounter(since, toStorageRange(range)); });
}
CrustaceanOutcome crustacean_storage_request_refuse(CrustaceanStorageReadRequest* request, CrustaceanOutcome refusal) {
	return request->refuse(refusal);
}
void crustacean_storage_request_tally(CrustaceanStorageReadRequest* request, size_t rows, int64_t bytes) {
	auto& counters = request->data->counters;
	counters.bytesQueried += bytes;
	counters.rowsQueried += rows;
	if (rows == 0) {
		++counters.emptyQueries;
	}
}
void crustacean_storage_request_charge(CrustaceanStorageReadRequest* request, int64_t bytes) {
	request->charge(bytes);
}
void crustacean_storage_request_leave(CrustaceanStorageReadRequest* request, int64_t bytes, uint32_t farthestOffset) {
	request->leave(bytes, farthestOffset);
}

void crustacean_storage_value_answer(CrustaceanStorageValueRead* read, CrustaceanKey key) {
	read->answer(toRef(key), Optional<Value>());
}
void crustacean_storage_value_answer_recent(CrustaceanStorageValueRead* read, CrustaceanKey key, CrustaceanKey value) {
	read->answer(toRef(key), Value(toRef(value)));
}
void crustacean_storage_value_answer_stored(CrustaceanStorageValueRead* read, CrustaceanKey key, const Value* value) {
	read->answer(toRef(key), *value);
}
void crustacean_storage_key_answer(CrustaceanStorageKeyRead* read,
                                   CrustaceanKey found,
                                   CrustaceanStorageSelector reached) {
	read->answer(toRef(found), KeySelectorRef(toRef(reached.key), reached.afterKey, reached.offset));
}
void crustacean_storage_range_started_reading(CrustaceanStorageRangeRead* read) {
	read->startReading();
}
void crustacean_storage_range_finished_reading(CrustaceanStorageRangeRead* read) {
	read->finishReading();
}
void crustacean_storage_range_answer(CrustaceanStorageRangeRead* read, CrustaceanStorageTray* tray) {
	read->answer(tray->reply);
}
void crustacean_storage_range_answer_empty(CrustaceanStorageRangeRead* read, int64_t version) {
	GetKeyValuesReply none;
	none.version = version;
	none.more = false;
	read->answer(none);
}
CrustaceanOperation* crustacean_storage_stream_ready(CrustaceanStorageStreamRead* read) {
	return awaited(guarded([&] { return read->request.reply.onReady(); }));
}
uint32_t crustacean_storage_stream_may_shrink_page(CrustaceanStorageStreamRead* read) {
	return g_network->isSimulated() && g_simulator->tssMode == ISimulator::TSSMode::Disabled &&
	       !read->data->isTss() && !read->data->isSSWithTSSPair();
}
void crustacean_storage_stream_report_page(CrustaceanStorageStreamRead*,
                                           CrustaceanStorageLimits limits,
                                           CrustaceanSpan range) {
	TraceEvent(SevDebug, "SSGetKeyValueStreamLimits")
	    .detail("ByteLimit", limits.bytes)
	    .detail("ReqLimit", limits.rows)
	    .detail("Begin", toRef(range.begin).printable())
	    .detail("End", toRef(range.end).printable());
}
CrustaceanOutcome crustacean_storage_stream_answer(CrustaceanStorageStreamRead* read, CrustaceanStorageTray* tray) {
	return attempted([&] { read->request.reply.send(GetKeyValuesStreamReply(tray->reply)); });
}
CrustaceanOutcome crustacean_storage_stream_answer_empty(CrustaceanStorageStreamRead* read, int64_t version) {
	return attempted([&] {
		GetKeyValuesStreamReply none;
		none.version = version;
		none.more = false;
		read->request.reply.send(none);
	});
}
CrustaceanOutcome crustacean_storage_stream_end(CrustaceanStorageStreamRead* read) {
	return attempted([&] { read->request.reply.sendError(end_of_stream()); });
}

uint64_t crustacean_storage_reads_admit(CrustaceanStorageVisit*, int64_t committed, int64_t read, CrustaceanCompletion);
uint64_t crustacean_storage_reads_admit_any_age(CrustaceanStorageVisit*, int64_t version, CrustaceanCompletion);
uint64_t crustacean_storage_reads_admit_at_least(CrustaceanStorageVisit*, int64_t version, CrustaceanCompletion);
uint64_t crustacean_storage_reads_value(CrustaceanStorageVisit*, CrustaceanKey, CrustaceanCompletion);
uint64_t crustacean_storage_reads_key(CrustaceanStorageVisit*, CrustaceanStorageSelector, CrustaceanCompletion);
uint64_t crustacean_storage_reads_range(CrustaceanStorageVisit*, CrustaceanStorageSelected, CrustaceanCompletion);
uint64_t crustacean_storage_reads_stream(CrustaceanStorageVisit*, CrustaceanStorageSelected, CrustaceanCompletion);
uint64_t crustacean_storage_reads_gather(CrustaceanStorageVisit*,
                                 int64_t version,
                                 CrustaceanSpan range,
                                 CrustaceanStorageLimits,
                                 size_t hiddenPrefix,
                                 CrustaceanCompletion);
uint64_t crustacean_storage_reads_locate(CrustaceanStorageVisit*,
                                 CrustaceanStorageSelector,
                                 int64_t version,
                                 CrustaceanSpan within,
                                 CrustaceanCompletion);
}

Future<Version> waitForVersion(StorageServer* data, Version committed, Version read, SpanContext context) {
	return CrustaceanActor<Version>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_reads_admit(
		    new CrustaceanStorageVisit(data, context, {}), committed, read, completion);
	});
}
Future<Version> waitForVersion(StorageServer* data, Version version, SpanContext context) {
	return waitForVersion(data, invalidVersion, version, context);
}
Future<Version> waitForVersionNoTooOld(StorageServer* data, Version version) {
	return CrustaceanActor<Version>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_reads_admit_any_age(
		    new CrustaceanStorageVisit(data, SpanContext(), {}), version, completion);
	});
}
Future<Version> waitForMinVersion(StorageServer* data, Version version) {
	return CrustaceanActor<Version>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_reads_admit_at_least(
		    new CrustaceanStorageVisit(data, SpanContext(), {}), version, completion);
	});
}

Future<Void> gatherRows(StorageServer* data,
                        Version version,
                        KeyRangeRef range,
                        int limit,
                        int* pLimitBytes,
                        SpanContext context,
                        Optional<ReadOptions> const& options,
                        Optional<KeyRef> const& tenantPrefix,
                        GetKeyValuesReply* reply) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_reads_gather(
		    new CrustaceanStorageGathering(data, context, options, reply, pLimitBytes),
		    version,
		    toSpan(range.begin, range.end),
		    { limit, *pLimitBytes },
		    tenantPrefix.present() ? tenantPrefix.get().size() : 0,
		    completion);
	});
}
Future<Void> locateKey(StorageServer* data,
                       KeySelectorRef selector,
                       Version version,
                       KeyRangeRef within,
                       int* offset,
                       SpanContext context,
                       Optional<ReadOptions> const& options,
                       Key* found) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_reads_locate(
		    new CrustaceanStorageLocating(data, context, options, found, offset),
		    toStorageSelector(selector),
		    version,
		    toSpan(within.begin, within.end),
		    completion);
	});
}

Future<Void> getValueQ(StorageServer* data, GetValueRequest const& request) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_reads_value(
		    new CrustaceanStorageValueRead(data, request), toCrustacean(request.key), completion);
	});
}
Future<Void> getKeyQ(StorageServer* data, GetKeyRequest const& request) {
	getCurrentLineage()->modify(&TransactionLineage::txID) = request.spanContext.traceID;
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_reads_key(
		    new CrustaceanStorageKeyRead(data, request), toStorageSelector(request.sel), completion);
	});
}
Future<Void> getKeyValuesQ(StorageServer* data, GetKeyValuesRequest const& request) {
	getCurrentLineage()->modify(&TransactionLineage::txID) = request.spanContext.traceID;
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_reads_range(
		    new CrustaceanStorageRangeRead(data, request),
		    { toStorageSelector(request.begin), toStorageSelector(request.end), { request.limit, request.limitBytes } },
		    completion);
	});
}
Future<Void> getKeyValuesStreamQ(StorageServer* data, GetKeyValuesStreamRequest const& request) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_reads_stream(
		    new CrustaceanStorageStreamRead(data, request),
		    { toStorageSelector(request.begin), toStorageSelector(request.end), { request.limit, request.limitBytes } },
		    completion);
	});
}
