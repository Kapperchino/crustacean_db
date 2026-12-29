#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanForesight.h"
#include "CrustaceanIncoming.h"
#include "CrustaceanStorageMoves.h"
#include "CrustaceanEstate.h"
#include "CrustaceanStorageSelector.h"
#include "CrustaceanWindow.h"

namespace {
bool canReplyWith(Error e) {
	switch (e.code()) {
	case error_code_transaction_too_old:
	case error_code_future_version:
	case error_code_wrong_shard_server:
	case error_code_cold_cache_server:
	case error_code_process_behind:
		return true;
	default:
		return false;
	};
}
}

class StorageCacheUpdater;

const int VERSION_OVERHEAD =
    64 + sizeof(Version) + sizeof(Standalone<VerUpdateRef>) +
    2 * (64 + sizeof(Version) +
         sizeof(
             Reference<VersionedMap<KeyRef,
                                    ValueOrClearToRef>::PTreeT>));
static int mvccStorageBytes(MutationRef const& m) {
	return VersionedMap<KeyRef, ValueOrClearToRef>::overheadPerItem * 2 +
	       (MutationRef::OVERHEAD_BYTES + m.param1.size() + m.param2.size()) * 2;
}

struct CacheInjectionInfo {
	Arena arena;
	std::vector<VerUpdateRef> changes;
};

struct StorageCacheData {
	typedef CrustaceanWindow VersionedData;
private:
	VersionedData versionedData;
	std::map<Version, Standalone<VerUpdateRef>> mutationLog;

public:
	UID thisServerID;
	uint16_t index;
	ProtocolVersion logProtocol;
	Reference<ILogSystem> logSystem;
	Key ck;
	Reference<AsyncVar<ServerDBInfo> const> db;
	Database cx;
	StorageCacheUpdater* updater;
	CrustaceanShards cachedRanges;
	CoalescedKeyRangeMap<Version> newestAvailableVersion;

	CoalescedKeyRangeMap<Version> newestDirtyVersion;
	Version lastTLogVersion, lastVersionWithData;
	Version peekVersion;
	NotifiedVersion version;
	NotifiedVersion desiredOldestVersion;
	NotifiedVersion oldestVersion;
	Future<Void> compactionInProgress;

	FlowLock updateVersionLock;
	FlowLock fetchKeysParallelismLock;
	std::vector<Promise<CacheInjectionInfo*>> readyFetchKeys;
	Promise<Void> otherError;
	Promise<Void> coreStarted;

	bool debug_inApplyUpdate;
	double debug_lastValidateTime;

	int64_t versionLag;
	bool behind;
	struct Counters {
		CounterCollection cc;
		Counter allQueries, getKeyQueries, getValueQueries, getRangeQueries, finishedQueries, rowsQueried, bytesQueried;
		Counter bytesInput, bytesFetched, mutationBytes;
		Counter mutations, setMutations, clearRangeMutations, atomicMutations;
		Counter updateBatches, updateVersions;
		Counter loops;
		Counter readsRejected;

		Counters(StorageCacheData* self)
		  : cc("StorageCacheServer", self->thisServerID.toString()), allQueries("QueryQueue", cc),
		    getKeyQueries("GetKeyQueries", cc), getValueQueries("GetValueQueries", cc),
		    getRangeQueries("GetRangeQueries", cc), finishedQueries("FinishedQueries", cc),
		    rowsQueried("RowsQueried", cc), bytesQueried("BytesQueried", cc), bytesInput("BytesInput", cc),
		    bytesFetched("BytesFetched", cc), mutationBytes("MutationBytes", cc), mutations("Mutations", cc),
		    setMutations("SetMutations", cc), clearRangeMutations("ClearRangeMutations", cc),
		    atomicMutations("AtomicMutations", cc), updateBatches("UpdateBatches", cc),
		    updateVersions("UpdateVersions", cc), loops("Loops", cc), readsRejected("ReadsRejected", cc) {
			specialCounter(cc, "LastTLogVersion", [self]() { return self->lastTLogVersion; });
			specialCounter(cc, "Version", [self]() { return self->version.get(); });
			specialCounter(cc, "VersionLag", [self]() { return self->versionLag; });
		}
	} counters;

	explicit StorageCacheData(UID thisServerID, uint16_t index, Reference<AsyncVar<ServerDBInfo> const> const& db)
	  : thisServerID(thisServerID), index(index), logProtocol(0), db(db),
	    lastTLogVersion(0), lastVersionWithData(0), peekVersion(0), compactionInProgress(Void()),
	    fetchKeysParallelismLock(SERVER_KNOBS->FETCH_KEYS_PARALLELISM_BYTES), debug_inApplyUpdate(false),
	    debug_lastValidateTime(0), versionLag(0), behind(false), counters(this) {
		version.initMetric("StorageCacheData.Version"_sr, counters.cc.getId());
		desiredOldestVersion.initMetric("StorageCacheData.DesriedOldestVersion"_sr, counters.cc.getId());
		oldestVersion.initMetric("StorageCacheData.OldestVersion"_sr, counters.cc.getId());

		newestAvailableVersion.insert(allKeys, invalidVersion);
		newestDirtyVersion.insert(allKeys, invalidVersion);
		cachedRanges.place(ShardInfo::newNotAssigned(allKeys), false);
		cx = openDBOnServer(db, TaskPriority::DefaultEndpoint, LockAware::True);
	}
	void addMutation(KeyRangeRef const& cachedKeyRange, Version version, MutationRef const& mutation);

	Arena lastArena;
	std::map<Version, Standalone<VerUpdateRef>> const& getMutationLog() const { return mutationLog; }
	std::map<Version, Standalone<VerUpdateRef>>& getMutableMutationLog() { return mutationLog; }
	VersionedData const& data() const { return versionedData; }
	VersionedData& mutableData() { return versionedData; }

	Standalone<VerUpdateRef>& addVersionToMutationLog(Version v) {
		auto m = mutationLog.find(v);
		if (m != mutationLog.end())
			return m->second;
		auto& u = mutationLog[v];
		u.version = v;
		if (lastArena.getSize() >= 65536)
			lastArena = Arena(4096);
		u.arena() = lastArena;
		counters.bytesInput += VERSION_OVERHEAD;
		return u;
	}

};
void applyMutation(StorageCacheUpdater* updater, StorageCacheData* data, MutationRef const& mutation, Version version);
bool validateCacheRange(StorageCacheData::VersionedData::ViewAtVersion const& view,
                        KeyRangeRef range,
                        Version version,
                        UID id,
                        Version minInsertVersion) {
	KeyRef k;
	bool ok = true;
	bool kIsClear = false;
	auto i = view.lower_bound(range.begin);
	if (i != view.begin())
		--i;
	for (; i != view.end() && i.key() < range.end; ++i) {
		if (kIsClear && i->isClearTo() ? i.key() <= k : i.key() < k) {
			TraceEvent(SevError, "SCInvalidRange", id)
			    .detail("Key1", k)
			    .detail("Key2", i.key())
			    .detail("Version", version);
			ok = false;
		}
		kIsClear = i->isClearTo();
		k = kIsClear ? i->getEndKey() : i.key();
	}
	return ok;
}

void validate(StorageCacheData* data) {
	try {
		if (EXPENSIVE_VALIDATION) {
			data->newestAvailableVersion.validateCoalesced();
			data->newestDirtyVersion.validateCoalesced();

			const std::vector<ShardInfo> ranges = data->cachedRanges.all();
			for (ShardInfo const& range : ranges) {
				ASSERT(range.keys == range.range);
				ASSERT(!range.keys.empty());
			}
			for (ShardInfo const& range : ranges) {
				if (range.isReadable()) {
					for (auto available : data->newestAvailableVersion.intersectingRanges(range.range)) {
						ASSERT(available.value() == latestVersion);
					}
				}
			}
			ASSERT(data->data().getOldestVersion() == data->oldestVersion.get());
			ASSERT(data->data().getLatestVersion() == data->version.get() ||
			       data->data().getLatestVersion() == data->version.get() + 1 ||
			       (data->debug_inApplyUpdate && data->data().getLatestVersion() > data->version.get()));

			auto latest = data->data().atLatest();

			latest.validate();
			validateCacheRange(latest, allKeys, data->version.get(), data->thisServerID, data->oldestVersion.get());

			data->debug_lastValidateTime = now();
		}
	} catch (...) {
		TraceEvent(SevError, "SCValidationFailure", data->thisServerID)
		    .detail("LastValidTime", data->debug_lastValidateTime);
		throw;
	}
}

struct CrustaceanCacheClock {
	int64_t newest;
	int64_t oldest;
	double patience;
	uint32_t behind;
};
struct CrustaceanSearchBytes {
	int32_t usual;
	int32_t least;
};
struct CrustaceanCacheRow {
	CrustaceanKey key;
	CrustaceanKey value;
};

class CrustaceanCacheQuery : NonCopyable {
public:
	CrustaceanCacheQuery(StorageCacheData* data,
	                     Version version,
	                     Optional<ReadOptions> const& options,
	                     Counter& counter,
	                     TaskPriority priority)
	  : data(data), version(version), options(options), counter(counter), priority(priority) {}
	virtual ~CrustaceanCacheQuery() = default;

	virtual void refuse(Error const& error) = 0;

	StorageCacheData* const data;
	const Version version;
	const Optional<ReadOptions> options;
	Counter& counter;
	const TaskPriority priority;
};

class CrustaceanCacheValueQuery final : public CrustaceanCacheQuery {
public:
	CrustaceanCacheValueQuery(StorageCacheData* data, GetValueRequest const& request)
	  : CrustaceanCacheQuery(data,
	                         request.version,
	                         request.options,
	                         data->counters.getValueQueries,
	                         TaskPriority::DefaultEndpoint),
	    request(request) {}
	void refuse(Error const& error) override { request.reply.sendError(error); }

	GetValueRequest request;
};

class CrustaceanCacheSearch : public CrustaceanCacheQuery {
public:
	using CrustaceanCacheQuery::CrustaceanCacheQuery;
	virtual KeySelectorRef first() const = 0;
};

class CrustaceanCacheKeyQuery final : public CrustaceanCacheSearch {
public:
	CrustaceanCacheKeyQuery(StorageCacheData* data, GetKeyRequest const& request)
	  : CrustaceanCacheSearch(data,
	                          request.version,
	                          Optional<ReadOptions>(),
	                          data->counters.getKeyQueries,
	                          TaskPriority::DefaultEndpoint),
	    request(request) {}
	void refuse(Error const& error) override { request.reply.sendError(error); }
	KeySelectorRef first() const override { return request.sel; }

	GetKeyRequest request;
};

class CrustaceanCacheRangeQuery final : public CrustaceanCacheSearch {
public:
	CrustaceanCacheRangeQuery(StorageCacheData* data, GetKeyValuesRequest const& request)
	  : CrustaceanCacheSearch(data,
	                          request.version,
	                          request.options,
	                          data->counters.getRangeQueries,
	                          SERVER_KNOBS->FETCH_KEYS_LOWER_PRIORITY && request.options.present() &&
	                                  request.options.get().type == ReadType::FETCH
	                              ? TaskPriority::FetchKeys
	                              : TaskPriority::DefaultEndpoint),
	    request(request) {}
	void refuse(Error const& error) override { request.reply.sendError(error); }
	KeySelectorRef first() const override { return request.begin; }

	GetKeyValuesRequest request;
};

extern "C" {
void crustacean_cache_query_drop(CrustaceanCacheQuery* self) {
	delete self;
}
CrustaceanCacheClock crustacean_cache_query_clock(CrustaceanCacheQuery* self) {
	return { self->data->version.get(),
		     self->data->oldestVersion.get(),
		     SERVER_KNOBS->FUTURE_VERSION_DELAY,
		     self->data->behind };
}
CrustaceanOperation* crustacean_cache_query_reaching(CrustaceanCacheQuery* self, int64_t version) {
	return awaited(self->data->version.whenAtLeast(version));
}
const CrustaceanRecent* crustacean_cache_query_window(CrustaceanCacheQuery* self) {
	return self->data->data().handle();
}
int64_t crustacean_cache_query_read_version(CrustaceanCacheQuery* self) {
	return self->version;
}
void crustacean_cache_query_open(CrustaceanCacheQuery* self) {
	++self->counter;
	++self->data->counters.allQueries;
}
CrustaceanOperation* crustacean_cache_query_turn(CrustaceanCacheQuery* self) {
	return awaited(delay(0, self->priority));
}
void crustacean_cache_query_mark(CrustaceanCacheQuery* self, const char* stage) {
	if (self->options.present() && self->options.get().debugID.present()) {
		const bool isValue = &self->counter == &self->data->counters.getValueQueries;
		g_traceBatch.addEvent(
		    isValue ? "GetValueDebug" : "TransactionDebug", self->options.get().debugID.get().first(), stage);
	}
}
void crustacean_cache_query_tally(CrustaceanCacheQuery* self, size_t rows, int64_t bytes) {
	self->data->counters.rowsQueried += rows;
	self->data->counters.bytesQueried += bytes;
}
CrustaceanOutcome crustacean_cache_query_refuse(CrustaceanCacheQuery* self, CrustaceanOutcome outcome) {
	const Error error = toError(outcome);
	if (!canReplyWith(error)) {
		return outcome;
	}
	self->refuse(error);
	return { 0, CrustaceanState::Ready, 0, 0 };
}
void crustacean_cache_query_close(CrustaceanCacheQuery* self) {
	++self->data->counters.finishedQueries;
}
const CrustaceanEstate* crustacean_cache_query_ranges(CrustaceanCacheQuery* self) {
	return self->data->cachedRanges.estate;
}
void crustacean_cache_query_answer_value(CrustaceanCacheQuery* self, CrustaceanKey const* value) {
	static_cast<CrustaceanCacheValueQuery*>(self)->request.reply.send(
	    GetValueReply(value ? Optional<Value>(Value(toRef(*value))) : Optional<Value>(), true));
}
CrustaceanSearchBytes crustacean_cache_query_search_bytes(CrustaceanCacheQuery*) {
	return { int32_t(SERVER_KNOBS->STORAGE_LIMIT_BYTES), int32_t(SERVER_KNOBS->BUGGIFY_LIMIT_BYTES) };
}
void crustacean_cache_query_answer_key(CrustaceanCacheQuery* self, CrustaceanKey found, int32_t offset) {
	const Key key = toRef(found);
	const KeySelector updated = offset < 0   ? firstGreaterOrEqual(key) + offset
	                            : offset > 0 ? firstGreaterOrEqual(key) + offset - 1
	                                         : KeySelector(KeySelectorRef(key, true, 0), key.arena());
	static_cast<CrustaceanCacheKeyQuery*>(self)->request.reply.send(GetKeyReply(updated, true));
}
void crustacean_cache_query_report_failure(CrustaceanCacheQuery* self, CrustaceanOutcome outcome) {
	GetKeyValuesRequest const& request = static_cast<CrustaceanCacheRangeQuery*>(self)->request;
	TraceEvent(SevWarn, "SCGetKeyValuesError", self->data->thisServerID)
	    .detail("Code", toError(outcome).code())
	    .detail("ReqBegin", request.begin.getKey())
	    .detail("ReqEnd", request.end.getKey())
	    .detail("ReqVersion", request.version)
	    .detail("DataVersion", self->data->version.get());
}
struct CrustaceanCacheRows {
	CrustaceanCacheRow const* first;
	size_t count;
};
void crustacean_cache_query_answer_page(CrustaceanCacheQuery* self,
                                        CrustaceanCacheRows rows,
                                        uint32_t more,
                                        int64_t version) {
	GetKeyValuesReply reply;
	for (size_t index = 0; index < rows.count; ++index) {
		reply.data.push_back_deep(reply.arena,
		                          KeyValueRef(toRef(rows.first[index].key), toRef(rows.first[index].value)));
	}
	reply.more = more == 1;
	reply.version = version;
	reply.cached = more != 2;
	static_cast<CrustaceanCacheRangeQuery*>(self)->request.reply.send(reply);
}

uint64_t crustacean_cache_query_run_value(CrustaceanCacheQuery*,
                                          const uint64_t server[2],
                                          CrustaceanKey key,
                                          CrustaceanCompletion);
uint64_t crustacean_cache_query_run_key(CrustaceanCacheQuery*,
                                        const uint64_t server[2],
                                        CrustaceanStorageSelector,
                                        CrustaceanCompletion);
uint64_t crustacean_cache_query_run_range(CrustaceanCacheQuery*,
                                          const uint64_t server[2],
                                          CrustaceanStorageSelector begin,
                                          CrustaceanStorageSelector end,
                                          int32_t rows,
                                          int32_t bytes,
                                          CrustaceanCompletion);
}

template <class Run>
Future<Void> runForCache(StorageCacheData* data, Run run) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) { return run(server, completion); });
}

Future<Void> getValueQ(StorageCacheData* data, GetValueRequest const& request) {
	return runForCache(data, [&](const uint64_t* server, CrustaceanCompletion completion) {
		return crustacean_cache_query_run_value(
		    new CrustaceanCacheValueQuery(data, request), server, toCrustacean(request.key), completion);
	});
}
Future<Void> getKey(StorageCacheData* data, GetKeyRequest const& request) {
	return runForCache(data, [&](const uint64_t* server, CrustaceanCompletion completion) {
		return crustacean_cache_query_run_key(
		    new CrustaceanCacheKeyQuery(data, request), server, toStorageSelector(request.sel), completion);
	});
}
Future<Void> getKeyValues(StorageCacheData* data, GetKeyValuesRequest const& request) {
	return runForCache(data, [&](const uint64_t* server, CrustaceanCompletion completion) {
		return crustacean_cache_query_run_range(new CrustaceanCacheRangeQuery(data, request),
		                                        server,
		                                        toStorageSelector(request.begin),
		                                        toStorageSelector(request.end),
		                                        request.limit,
		                                        request.limitBytes,
		                                        completion);
	});
}

extern "C" {
CrustaceanOutcome crustacean_cache_effect(const CrustaceanRecent*,
                                          CrustaceanMutation,
                                          CrustaceanKey trustedEnd,
                                          size_t longestValue,
                                          CrustaceanReceiver);
void crustacean_window_set(CrustaceanRecent*, CrustaceanKey key, CrustaceanKey value);
CrustaceanOutcome crustacean_window_clear(CrustaceanRecent*, CrustaceanSpan);
}

static void logMutation(StorageCacheData* data, MutationRef const& mutation) {
	data->counters.bytesInput += mvccStorageBytes(mutation);
}

void StorageCacheData::addMutation(KeyRangeRef const& cachedKeyRange, Version version, MutationRef const& mutation) {
	addVersionToMutationLog(version);
	Arena scratch;
	CrustaceanEffect effect{ scratch, {}, {} };
	demand(crustacean_cache_effect(data().handle(),
	                               { toCrustacean(mutation.param1), toCrustacean(mutation.param2), mutation.type },
	                               toCrustacean(cachedKeyRange.end),
	                               CLIENT_KNOBS->VALUE_SIZE_LIMIT,
	                               { &effect, CrustaceanEffect::set, CrustaceanEffect::clear }));
	if (effect.applied.present()) {
		const MutationRef applied = effect.applied.get();
		logMutation(this, applied);
		if (applied.type == MutationRef::ClearRange) {
			demand(crustacean_window_clear(mutableData().handle(), toSpan(applied.param1, applied.param2)));
		} else {
			crustacean_window_set(mutableData().handle(), toCrustacean(applied.param1), toCrustacean(applied.param2));
		}
	}
}

void removeDataRange(StorageCacheData* data, KeyRangeRef removed) {
	KeyRangeRef range = removed;
	data->addVersionToMutationLog(data->data().getLatestVersion());
	logMutation(data, MutationRef(MutationRef::ClearRange, range.begin, range.end));
	while (range.end != allKeys.end && !data->cachedRanges.at(range.end).isInVersionedData()) {
		range = KeyRangeRef(range.begin, data->cachedRanges.at(range.end).range.end);
	}
	const Optional<KeyRef> overhang = data->data().overhang(range.end);
	if (overhang.present()) {
		logMutation(data, MutationRef(MutationRef::ClearRange, range.end, overhang.get()));
	}
	data->mutableData().exclude(range);
}

struct CrustaceanCacheStretch {
	CrustaceanSpan range;
	int64_t newest;
};
struct CrustaceanCacheChange {
	uint32_t assigned;
	uint32_t cause;
	int64_t version;
	int64_t founded;
};

extern "C" {
void crustacean_cache_id(StorageCacheData* data, uint64_t* id) {
	id[0] = data->thisServerID.first();
	id[1] = data->thisServerID.second();
}
const CrustaceanEstate* crustacean_cache_estate(StorageCacheData* data) {
	return data->cachedRanges.estate;
}
void crustacean_cache_offer(StorageCacheData* data, CrustaceanSpan span, int64_t newest) {
	data->newestAvailableVersion.insert(KeyRangeRef(toRef(span.begin), toRef(span.end)), newest);
}
CrustaceanOutcome crustacean_cache_validate(StorageCacheData* data) {
	return attempted([&] { validate(data); });
}
CrustaceanOutcome crustacean_cache_check_removal(StorageCacheData* data, CrustaceanSpan span, int64_t version) {
	return attempted([&] {
		ASSERT(data->newestAvailableVersion[toRef(span.begin)] == latestVersion);
		ASSERT(data->mutableData().getLatestVersion() > version);
	});
}
void crustacean_cache_remove(StorageCacheData* data, CrustaceanSpan span) {
	removeDataRange(data, KeyRangeRef(toRef(span.begin), toRef(span.end)));
}
void crustacean_cache_report_difference(StorageCacheData* data, CrustaceanSpan span, uint32_t differs) {
	TraceEvent(differs ? "SCWRangeDifferent" : "SCWShortCircuit", data->thisServerID)
	    .detail("KeyBegin", toRef(span.begin))
	    .detail("KeyEnd", toRef(span.end));
}
void crustacean_cache_stretches(StorageCacheData* data,
                                CrustaceanSpan span,
                                CrustaceanCollector<CrustaceanCacheStretch> found) {
	const KeyRangeRef keys(toRef(span.begin), toRef(span.end));
	for (auto stretch : data->newestAvailableVersion.intersectingRanges(keys)) {
		found({ toEstateSpan(keys & stretch.range()), stretch.value() });
	}
}
CrustaceanOutcome crustacean_cache_reassign(StorageCacheData*, CrustaceanSpan, CrustaceanCacheChange);
}

void cacheWarmup(StorageCacheData* data, const KeyRangeRef& keys, bool assigned, Version version) {
	ASSERT(!keys.empty());
	demand(crustacean_cache_reassign(data, toEstateSpan(keys), { assigned, 0, version, 1 }));
}

struct CrustaceanCacheOrder {
	CrustaceanSpan range;
	uint32_t leaving;
	int64_t version;
};
struct CrustaceanCacheEpochs;

extern "C" {
CrustaceanCacheEpochs* crustacean_cache_updater_open(int64_t from);
void crustacean_cache_updater_close(CrustaceanCacheEpochs*);
uint32_t crustacean_cache_updater_enter(CrustaceanCacheEpochs*, int64_t version);
int64_t crustacean_cache_updater_from(const CrustaceanCacheEpochs*);
CrustaceanOutcome crustacean_cache_updater_heed(CrustaceanCacheEpochs*,
                                                CrustaceanKey const* key,
                                                uint32_t leaving,
                                                void* context,
                                                CrustaceanOutcome (*order)(void*, CrustaceanCacheOrder));
}

class StorageCacheUpdater : NonCopyable {
public:
	explicit StorageCacheUpdater(Version from)
	  : epochs(crustacean_cache_updater_open(from), crustacean_cache_updater_close) {}

	void applyMutation(StorageCacheData* data, MutationRef const& mutation, Version version) {
		if (crustacean_cache_updater_enter(epochs.get(), version)) {
			data->mutableData().createNewVersion(version);
		}
		DEBUG_MUTATION("SCUpdateMutation", version, mutation);
		if (mutation.param1.startsWith(systemKeys.end)) {
			applyPrivateData(data, mutation, version);
		} else {
			splitMutation(data, mutation, version);
		}
		throwOtherError(data);
	}
	static void throwOtherError(StorageCacheData* data) {
		if (data->otherError.getFuture().isReady()) {
			data->otherError.getFuture().get();
		}
	}

private:
	void applyPrivateData(StorageCacheData* data, MutationRef const& mutation, Version version) {
		const bool isSet = mutation.type == MutationRef::SetValue;
		const bool isCached = isSet && mutation.param1.startsWith(data->ck);
		const CrustaceanKey key =
		    isCached ? toCrustacean(mutation.param1.removePrefix(data->ck)) : CrustaceanKey{ nullptr, 0 };
		demand(crustacean_cache_updater_heed(epochs.get(),
		                                     isCached ? &key : nullptr,
		                                     mutation.param2 == serverKeysFalse,
		                                     data,
		                                     [](void* data, CrustaceanCacheOrder order) {
			                                     return attempted([&] {
				                                     cacheWarmup(static_cast<StorageCacheData*>(data),
				                                                 KeyRangeRef(toRef(order.range.begin),
				                                                             toRef(order.range.end)),
				                                                 !order.leaving,
				                                                 order.version);
			                                     });
		                                     }));
		if (isSet && !isCached && mutation.param1 == lastEpochEndPrivateKey) {
			rollBack(data, mutation, version);
		} else if (!isCached) {
			TraceEvent(SevWarn, "SCPrivateCacheMutation: Unknown private mutation").log();
		}
	}
	void rollBack(StorageCacheData* data, MutationRef const& mutation, Version version) {
		const Version from = crustacean_cache_updater_from(epochs.get());
		const Version rollbackVersion = BinaryReader::fromStringRef<Version>(mutation.param2, Unversioned());
		if (rollbackVersion < from && rollbackVersion > data->oldestVersion.get()) {
			TraceEvent(SevWarn, "Rollback", data->thisServerID)
			    .detail("FromVersion", from)
			    .detail("ToVersion", rollbackVersion)
			    .detail("AtVersion", version)
			    .detail("OldestVersion", data->oldestVersion.get());
			throw please_reboot();
		}
	}
	static void deliver(StorageCacheData* data, KeyRangeRef range, Version version, MutationRef const& mutation) {
		data->addMutation(range, version, mutation);
	}
	static void splitMutation(StorageCacheData* data, MutationRef const& mutation, Version version) {
		if (isSingleKeyMutation((MutationRef::Type)mutation.type)) {
			deliver(data, data->cachedRanges.at(mutation.param1).range, version, mutation);
		} else {
			ASSERT(mutation.type == MutationRef::ClearRange);
			const KeyRangeRef cleared(mutation.param1, mutation.param2);
			for (ShardInfo const& range : data->cachedRanges.within(cleared)) {
				const KeyRangeRef part = cleared & range.range;
				deliver(data, range.range, version, MutationRef(MutationRef::ClearRange, part.begin, part.end));
			}
		}
	}

	std::unique_ptr<CrustaceanCacheEpochs, void (*)(CrustaceanCacheEpochs*)> epochs;
};

void applyMutation(StorageCacheUpdater* updater,
                   StorageCacheData* data,
                   MutationRef const& mutation,
                   Version version) {
	updater->applyMutation(data, mutation, version);
}

class CrustaceanCacheWarmup : NonCopyable {
public:
	CrustaceanCacheWarmup(StorageCacheData* data, KeyRangeRef range)
	  : data(data), keys(range), interval("SCFetchKeys"), since(now()),
	    blockBytes(BUGGIFY ? SERVER_KNOBS->BUGGIFY_BLOCK_BYTES : SERVER_KNOBS->FETCH_BLOCK_BYTES) {}

	void append() {
		output.arena().dependsOn(last.arena());
		if (last.size()) {
			output.append(output.arena(), last.begin(), last.size());
		}
	}

	StorageCacheData* const data;
	const KeyRange keys;
	const TraceInterval interval;
	const double since;
	const int blockBytes;
	FlowLock::Releaser slot;
	std::unique_ptr<Transaction> transaction;
	KeySelector begin, end;
	GetRangeLimits limits;
	RangeResult last, output;
	int expectedSize = 0;
	CacheInjectionInfo* batch = nullptr;
};

extern "C" {
CrustaceanCacheWarmup* crustacean_cache_warmup_new(StorageCacheData* data, CrustaceanSpan span) {
	return new CrustaceanCacheWarmup(data, KeyRangeRef(toRef(span.begin), toRef(span.end)));
}
void crustacean_cache_warmup_drop(CrustaceanCacheWarmup* self) {
	delete self;
}
CrustaceanOperation* crustacean_cache_warmup_started(CrustaceanCacheWarmup* self) {
	return awaited(self->data->coreStarted.getFuture() && delay(0));
}
CrustaceanOutcome crustacean_cache_warmup_check(CrustaceanCacheWarmup* self) {
	return attempted([&] { validate(self->data); });
}
CrustaceanOutcome crustacean_cache_warmup_last_available(CrustaceanCacheWarmup* self) {
	return attempted([&] {
		Version last = invalidVersion;
		auto available = self->data->newestAvailableVersion.intersectingRanges(self->keys);
		for (auto range = available.begin(); range != available.end(); ++range) {
			ASSERT(range->value() != latestVersion);
			last = std::max(last, range->value());
		}
		auto dirty = self->data->newestDirtyVersion.intersectingRanges(self->keys);
		for (auto range = dirty.begin(); range != dirty.end(); ++range) {
			last = std::max(last, range->value());
		}
		return uint64_t(last);
	});
}
int64_t crustacean_cache_warmup_oldest(CrustaceanCacheWarmup* self) {
	return self->data->oldestVersion.get();
}
int64_t crustacean_cache_warmup_version(CrustaceanCacheWarmup* self) {
	return self->data->version.get();
}
CrustaceanOperation* crustacean_cache_warmup_forgotten(CrustaceanCacheWarmup* self, int64_t version) {
	return awaited(self->data->oldestVersion.whenAtLeast(version));
}
void crustacean_cache_warmup_report_settled(CrustaceanCacheWarmup* self) {
	TraceEvent(SevDebug, "SCFetchKeysVersionSatisfied", self->data->thisServerID)
	    .detail("FKID", self->interval.pairID);
}
CrustaceanOperation* crustacean_cache_warmup_take_slot(CrustaceanCacheWarmup* self) {
	return awaited(self->data->fetchKeysParallelismLock.take(TaskPriority::DefaultYield, self->blockBytes));
}
void crustacean_cache_warmup_hold_slot(CrustaceanCacheWarmup* self) {
	self->slot = FlowLock::Releaser(self->data->fetchKeysParallelismLock, self->blockBytes);
}
void crustacean_cache_warmup_release_slot(CrustaceanCacheWarmup* self) {
	self->slot.release();
}
CrustaceanOperation* crustacean_cache_warmup_lock(CrustaceanCacheWarmup* self) {
	return awaited(self->data->updateVersionLock.take());
}
void crustacean_cache_warmup_unlock(CrustaceanCacheWarmup* self) {
	self->data->updateVersionLock.release();
}
void crustacean_cache_warmup_report_unblocked(CrustaceanCacheWarmup* self, int64_t version) {
	TraceEvent(SevDebug, "SCFetchKeysUnblocked", self->data->thisServerID)
	    .detail("FKID", self->interval.pairID)
	    .detail("Version", version);
}
CrustaceanOutcome crustacean_cache_warmup_open_read(CrustaceanCacheWarmup* self, int64_t version) {
	return attempted([&] {
		self->output = RangeResult();
		self->transaction = std::make_unique<Transaction>(self->data->cx);
		self->begin = firstGreaterOrEqual(self->keys.begin);
		self->end = firstGreaterOrEqual(self->keys.end);
		self->limits = GetRangeLimits(GetRangeLimits::ROW_LIMIT_UNLIMITED, self->blockBytes);
		self->limits.minRows = 0;
		ASSERT(!self->data->cx->switchable);
		self->transaction->setVersion(version);
		self->transaction->trState->taskID = TaskPriority::FetchKeys;
		self->transaction->trState->readOptions = ReadOptions(ReadType::FETCH, CacheResult::False);
	});
}
CrustaceanOperation* crustacean_cache_warmup_read(CrustaceanCacheWarmup* self) {
	return awaited(map(self->transaction->getRange(self->begin, self->end, self->limits, Snapshot::True),
	                   [self](RangeResult const& reply) {
		                   self->last = reply;
		                   return Void();
	                   }));
}
uint32_t crustacean_cache_warmup_reply(CrustaceanCacheWarmup* self) {
	self->limits.decrement(self->last);
	return self->limits.isReached() || !self->last.more ? 0 : self->last.readThrough.present() ? 1 : 2;
}
void crustacean_cache_warmup_keep_last(CrustaceanCacheWarmup* self) {
	if (self->output.size()) {
		self->append();
		if (self->limits.isReached() && self->last.readThrough.present()) {
			self->output.readThrough = self->last.readThrough.get();
		}
	} else {
		self->output = self->last;
	}
	self->output.more = self->limits.isReached();
	self->transaction.reset();
}
CrustaceanOutcome crustacean_cache_warmup_keep_part(CrustaceanCacheWarmup* self) {
	return attempted([&] {
		self->append();
		if (self->last.readThrough.present()) {
			ASSERT(self->last.readThrough.get() >
			       (self->last.size() ? self->last.end()[-1].key : KeyRef(self->keys.begin)));
		}
	});
}
void crustacean_cache_warmup_read_from_mark(CrustaceanCacheWarmup* self) {
	self->begin = firstGreaterOrEqual(Key(self->last.readThrough.get()));
}
void crustacean_cache_warmup_read_past_last(CrustaceanCacheWarmup* self) {
	self->begin = firstGreaterThan(Key(self->output.end()[-1].key));
}
uint32_t crustacean_cache_warmup_has_progressed(CrustaceanCacheWarmup* self) {
	return self->begin.getKey() != self->keys.begin;
}
void crustacean_cache_warmup_cut_short(CrustaceanCacheWarmup* self) {
	self->output.more = true;
	if (self->begin.isFirstGreaterOrEqual()) {
		self->output.setReadThrough(self->begin.getKey());
	}
	self->transaction.reset();
}
uint32_t crustacean_cache_warmup_contents(CrustaceanCacheWarmup* self) {
	return self->output.more;
}
void crustacean_cache_warmup_count_block(CrustaceanCacheWarmup* self, int64_t version) {
	RangeResult const& block = self->output;
	self->expectedSize = (int)block.expectedSize() + (8 - (int)sizeof(KeyValueRef)) * block.size();
	TraceEvent(SevDebug, "SCFetchKeysBlock", self->data->thisServerID)
	    .detail("FKID", self->interval.pairID)
	    .detail("BlockRows", block.size())
	    .detail("BlockBytes", self->expectedSize)
	    .detail("KeyBegin", self->keys.begin)
	    .detail("KeyEnd", self->keys.end)
	    .detail("Last", block.size() ? block.end()[-1].key : std::string())
	    .detail("Version", version)
	    .detail("More", block.more);
	self->data->counters.bytesFetched += self->expectedSize;
	if (self->blockBytes > self->expectedSize) {
		self->slot.release(self->blockBytes - self->expectedSize);
	}
}
size_t crustacean_cache_warmup_rows(CrustaceanCacheWarmup* self) {
	return self->output.size();
}
CrustaceanOutcome crustacean_cache_warmup_store(CrustaceanCacheWarmup* self, size_t index, int64_t version) {
	return attempted([&] {
		KeyValueRef const& row = self->output[index];
		applyMutation(self->data->updater, self->data, MutationRef(MutationRef::SetValue, row.key, row.value), version);
		self->data->counters.bytesFetched += self->expectedSize;
	});
}
void crustacean_cache_warmup_report_overflow(CrustaceanCacheWarmup* self) {
	TraceEvent(SevDebug, "CacheWarmupMoreDataThanLimit", self->data->thisServerID).log();
}
CrustaceanOperation* crustacean_cache_warmup_lingering(CrustaceanCacheWarmup* self) {
	self->output = RangeResult();
	return BUGGIFY ? awaited(delay(1)) : nullptr;
}
void crustacean_cache_warmup_report_failed_block(CrustaceanCacheWarmup* self, CrustaceanOutcome outcome) {
	self->transaction.reset();
	TraceEvent("SCFKBlockFail", self->data->thisServerID)
	    .errorUnsuppressed(toError(outcome))
	    .suppressFor(1.0)
	    .detail("FKID", self->interval.pairID);
}
void crustacean_cache_warmup_ignore_locality(CrustaceanCacheWarmup* self) {
	self->data->cx->enableLocalityLoadBalance = EnableLocalityLoadBalance::False;
}
void crustacean_cache_warmup_report_attempts(CrustaceanCacheWarmup* self,
                                             uint32_t count,
                                             int64_t last,
                                             int64_t next) {
	TraceEvent(SevWarn, "SCFetchPast", self->data->thisServerID)
	    .detail("TotalAttempts", count)
	    .detail("FKID", self->interval.pairID)
	    .detail("V", last)
	    .detail("N", next)
	    .detail("E", self->data->version.get());
}
double crustacean_cache_warmup_retry_delay(CrustaceanCacheWarmup*) {
	return FLOW_KNOBS->PREVENT_FAST_SPIN_DELAY;
}
CrustaceanOperation* crustacean_cache_warmup_turn_in_update(CrustaceanCacheWarmup* self) {
	Promise<CacheInjectionInfo*> turn;
	self->data->readyFetchKeys.push_back(turn);
	return awaited(map(turn.getFuture(), [self](CacheInjectionInfo* batch) {
		self->batch = batch;
		return Void();
	}));
}
CrustaceanOutcome crustacean_cache_warmup_transfer(CrustaceanCacheWarmup* self, int64_t version) {
	return attempted([&] {
		StorageCacheData* data = self->data;
		TraceEvent(SevDebug, "SCFKUpdateBatch", data->thisServerID).detail("FKID", self->interval.pairID);
		data->mutableData().createNewVersion(version);
		ASSERT(version > data->oldestVersion.get());
		ASSERT(version == data->data().getLatestVersion());
		TraceEvent(SevDebug, "SCFetchKeysHaveData", data->thisServerID)
		    .detail("FKID", self->interval.pairID)
		    .detail("Version", version)
		    .detail("OldestVersion", data->oldestVersion.get());
		validate(data);
	});
}
void crustacean_cache_warmup_discard_fetched(CrustaceanCacheWarmup* self) {
	removeDataRange(self->data, self->keys);
}
void crustacean_cache_warmup_discard_applied(CrustaceanCacheWarmup* self) {
	StorageCacheData* data = self->data;
	ASSERT(data->data().getLatestVersion() > data->version.get());
	removeDataRange(data, self->keys);
	data->newestDirtyVersion.insert(self->keys, data->data().getLatestVersion());
}
void crustacean_cache_warmup_fail(CrustaceanCacheWarmup* self, CrustaceanOutcome outcome) {
	const Error error = toError(outcome);
	TraceEvent(SevError, "SCFetchKeysError", self->data->thisServerID)
	    .error(error)
	    .detail("Elapsed", now() - self->since)
	    .detail("KeyBegin", self->keys.begin)
	    .detail("KeyEnd", self->keys.end);
	if (error.code() != error_code_actor_cancelled) {
		self->data->otherError.sendError(error);
	}
}
}

class CrustaceanCachePull : NonCopyable {
public:
	explicit CrustaceanCachePull(StorageCacheData* data) : data(data) {}

	typedef std::unordered_map<BlobCipherDetails, Reference<BlobCipherKey>> CipherKeys;

	StorageCacheData* const data;
	Future<Void> logChange = Void();
	Reference<ILogSystem::IPeekCursor> cursor, messages;
	FlowLock::Releaser holding;
	CacheInjectionInfo batch;
	Optional<CipherKeys> cipherKeys;
	CipherKeys foundKeys;
	std::unordered_set<BlobCipherDetails> cipherDetails;
};

template <class T>
static void skipMessage(ArenaReader& reader) {
	T message;
	reader >> message;
}
static bool skipSpanContext(ArenaReader& reader) {
	const bool isOld = reader.protocolVersion().hasSpanContext() && SpanContextMessage::isNextIn(reader);
	const bool isNew =
	    !isOld && reader.protocolVersion().hasOTELSpanContext() && OTELSpanContextMessage::isNextIn(reader);
	if (isOld) {
		skipMessage<SpanContextMessage>(reader);
	} else if (isNew) {
		skipMessage<OTELSpanContextMessage>(reader);
	}
	return isOld || isNew;
}

extern "C" {
void crustacean_cache_pull_drop(CrustaceanCachePull* self) {
	delete self;
}
void crustacean_cache_pull_count_batch(CrustaceanCachePull* self) {
	++self->data->counters.updateBatches;
}
CrustaceanOperation* crustacean_cache_pull_more(CrustaceanCachePull* self) {
	return awaited(self->cursor ? self->cursor->getMore(TaskPriority::TLogCommit) : Future<Void>(Never()));
}
CrustaceanOperation* crustacean_cache_pull_log_changed(CrustaceanCachePull* self) {
	return awaited(self->logChange);
}
void crustacean_cache_pull_follow_log(CrustaceanCachePull* self) {
	StorageCacheData* data = self->data;
	self->logChange = data->db->onChange();
	if (data->db->get().recoveryState >= RecoveryState::ACCEPTING_COMMITS) {
		data->logSystem = ILogSystem::fromServerDBInfo(data->thisServerID, data->db->get());
		self->cursor = data->logSystem ? data->logSystem->peekSingle(data->thisServerID,
		                                                             data->peekVersion,
		                                                             cacheTag,
		                                                             std::vector<std::pair<Version, Tag>>())
		                               : Reference<ILogSystem::IPeekCursor>();
	}
}
CrustaceanOutcome crustacean_cache_pull_acknowledge(CrustaceanCachePull* self) {
	return attempted([&] {
		if (self->cursor->version().version <= self->cursor->popped()) {
			throw please_reboot();
		}
		StorageCacheData* data = self->data;
		data->lastTLogVersion = self->cursor->getMaxKnownVersion();
		data->versionLag = std::max<int64_t>(0, data->lastTLogVersion - data->version.get());
	});
}
CrustaceanOperation* crustacean_cache_pull_lock(CrustaceanCachePull* self) {
	return awaited(self->data->updateVersionLock.take(TaskPriority::TLogPeekReply, 1));
}
void crustacean_cache_pull_hold(CrustaceanCachePull* self) {
	self->holding = FlowLock::Releaser(self->data->updateVersionLock);
}
void crustacean_cache_pull_report_slow_lock(CrustaceanCachePull* self, double seconds) {
	TraceEvent("SCSlowTakeLock1", self->data->thisServerID)
	    .detailf("From", "%016llx", debug_lastLoadBalanceResultEndpointToken)
	    .detail("Duration", seconds)
	    .detail("Version", self->data->version.get());
}
void crustacean_cache_pull_prepare(CrustaceanCachePull* self) {
	self->batch = CacheInjectionInfo();
	self->messages = Reference<ILogSystem::IPeekCursor>();
	self->cipherKeys = Optional<CrustaceanCachePull::CipherKeys>();
}
uint64_t crustacean_cache_pull_epoch(CrustaceanCachePull* self) {
	return self->data->cachedRanges.changes();
}
CrustaceanOutcome crustacean_cache_pull_survey(CrustaceanCachePull* self) {
	return attempted([&] {
		bool isEncrypted = false;
		bool isFirst = true;
		bool followsProtocol = false;
		bool isSettled = false;
		self->cipherDetails.clear();
		Reference<ILogSystem::IPeekCursor> cursor = self->cursor->cloneNoMore();
		self->messages = self->cursor->cloneNoMore();
		cursor->setProtocolVersion(g_network->protocolVersion());
		for (; cursor->hasMessage(); cursor->nextMessage()) {
			ArenaReader& reader = *cursor->reader();
			if (LogProtocolMessage::isNextIn(reader)) {
				skipMessage<LogProtocolMessage>(reader);
				followsProtocol = true;
				cursor->setProtocolVersion(reader.protocolVersion());
			} else if (!skipSpanContext(reader)) {
				MutationRef mutation;
				reader >> mutation;
				if (mutation.isEncrypted() && !self->cipherKeys.present()) {
					mutation.updateEncryptCipherDetails(self->cipherDetails);
					isEncrypted = true;
				} else if (mutation.isEncrypted()) {
					mutation = mutation.decrypt(self->cipherKeys.get(), reader.arena(), BlobCipherMetrics::TLOG);
				}
				if (!isEncrypted) {
					const bool isEpochEnd = mutation.param1 == lastEpochEndPrivateKey;
					ASSERT(!isEpochEnd || followsProtocol);
					isSettled |= isEpochEnd || (isFirst && mutation.param1.startsWith(systemKeys.end));
					isFirst = false;
					followsProtocol = false;
				}
			}
		}
		return uint64_t(isEncrypted ? 0 : isSettled ? 1 : 2);
	});
}
CrustaceanOperation* crustacean_cache_pull_find_keys(CrustaceanCachePull* self) {
	return awaited(map(GetEncryptCipherKeys<ServerDBInfo>::getEncryptCipherKeys(
	                       self->data->db, self->cipherDetails, BlobCipherMetrics::TLOG),
	                   [self](CrustaceanCachePull::CipherKeys const& keys) {
		                   self->foundKeys = keys;
		                   return Void();
	                   }));
}
void crustacean_cache_pull_adopt_keys(CrustaceanCachePull* self) {
	self->cipherKeys = self->foundKeys;
}
void crustacean_cache_pull_finish_fetches(CrustaceanCachePull* self) {
	auto& ready = self->data->readyFetchKeys;
	while (!ready.empty()) {
		Promise<CacheInjectionInfo*> fetch = ready.back();
		ready.pop_back();
		fetch.send(&self->batch);
	}
}
CrustaceanOutcome crustacean_cache_pull_start_applying(CrustaceanCachePull* self) {
	return attempted([&] {
		self->data->debug_inApplyUpdate = true;
		if (EXPENSIVE_VALIDATION) {
			self->data->data().atLatest().validate();
		}
		validate(self->data);
	});
}
size_t crustacean_cache_pull_changes(CrustaceanCachePull* self) {
	return self->batch.changes.size();
}
CrustaceanOutcome crustacean_cache_pull_apply_change(CrustaceanCachePull* self, size_t index) {
	return attempted([&] {
		VerUpdateRef const& change = self->batch.changes[index];
		for (auto const& mutation : change.mutations) {
			TraceEvent("SCInjectedChanges", self->data->thisServerID).detail("Version", change.version);
			applyMutation(self->data->updater, self->data, mutation, change.version);
		}
		return uint64_t(change.mutations.size());
	});
}
void crustacean_cache_pull_start_messages(CrustaceanCachePull* self) {
	self->messages->setProtocolVersion(g_network->protocolVersion());
}
int64_t crustacean_cache_pull_message(CrustaceanCachePull* self) {
	return self->messages->hasMessage() ? self->messages->version().version : invalidVersion;
}
void crustacean_cache_pull_count_version(CrustaceanCachePull* self) {
	++self->data->counters.updateVersions;
}
CrustaceanOutcome crustacean_cache_pull_apply_message(CrustaceanCachePull* self, int64_t version) {
	return attempted([&] {
		StorageCacheData* data = self->data;
		ArenaReader& reader = *self->messages->reader();
		if (LogProtocolMessage::isNextIn(reader)) {
			skipMessage<LogProtocolMessage>(reader);
			data->logProtocol = reader.protocolVersion();
			self->messages->setProtocolVersion(data->logProtocol);
		} else if (!skipSpanContext(reader)) {
			MutationRef mutation;
			reader >> mutation;
			if (mutation.isEncrypted()) {
				mutation = mutation.decrypt(self->cipherKeys.get(), reader.arena(), BlobCipherMetrics::TLOG);
			}
			if (version != invalidVersion) {
				applyMutation(data->updater, data, mutation, version);
				data->counters.mutationBytes += mutation.totalSize();
				++data->counters.mutations;
				Counter& kind = mutation.type == MutationRef::SetValue     ? data->counters.setMutations
				                : mutation.type == MutationRef::ClearRange ? data->counters.clearRangeMutations
				                                                           : data->counters.atomicMutations;
				kind += mutation.type == MutationRef::SetValue || mutation.type == MutationRef::ClearRange ||
				        isAtomicOp((MutationRef::Type)mutation.type);
			} else {
				TraceEvent(SevError, "DiscardingPeekedData", data->thisServerID)
				    .detail("Mutation", mutation)
				    .detail("CursorVersion", self->messages->version().version)
				    .detail("DataVersion", data->version.get());
			}
		}
		self->messages->nextMessage();
	});
}
int64_t crustacean_cache_pull_end_of_messages(CrustaceanCachePull* self) {
	return self->messages->version().version - 1;
}
void crustacean_cache_pull_last_with_data(CrustaceanCachePull* self, int64_t version) {
	self->data->lastVersionWithData = version;
}
void crustacean_cache_pull_finish_applying(CrustaceanCachePull* self) {
	self->data->debug_inApplyUpdate = false;
}
int64_t crustacean_cache_pull_version(CrustaceanCachePull* self) {
	return self->data->version.get();
}
CrustaceanOutcome crustacean_cache_pull_publish(CrustaceanCachePull* self, int64_t version) {
	return attempted([&] {
		StorageCacheData* data = self->data;
		DEBUG_KEY_RANGE("SCUpdate", version, allKeys);
		data->mutableData().createNewVersion(version);
		StorageCacheUpdater::throwOtherError(data);
		data->version.set(version);
		data->peekVersion = version + 1;
		StorageCacheUpdater::throwOtherError(data);
		data->desiredOldestVersion.set(std::max<Version>(
		    data->version.get() - SERVER_KNOBS->MAX_READ_TRANSACTION_LIFE_VERSIONS, data->oldestVersion.get()));
	});
}
CrustaceanOutcome crustacean_cache_pull_check(CrustaceanCachePull* self) {
	return attempted([&] { validate(self->data); });
}
void crustacean_cache_pull_finish(CrustaceanCachePull* self) {
	StorageCacheData* data = self->data;
	data->lastTLogVersion = self->messages->getMaxKnownVersion();
	self->cursor->advanceTo(self->messages->version());
	data->versionLag = std::max<int64_t>(0, data->lastTLogVersion - data->version.get());
	if (self->cursor->version().version >= data->lastTLogVersion) {
		if (data->behind) {
			TraceEvent("StorageCacheNoLongerBehind", data->thisServerID)
			    .detail("CursorVersion", self->cursor->version().version)
			    .detail("TLogVersion", data->lastTLogVersion);
		}
		data->behind = false;
	}
}
void crustacean_cache_pull_report_failure(CrustaceanCachePull* self, CrustaceanOutcome outcome) {
	TraceEvent(SevDebug, "SCUpdateError", self->data->thisServerID).error(toError(outcome)).backtrace();
}
uint64_t crustacean_cache_pull_run(CrustaceanCachePull*, const uint64_t server[2], CrustaceanCompletion);
}

class CrustaceanCacheCompaction : NonCopyable {
public:
	explicit CrustaceanCacheCompaction(StorageCacheData* data) : data(data) {}

	StorageCacheData* const data;
	Promise<Void> inProgress;
};

extern "C" {
void crustacean_cache_compaction_drop(CrustaceanCacheCompaction* self) {
	delete self;
}
CrustaceanOperation* crustacean_cache_compaction_wanted(CrustaceanCacheCompaction* self) {
	return awaited(self->data->desiredOldestVersion.whenAtLeast(self->data->oldestVersion.get() + 1));
}
CrustaceanOperation* crustacean_cache_compaction_compact(CrustaceanCacheCompaction* self) {
	StorageCacheData* data = self->data;
	self->inProgress = Promise<Void>();
	data->compactionInProgress = self->inProgress.getFuture();
	const Version desired = data->desiredOldestVersion.get();
	const Future<Void> forgotten = data->mutableData().forgetVersionsBeforeAsync(desired, TaskPriority::CompactCache);
	data->oldestVersion.set(desired);
	return awaited(forgotten);
}
void crustacean_cache_compaction_finish(CrustaceanCacheCompaction* self) {
	self->inProgress.send(Void());
}
uint64_t crustacean_cache_compaction_run(CrustaceanCacheCompaction*, const uint64_t server[2], CrustaceanCompletion);
}

class CrustaceanCacheOpening : NonCopyable {
public:
	explicit CrustaceanCacheOpening(StorageCacheData* data) : data(data), transaction(data->cx) {
		privatized.type = MutationRef::SetValue;
	}

	void apply(KeyRef key, ValueRef custody, Version version) {
		privatized.param1 = key.withPrefix(systemKeys.begin, privatized.arena());
		privatized.param2 = custody;
		applyMutation(data->updater, data, privatized, version);
	}

	StorageCacheData* const data;
	Transaction transaction;
	RangeResult ranges;
	Standalone<MutationRef> privatized;
	const Value cached = storageCacheValue(std::vector<uint16_t>{ 0 });
	const Value uncached = storageCacheValue(std::vector<uint16_t>{});
};

extern "C" {
void crustacean_cache_opening_drop(CrustaceanCacheOpening* self) {
	delete self;
}
CrustaceanOperation* crustacean_cache_opening_read(CrustaceanCacheOpening* self) {
	self->transaction.setOption(FDBTransactionOptions::READ_LOCK_AWARE);
	self->transaction.setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
	return awaited(map(self->transaction.getRange(storageCacheKeys, CLIENT_KNOBS->TOO_MANY),
	                   [self](RangeResult const& ranges) {
		                   self->ranges = ranges;
		                   return Void();
	                   }));
}
CrustaceanOutcome crustacean_cache_opening_apply(CrustaceanCacheOpening* self) {
	return attempted([&] {
		ASSERT(!self->ranges.more);
		const Version version = self->transaction.getReadVersion().get();
		bool isCached = false;
		KeyRef begin;
		for (const auto& boundary : self->ranges) {
			ASSERT(isCached == (boundary.value == self->uncached));
			isCached = boundary.value == self->cached;
			begin = isCached ? boundary.key : begin;
			self->apply(begin, isCached ? serverKeysTrue : serverKeysFalse, version);
		}
		self->data->peekVersion = version + 1;
	});
}
CrustaceanOperation* crustacean_cache_opening_retry(CrustaceanCacheOpening* self, CrustaceanOutcome outcome) {
	return awaited(self->transaction.onError(toError(outcome)));
}
void crustacean_cache_opening_fail(CrustaceanCacheOpening*, CrustaceanOutcome outcome) {
	TraceEvent(SevError, "SCStartUpFailed").error(toError(outcome));
}
uint64_t crustacean_cache_opening_run(CrustaceanCacheOpening*, CrustaceanCompletion);
}

class CrustaceanCacheRegistration : NonCopyable {
public:
	CrustaceanCacheRegistration(StorageCacheData* data, StorageServerInterface const& interface)
	  : interface(interface), transaction(data->cx), key(storageCacheServerKey(interface.id())) {}

	const StorageServerInterface interface;
	Transaction transaction;
	const Key key;
	Optional<Value> found;
};

extern "C" {
void crustacean_cache_registration_drop(CrustaceanCacheRegistration* self) {
	delete self;
}
CrustaceanOperation* crustacean_cache_registration_look_up(CrustaceanCacheRegistration* self) {
	self->transaction.setOption(FDBTransactionOptions::LOCK_AWARE);
	self->transaction.setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
	return awaited(map(self->transaction.get(self->key), [self](Optional<Value> const& found) {
		self->found = found;
		return Void();
	}));
}
uint32_t crustacean_cache_registration_registration(CrustaceanCacheRegistration* self) {
	return !self->found.present();
}
CrustaceanOperation* crustacean_cache_registration_register(CrustaceanCacheRegistration* self) {
	self->transaction.set(self->key, storageCacheServerValue(self->interface));
	return awaited(self->transaction.commit());
}
void crustacean_cache_registration_reset(CrustaceanCacheRegistration* self) {
	self->transaction.reset();
}
CrustaceanOperation* crustacean_cache_registration_retry(CrustaceanCacheRegistration* self,
                                                         CrustaceanOutcome outcome) {
	return awaited(self->transaction.onError(toError(outcome)));
}
uint64_t crustacean_cache_registration_run(CrustaceanCacheRegistration*,
                                           const uint64_t server[2],
                                           CrustaceanCompletion);
}

class CrustaceanCacheDesk : NonCopyable {
public:
	CrustaceanCacheDesk(StorageServerInterface const& interface,
	                    uint16_t id,
	                    Reference<AsyncVar<ServerDBInfo> const> db)
	  : interface(interface), data(interface.id(), id, db), actors(false), updater(data.lastVersionWithData) {
		data.updater = &updater;
		data.ck = cacheKeysPrefixFor(id).withPrefix(systemKeys.begin);
	}

	const StorageServerInterface interface;
	StorageCacheData data;
	ActorCollection actors;
	StorageCacheUpdater updater;
	Optional<GetValueRequest> value;
	Optional<GetKeyRequest> key;
	Optional<GetKeyValuesRequest> range;
	Optional<OverlappingChangeFeedsRequest> feeds;
	Optional<WatchValueRequest> watchValue;
	Optional<GetShardStateRequest> shardState;
	Optional<StorageQueuingMetricsRequest> queuingMetrics;
	Optional<ReplyPromise<KeyValueStoreType>> storeType;
	Optional<GetMappedKeyValuesRequest> mappedRange;
	Optional<WaitMetricsRequest> waitMetrics;
	Optional<SplitMetricsRequest> splitMetrics;
	Optional<GetStorageMetricsRequest> metrics;
	Optional<ReadHotSubRangeRequest> hotRanges;
	Optional<SplitRangeRequest> splitPoints;
	Optional<GetKeyValuesStreamRequest> rangeStream;
	Optional<ChangeFeedStreamRequest> feedStream;
	Optional<ChangeFeedPopRequest> feedPop;
	Optional<ChangeFeedVersionUpdateRequest> feedVersionUpdate;
};

template <class T, bool IsPublic>
CrustaceanOperation* arriving(RequestStream<T, IsPublic> const& stream, Optional<T>& target) {
	return new CrustaceanIncoming<T>(stream.getFuture(), target);
}
template <class T>
T taken(Optional<T>& arrived) {
	return std::exchange(arrived, Optional<T>()).get();
}

extern "C" {
void crustacean_cache_desk_drop(CrustaceanCacheDesk* self) {
	delete self;
}
CrustaceanOperation* crustacean_cache_desk_opened(CrustaceanCacheDesk* self) {
	StorageCacheData* data = &self->data;
	self->actors.add(waitFailureServer(self->interface.waitFailure.getFuture()));
	self->actors.add(data->counters.cc.traceCounters("CacheMetrics",
	                                                 data->thisServerID,
	                                                 SERVER_KNOBS->STORAGE_LOGGING_DELAY,
	                                                 data->thisServerID.toString() + "/CacheMetrics"));
	return awaited(CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_cache_opening_run(new CrustaceanCacheOpening(data), completion);
	}));
}
void crustacean_cache_desk_start(CrustaceanCacheDesk* self) {
	StorageCacheData* data = &self->data;
	self->actors.add(runForCache(data, [&](const uint64_t* server, CrustaceanCompletion completion) {
		return crustacean_cache_compaction_run(new CrustaceanCacheCompaction(data), server, completion);
	}));
	self->actors.add(runForCache(data, [&](const uint64_t* server, CrustaceanCompletion completion) {
		return crustacean_cache_pull_run(new CrustaceanCachePull(data), server, completion);
	}));
	self->actors.add(runForCache(data, [&](const uint64_t* server, CrustaceanCompletion completion) {
		return crustacean_cache_registration_run(
		    new CrustaceanCacheRegistration(data, self->interface), server, completion);
	}));
	self->actors.add(traceRole(Role::STORAGE_CACHE, self->interface.id()));
	data->coreStarted.send(Void());
}
void crustacean_cache_desk_count_turn(CrustaceanCacheDesk* self) {
	++self->data.counters.loops;
}
CrustaceanOperation* crustacean_cache_desk_asked(CrustaceanCacheDesk* self, uint32_t question) {
	StorageServerInterface const& interface = self->interface;
	switch (question) {
	case 0:
		return arriving(interface.getValue, self->value);
	case 1:
		return arriving(interface.watchValue, self->watchValue);
	case 2:
		return arriving(interface.getKey, self->key);
	case 3:
		return arriving(interface.getKeyValues, self->range);
	case 4:
		return arriving(interface.getShardState, self->shardState);
	case 5:
		return arriving(interface.getQueuingMetrics, self->queuingMetrics);
	case 6:
		return arriving(interface.getKeyValueStoreType, self->storeType);
	case 7:
		return arriving(interface.getMappedKeyValues, self->mappedRange);
	case 8:
		return arriving(interface.waitMetrics, self->waitMetrics);
	case 9:
		return arriving(interface.splitMetrics, self->splitMetrics);
	case 10:
		return arriving(interface.getStorageMetrics, self->metrics);
	case 11:
		return arriving(interface.getReadHotRanges, self->hotRanges);
	case 12:
		return arriving(interface.getRangeSplitPoints, self->splitPoints);
	case 13:
		return arriving(interface.getKeyValuesStream, self->rangeStream);
	case 14:
		return arriving(interface.changeFeedStream, self->feedStream);
	case 15:
		return arriving(interface.overlappingChangeFeeds, self->feeds);
	case 16:
		return arriving(interface.changeFeedPop, self->feedPop);
	default:
		return arriving(interface.changeFeedVersionUpdate, self->feedVersionUpdate);
	}
}
CrustaceanOutcome crustacean_cache_desk_answer(CrustaceanCacheDesk* self, uint32_t question) {
	return attempted([&] {
		switch (question) {
		case 0:
			self->actors.add(getValueQ(&self->data, taken(self->value)));
			break;
		case 2:
			self->actors.add(getKey(&self->data, taken(self->key)));
			break;
		case 3:
			self->actors.add(getKeyValues(&self->data, taken(self->range)));
			break;
		case 15:
			taken(self->feeds).reply.sendError(broken_promise());
			break;
		default:
			ASSERT(false);
		}
	});
}
CrustaceanOperation* crustacean_cache_desk_failed(CrustaceanCacheDesk* self) {
	return awaited(self->actors.getResult());
}
uint64_t crustacean_cache_desk_run(CrustaceanCacheDesk*, CrustaceanCompletion);
}

Future<Void> storageCacheServer(StorageServerInterface const& interface,
                                uint16_t const& id,
                                Reference<AsyncVar<ServerDBInfo> const> const& db) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_cache_desk_run(new CrustaceanCacheDesk(interface, id, db), completion);
	});
}
