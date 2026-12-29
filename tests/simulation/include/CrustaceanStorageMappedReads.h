#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanStorageReads.h"

struct CrustaceanStorageMapping {
	double indexShare;
	size_t parallel;
	uint32_t perRow;
};

class CrustaceanStorageMappedRead final : public CrustaceanStorageRead<GetMappedKeyValuesRequest> {
public:
	using CrustaceanStorageRead::CrustaceanStorageRead;

	void count(CrustaceanStorageSubject) override { ++data->counters.getMappedRangeQueries; }
	CrustaceanOutcome refuse(CrustaceanOutcome refusal) override { return refuseWithPenalty(refusal); }
	void leave(int64_t bytes, int64_t farthestOffset) override {
		++data->counters.finishedGetMappedRangeQueries;
		leaveAfter(data->counters.mappedRangeSample, bytes, farthestOffset);
	}
	void admitEnds(KeyRef begin, KeyRef end) override {
		if (!request.tenantInfo.hasTenant() &&
		    (data->db->get().client.tenantMode == TenantMode::REQUIRED ||
		     rangeIntersectsAnyTenant(data->tenantMap, KeyRangeRef(begin, end), request.version))) {
			throw tenant_name_required();
		}
	}

	struct Lookup {
		Key mapped;
		double since;
		bool isRange;
		GetValueReqAndResultRef value;
		GetRangeReqAndResultRef range;
		MappedKeyValueRef row;
		std::unique_ptr<Transaction> transaction;

		double elapsed() const { return g_network->timer() - since; }
	};

	Transaction& open(Lookup& lookup) {
		*lookup.transaction = Transaction(data->cx,
		                                  request.tenantInfo.hasTenant()
		                                      ? makeReference<Tenant>(request.tenantInfo.tenantId)
		                                      : Optional<Reference<Tenant>>());
		lookup.transaction->setVersion(result.version);
		return *lookup.transaction;
	}
	void takeValue(Lookup& lookup, Optional<Value> const& value) {
		copyOptionalValue(&result.arena, lookup.value, value);
	}
	Future<uint32_t> askValueHere(Lookup& lookup) {
		GetValueRequest asked(request.spanContext,
		                      request.tenantInfo,
		                      lookup.mapped,
		                      result.version,
		                      request.tags,
		                      request.options,
		                      VersionVector());
		data->actors.add(getValueQ(data, asked));
		return map(asked.reply.getFuture(), [this, &lookup](GetValueReply const& reply) {
			const bool isFound = !reply.error.present();
			if (isFound) {
				++data->counters.quickGetValueHit;
				takeValue(lookup, reply.value);
				data->counters.mappedRangeLocalSample.addMeasurement(lookup.elapsed());
			}
			return uint32_t(!isFound);
		});
	}
	Future<uint32_t> askRangeHere(Lookup& lookup) {
		GetKeyValuesRequest asked;
		asked.spanContext = request.spanContext;
		asked.options = request.options;
		asked.arena = result.arena;
		asked.begin = lookup.range.begin;
		asked.end = lookup.range.end;
		asked.version = result.version;
		asked.tenantInfo = request.tenantInfo;
		asked.limit = SERVER_KNOBS->QUICK_GET_KEY_VALUES_LIMIT;
		asked.limitBytes = SERVER_KNOBS->QUICK_GET_KEY_VALUES_LIMIT_BYTES;
		asked.tags = request.tags;
		asked.ssLatestCommitVersions = VersionVector();
		data->actors.add(getKeyValuesQ(data, asked));
		return map(asked.reply.getFuture(), [this, &lookup](GetKeyValuesReply const& reply) {
			const bool isFound = !reply.error.present();
			if (isFound) {
				++data->counters.quickGetKeyValuesHit;
				result.arena.dependsOn(reply.arena);
				lookup.range.result = RangeResultRef(reply.data, reply.more);
				data->counters.mappedRangeLocalSample.addMeasurement(lookup.elapsed());
				mark("storageserver.quickGetKeyValues.AfterLocalFetch");
			}
			return uint32_t(!isFound);
		});
	}
	Future<Void> askValueElsewhere(Lookup& lookup) {
		Transaction& transaction = open(lookup);
		transaction.trState->taskID = TaskPriority::DefaultPromiseEndpoint;
		return map(transaction.get(lookup.value.key, Snapshot::True), [this, &lookup](Optional<Value> const& value) {
			takeValue(lookup, value);
			data->counters.mappedRangeRemoteSample.addMeasurement(lookup.elapsed());
			return Void();
		});
	}
	Future<Void> askRangeElsewhere(Lookup& lookup) {
		Transaction& transaction = open(lookup);
		if (options.present() && options.get().debugID.present()) {
			transaction.debugTransaction(options.get().debugID.get());
		}
		transaction.trState->taskID = TaskPriority::DefaultPromiseEndpoint;
		return map(transaction.getRange(
		               prefixRange(lookup.mapped), GetRangeLimits::ROW_LIMIT_UNLIMITED, Snapshot::True),
		           [this, &lookup](RangeResult const& found) {
			           result.arena.dependsOn(found.arena());
			           lookup.range.result = found;
			           data->counters.mappedRangeRemoteSample.addMeasurement(lookup.elapsed());
			           mark("storageserver.quickGetKeyValues.AfterRemoteFetch");
			           return Void();
		           });
	}

	GetKeyValuesReply input;
	GetMappedKeyValuesReply result;
	std::vector<Lookup> lookups;
};

extern "C" {
CrustaceanStorageMapping crustacean_storage_mapped_mapping(CrustaceanStorageMappedRead*) {
	return { SERVER_KNOBS->FRACTION_INDEX_BYTELIMIT_PREFETCH,
		     size_t(SERVER_KNOBS->MAX_PARALLEL_QUICK_GET_VALUE),
		     SERVER_KNOBS->STRICTLY_ENFORCE_BYTE_LIMIT };
}
CrustaceanKey crustacean_storage_mapped_mapper(CrustaceanStorageMappedRead* read) {
	return toCrustacean(read->request.mapper);
}
void crustacean_storage_mapped_report_untupled(CrustaceanStorageMappedRead*, uint32_t untupled, CrustaceanKey text) {
	const Error error = invalid_tuple_data_type();
	if (untupled == 0) {
		TraceEvent("MapperNotTuple").error(error).detail("Mapper", toRef(text));
	} else if (untupled == 1) {
		TraceEvent("KeyNotTuple").error(error).detail("Key", toRef(text).printable());
	} else {
		TraceEvent("ValueNotTuple").error(error).detail("Value", toRef(text).printable());
	}
}
void crustacean_storage_mapped_receive(CrustaceanStorageMappedRead* read,
                                       CrustaceanStorageTray* tray,
                                       size_t parallel) {
	read->input = tray->reply;
	read->result.version = read->input.version;
	read->result.cached = read->input.cached;
	read->result.arena.dependsOn(read->input.arena);
	read->result.data.reserve(read->result.arena, read->input.data.size());
	read->lookups.resize(std::min<size_t>(read->input.data.size(), parallel));
}
void crustacean_storage_mapped_clear(CrustaceanStorageMappedRead* read, size_t place) {
	read->lookups[place].row.key = ""_sr;
	read->lookups[place].row.value = ""_sr;
}
CrustaceanOutcome crustacean_storage_mapped_begin(CrustaceanStorageMappedRead* read,
                                                  size_t place,
                                                  uint32_t isRange,
                                                  CrustaceanKey mapped) {
	return attempted([&] {
		auto& lookup = read->lookups[place];
		Arena& arena = read->result.arena;
		lookup.mapped = Key(toRef(mapped));
		arena.dependsOn(lookup.mapped.arena());
		lookup.since = g_network->timer();
		lookup.transaction = std::make_unique<Transaction>();
		lookup.isRange = isRange;
		if (isRange) {
			lookup.range = GetRangeReqAndResultRef();
			lookup.range.begin = firstGreaterOrEqual(KeyRef(arena, lookup.mapped));
			lookup.range.end = firstGreaterOrEqual(strinc(lookup.mapped, arena));
			read->mark("storageserver.quickGetKeyValues.Before");
		} else {
			lookup.value = GetValueReqAndResultRef();
			lookup.value.key = lookup.mapped;
		}
	});
}
uint32_t crustacean_storage_mapped_whereabouts(CrustaceanStorageMappedRead* read, size_t place) {
	auto const& lookup = read->lookups[place];
	return !lookup.isRange && !read->data->shards.at(lookup.mapped).isReadable();
}
CrustaceanOperation* crustacean_storage_mapped_ask_here(CrustaceanStorageMappedRead* read, size_t place) {
	auto& lookup = read->lookups[place];
	return awaited(guarded([&] { return lookup.isRange ? read->askRangeHere(lookup) : read->askValueHere(lookup); }));
}
CrustaceanOperation* crustacean_storage_mapped_ask_elsewhere(CrustaceanStorageMappedRead* read, size_t place) {
	auto& lookup = read->lookups[place];
	auto& counters = read->data->counters;
	++(lookup.isRange ? counters.quickGetKeyValuesMiss : counters.quickGetValueMiss);
	const bool isAllowed = lookup.isRange ? SERVER_KNOBS->QUICK_GET_KEY_VALUES_FALLBACK
	                                      : SERVER_KNOBS->QUICK_GET_VALUE_FALLBACK;
	return isAllowed ? awaited(guarded([&] {
		return lookup.isRange ? read->askRangeElsewhere(lookup) : read->askValueElsewhere(lookup);
	}))
	                 : nullptr;
}
void crustacean_storage_mapped_finish(CrustaceanStorageMappedRead* read, size_t place, size_t row) {
	auto& lookup = read->lookups[place];
	if (lookup.isRange) {
		lookup.row.key = read->input.data[row].key;
		lookup.row.value = read->input.data[row].value;
		lookup.row.reqAndResult = lookup.range;
	} else {
		lookup.row.reqAndResult = lookup.value;
	}
}
void crustacean_storage_mapped_end(CrustaceanStorageMappedRead* read, size_t place) {
	read->lookups[place].transaction.reset();
}
int32_t crustacean_storage_mapped_take(CrustaceanStorageMappedRead* read, size_t place, size_t row) {
	auto const& lookup = read->lookups[place];
	read->result.data.push_back(read->result.arena, lookup.row);
	const int found = lookup.isRange ? lookup.range.result.expectedSize() : lookup.value.expectedSize();
	return sizeof(KeyValueRef) + read->input.data[row].expectedSize() + found;
}
void crustacean_storage_mapped_conclude(CrustaceanStorageMappedRead* read, size_t taken, uint32_t more) {
	auto& rows = read->result.data;
	if (taken > 0) {
		rows[0].key = read->input.data[0].key;
		rows[0].value = read->input.data[0].value;
		rows.back().key = read->input.data[taken - 1].key;
		rows.back().value = read->input.data[taken - 1].value;
	}
	read->result.more = more;
}
void crustacean_storage_mapped_report_failure(CrustaceanStorageMappedRead*, CrustaceanOutcome fault) {
	TraceEvent("MapError").error(toError(fault));
}
void crustacean_storage_mapped_tally_mapped(CrustaceanStorageMappedRead* read, size_t rows, int64_t bytes) {
	auto& counters = read->data->counters;
	counters.getMappedRangeBytesQueried += bytes;
	counters.finishedGetMappedRangeSecondaryQueries += rows;
	if (rows == 0) {
		++counters.emptyQueries;
	}
}
void crustacean_storage_mapped_answer(CrustaceanStorageMappedRead* read) {
	read->result.penalty = read->data->getPenalty();
	read->request.reply.send(read->result);
}
void crustacean_storage_mapped_answer_empty(CrustaceanStorageMappedRead* read, int64_t version) {
	GetMappedKeyValuesReply none;
	none.version = version;
	none.more = false;
	none.penalty = read->data->getPenalty();
	read->request.reply.send(none);
}
uint64_t crustacean_storage_mapped_run(CrustaceanStorageVisit*, CrustaceanStorageSelected, CrustaceanCompletion);
}

Future<Void> getMappedKeyValuesQ(StorageServer* data, GetMappedKeyValuesRequest const& request) {
	getCurrentLineage()->modify(&TransactionLineage::txID) = request.spanContext.traceID;
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_mapped_run(
		    new CrustaceanStorageMappedRead(data, request),
		    { toStorageSelector(request.begin), toStorageSelector(request.end), { request.limit, request.limitBytes } },
		    completion);
	});
}
