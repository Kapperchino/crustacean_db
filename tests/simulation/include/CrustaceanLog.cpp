#include "CrustaceanLog.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/WorkerInterface.actor.h"
#include "fdbrpc/simulator.h"
#include "flow/actorcompiler.h"

CrustaceanLogOptions crustaceanLogOptions(UID id, IKeyValueStore* store, IDiskQueue* queue, CrustaceanFacility* facility) {
	auto diskQueue = dynamic_cast<CrustaceanDiskQueue*>(queue);
	ASSERT(diskQueue);
	return { { id.first(), id.second() },
	                             store,
	                             diskQueue->handle(),
	                             facility,
	                             { SERVER_KNOBS->VERSION_MESSAGES_ENTRY_BYTES_WITH_OVERHEAD,
	                               SERVER_KNOBS->TLOG_MESSAGE_BLOCK_BYTES,
	                               SERVER_KNOBS->TLOG_MESSAGE_BLOCK_OVERHEAD_FACTOR,
	                               SERVER_KNOBS->MAX_MESSAGE_SIZE,
	                               SERVER_KNOBS->TLOG_SPILL_REFERENCE_MAX_BYTES_PER_BATCH,
	                               SERVER_KNOBS->DESIRED_TOTAL_BYTES,
	                               SERVER_KNOBS->TLOG_MAX_CREATE_DURATION,
	                               SERVER_KNOBS->TLOG_POP_BATCH_SIZE,
	                               SERVER_KNOBS->TLOG_POPPED_VER_LAG_THRESHOLD_FOR_TLOGPOP_TRACE,
	                               SERVER_KNOBS->TLOG_SPILL_REFERENCE_MAX_BATCHES_PER_PEEK,
	                               SERVER_KNOBS->TLOG_SPILL_REFERENCE_MAX_PEEK_MEMORY_BYTES,
	                               SERVER_KNOBS->CONCURRENT_LOG_ROUTER_READS,
	                               SERVER_KNOBS->PARALLEL_GET_MORE_REQUESTS,
	                               SERVER_KNOBS->PEEK_LOGGING_AMOUNT,
	                               SERVER_KNOBS->TLOG_PEEK_DELAY,
	                               SERVER_KNOBS->PEEK_BATCHING_EMPTY_MSG ? SERVER_KNOBS->PEEK_BATCHING_EMPTY_MSG_INTERVAL
	                                                                     : -1.0,
	                               SERVER_KNOBS->BLOCKING_PEEK_TIMEOUT,
	                               SERVER_KNOBS->PEEK_TRACKER_EXPIRATION_TIME,
	                               SERVER_KNOBS->PEEK_LOGGING_DELAY,
	                               SERVER_KNOBS->TLOG_HARD_LIMIT_BYTES,
	                               SERVER_KNOBS->MAX_QUEUE_COMMIT_BYTES,
	                               SERVER_KNOBS->TLOG_SPILL_THRESHOLD,
	                               SERVER_KNOBS->REFERENCE_SPILL_UPDATE_STORAGE_BYTE_LIMIT,
	                               SERVER_KNOBS->MAX_VERSIONS_IN_FLIGHT,
	                               SERVER_KNOBS->MAX_CACHE_VERSIONS,
	                               SERVER_KNOBS->TLOG_RECOVER_MEMORY_LIMIT,
	                               SERVER_KNOBS->BUGGIFY_RECOVER_MEMORY_LIMIT,
	                               SERVER_KNOBS->TLOG_STORAGE_MIN_UPDATE_INTERVAL,
	                               SERVER_KNOBS->BUGGIFY_TLOG_STORAGE_MIN_UPDATE_INTERVAL,
	                               SERVER_KNOBS->TLOG_PULL_ASYNC_DATA_WARNING_TIMEOUT_SECS,
	                               SERVER_KNOBS->TLOG_IGNORE_POP_AUTO_ENABLE_DELAY,
	                               SERVER_KNOBS->ENABLE_DETAILED_TLOG_POP_TRACE,
	                               SERVER_KNOBS->ENABLE_VERSION_VECTOR } };
}

CrustaceanLogHandle* crustaceanLog(UID id, IKeyValueStore* store, IDiskQueue* queue, CrustaceanFacility* facility) {
	return crustacean_log_open(crustaceanLogOptions(id, store, queue, facility));
}

TLogPeekReply CrustaceanPeekReply::toReply() const {
	TLogPeekReply reply;
	uint8_t* copied = new (reply.arena) uint8_t[length];
	crustacean_harvest_copy(messages, copied);
	reply.messages = StringRef(copied, length);
	reply.end = end;
	reply.popped = popped == invalidVersion ? Optional<Version>() : Optional<Version>(popped);
	reply.maxKnownVersion = latest;
	reply.minKnownCommittedVersion = leastKnownCommitted;
	reply.begin = begin == invalidVersion ? Optional<Version>() : Optional<Version>(begin);
	reply.onlySpilled = spilledOnly;
	return reply;
}

std::vector<CrustaceanLogTag> crustaceanTags(const std::vector<Tag>& tags) {
	return std::vector<CrustaceanLogTag>(tags.begin(), tags.end());
}

struct CrustaceanRow {
	CrustaceanKey key, value;
};

static Standalone<StringRef> crustaceanRows(RangeResult result) {
	VectorRef<CrustaceanRow> found;
	found.reserve(result.arena(), result.size());
	for (const KeyValueRef& row : result) {
		found.push_back(result.arena(), CrustaceanRow{ toCrustacean(row.key), toCrustacean(row.value) });
	}
	return Standalone<StringRef>(
	    StringRef(reinterpret_cast<const uint8_t*>(found.begin()), found.size() * sizeof(CrustaceanRow)),
	    result.arena());
}

extern "C" {

void crustacean_station_destroy(CrustaceanStation* station) {
	delete station;
}
void crustacean_station_count(CrustaceanStation* station, CrustaceanMeter meter, int64_t amount) {
	station->count(meter, amount);
}
void crustacean_station_reach(CrustaceanStation* station, CrustaceanMilestone milestone, Version version) {
	station->metric(milestone) = version;
}
void crustacean_station_measure_blocking(CrustaceanStation* station, CrustaceanLogTag tag, double seconds) {
	station->measureBlocking(tag, seconds);
}
void crustacean_station_adopt(CrustaceanStation* station, CrustaceanWork* work) {
	station->adopt(crustaceanRun<Void>(crustacean_work_start, work));
}
void crustacean_station_pop_routers(CrustaceanStation* station, Version version, Version knownCommitted) {
	station->popRouters(version, knownCommitted);
}
void crustacean_station_end(CrustaceanStation* station) {
	station->end();
}
int32_t crustacean_station_is_removed(const CrustaceanStation* station) {
	return station->isRemoved();
}
int32_t crustacean_station_redirect(const CrustaceanStation* station,
                                    CrustaceanLogTag tag,
                                    Version to,
                                    Version* redirected) {
	Reference<ILogSystem> logSystem = station->currentLogSystem();
	if (!logSystem) {
		return 0;
	}
	if (!logSystem->hasPseudoLocality(tag.locality)) {
		return 1;
	}
	*redirected = logSystem->popPseudoLocalityTag(tag, to);
	return 2;
}

CrustaceanOperation* crustacean_facility_commit_queue(CrustaceanFacility* facility) {
	return toOperation(facility->commitQueue());
}
void crustacean_facility_adopt(CrustaceanFacility* facility, CrustaceanWork* work) {
	facility->adopt(crustaceanRun<Void>(crustacean_work_start, work));
}
CrustaceanPace crustacean_facility_pace(CrustaceanFacility*) {
	return g_network->isSimulated() && !g_simulator->speedUpSimulation ? CrustaceanPace::Unhurried
	                                                                   : CrustaceanPace::Hurried;
}


CrustaceanKey crustacean_committer_messages(const CrustaceanCommitter* committer) {
	return toCrustacean(committer->messages());
}
void crustacean_committer_witness(CrustaceanCommitter* committer, CrustaceanMoment moment) {
	committer->witness(moment);
}
void crustacean_committer_answer(CrustaceanCommitter* committer, Version knownCommitted, CrustaceanNovelty novelty) {
	committer->answer(knownCommitted, novelty);
}
void crustacean_committer_refuse(CrustaceanCommitter* committer, int32_t code) {
	committer->refuse(Error(code));
}
void crustacean_committer_destroy(CrustaceanCommitter* committer) {
	delete committer;
}

void crustacean_peek_answer(CrustaceanPeekCaller* caller, CrustaceanPeekReply reply) {
	caller->answer(reply.toReply());
}
void crustacean_peek_refuse(CrustaceanPeekCaller* caller, int32_t code) {
	caller->refuse(Error(code));
}
CrustaceanOperation* crustacean_receiver_ready(CrustaceanPeekReceiver* receiver) {
	return crustaceanOperation([=]() { return receiver->ready(); });
}
CrustaceanOutcome crustacean_receiver_send(CrustaceanPeekReceiver* receiver, CrustaceanPeekReply reply) {
	return crustaceanOutcome([=]() {
		receiver->send(reply.toReply());
		return 0;
	});
}
void crustacean_receiver_end(CrustaceanPeekReceiver* receiver, int32_t code) {
	receiver->end(Error(code));
}
Standalone<StringRef>* crustacean_receiver_peer(const CrustaceanPeekReceiver* receiver) {
	return new Standalone<StringRef>(receiver->peer().toString());
}
void crustacean_receiver_destroy(CrustaceanPeekReceiver* receiver) {
	delete receiver;
}
void crustacean_peek_destroy(CrustaceanPeekCaller* caller) {
	delete caller;
}

CrustaceanOutcome crustacean_rows_set(IKeyValueStore* store, CrustaceanKey key, CrustaceanKey value) {
	return crustaceanOutcome([=]() {
		store->set(KeyValueRef(toRef(key), toRef(value)));
		return 0;
	});
}
CrustaceanOutcome crustacean_rows_clear(IKeyValueStore* store, CrustaceanSpan range) {
	return crustaceanOutcome([=]() {
		store->clear(KeyRangeRef(toRef(range.begin), toRef(range.end)));
		return 0;
	});
}
CrustaceanOperation* crustacean_rows_commit(IKeyValueStore* store) {
	return crustaceanOperation([=]() { return store->commit(); });
}
CrustaceanOperation* crustacean_rows_commit_within(IKeyValueStore* store, double seconds, const char* activity) {
	return crustaceanOperation([=]() { return ioTimeoutError(store->commit(), seconds, activity); });
}
CrustaceanOperation* crustacean_rows_read(IKeyValueStore* store, CrustaceanKey key) {
	return crustaceanOperation([=]() {
		return map(store->readValue(toRef(key)), [](Optional<Value> value) {
			RangeResult result;
			if (value.present()) {
				result.push_back_deep(result.arena(), KeyValueRef(StringRef(), value.get()));
			}
			return crustaceanRows(result);
		});
	});
}
CrustaceanOperation* crustacean_rows_scan(IKeyValueStore* store, CrustaceanSpan range, int32_t rows, int32_t bytes) {
	return crustaceanOperation([=]() {
		return map(store->readRange(KeyRangeRef(toRef(range.begin), toRef(range.end)), rows, bytes), &crustaceanRows);
	});
}
}
