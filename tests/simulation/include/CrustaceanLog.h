#pragma once
#include "CrustaceanDiskQueue.h"
#include "CrustaceanSignals.h"
#include "fdbclient/IKeyValueStore.h"
#include "fdbrpc/Stats.h"
#include "fdbserver/LogSystem.h"
#include "fdbserver/TLogInterface.h"

struct CrustaceanLogHandle;
struct CrustaceanGenerationHandle;
struct CrustaceanWork;

enum class CrustaceanMeter : int32_t { BytesInput, BytesDurable, EmptyPeeks, NonEmptyPeeks, BlockingPeeks, BlockingPeekTimeouts };

enum class CrustaceanMilestone : int32_t { Spilled, DurablySpilled, Version, QueueCommitted };

class CrustaceanStation {
public:
	virtual ~CrustaceanStation() {}
	virtual void count(CrustaceanMeter, int64_t amount) = 0;
	virtual VersionMetricHandle& metric(CrustaceanMilestone) = 0;
	virtual void measureBlocking(Tag tag, double seconds) = 0;
	virtual void adopt(Future<Void> work) = 0;
	virtual void popRouters(Version version, Version knownCommitted) = 0;
	virtual bool isRemoved() const = 0;
	virtual void end() = 0;
	virtual Reference<ILogSystem> currentLogSystem() const = 0;
};

class CrustaceanFacility {
public:
	virtual ~CrustaceanFacility() {}
	virtual Future<Void> commitQueue() = 0;
	virtual void adopt(Future<Void> work) = 0;
};

enum class CrustaceanPace : int32_t { Hurried, Unhurried };
enum class CrustaceanMoment : int32_t { Dequeued, Applying, Applied, Slow, Durable };
enum class CrustaceanNovelty : int32_t { New, Repeated };
enum class CrustaceanAdmission : int32_t { Refused, Granted };

class CrustaceanCommitter {
public:
	virtual ~CrustaceanCommitter() {}
	virtual StringRef messages() const = 0;
	virtual void witness(CrustaceanMoment) = 0;
	virtual void answer(Version knownCommitted, CrustaceanNovelty) = 0;
	virtual void refuse(const Error&) = 0;
};

struct CrustaceanLogTag {
	int32_t locality;
	uint32_t id;

	CrustaceanLogTag() = default;
	CrustaceanLogTag(Tag tag) : locality(tag.locality), id(tag.id) {}
	operator Tag() const { return Tag(locality, id); }
};
struct CrustaceanLogTags {
	const CrustaceanLogTag* first;
	size_t count;
};
struct CrustaceanVersionList {
	const Version* first;
	size_t count;
};
struct CrustaceanLogTuning {
	int64_t entryBytes, blockBytes;
	double blockOverheadFactor;
	int64_t largestMessage, referenceBatchBytes, replyBytes;
	double longestCreation;
	int64_t popBatch, tracedPopLag, peekedBatches, peekMemory, routerReads, peekWindow, loggedPeeks;
	double peekDelay, emptyPeekInterval, blockingPeekTimeout, sessionExpiry, sessionLoggingDelay;
	int64_t hardLimit, longestBacklog, spillThreshold, spillBytes, versionsInFlight, cachedVersions, recoveryMemory;
	double erraticRecoveryMemory, spillInterval, erraticSpillInterval, longestPull, longestPopPause;
	int32_t popTracing, versionVector;
};
struct CrustaceanLogOptions {
	uint64_t id[2];
	IKeyValueStore* store;
	const CrustaceanQueue* queue;
	CrustaceanFacility* facility;
	CrustaceanLogTuning tuning;
};
struct CrustaceanGenerationOptions {
	uint64_t id[2];
	int32_t routerTags, stateTags;
	CrustaceanLogTags tags;
	int32_t spillByReference;
	uint64_t protocol;
};
struct CrustaceanBalance {
	int64_t input, durable;
};
struct CrustaceanMarks {
	Version queueCommitting, knownCommitted, durableKnownCommitted, leastKnownCommitted, queuePopped, leastPopped,
	    spilled, durablySpilled, unrecoveredBefore, recoveredAt, recoveryTransaction;
	uint64_t recoveryCount;
	int8_t locality;
	bool initialized;
};
struct CrustaceanHarvest;
struct CrustaceanLogPeek {
	CrustaceanLogTag tag;
	Version begin;
	int32_t refuseIfBlocked, spilledOnly;
	uint64_t session[2];
	int32_t number;
};
struct CrustaceanPeekReply {
	Version begin, end, popped, latest, leastKnownCommitted;
	int32_t spilledOnly;
	size_t length;
	const CrustaceanHarvest* messages;

	TLogPeekReply toReply() const;
};
class CrustaceanPeekReceiver {
public:
	virtual ~CrustaceanPeekReceiver() {}
	virtual Future<Void> ready() = 0;
	virtual void send(const TLogPeekReply&) = 0;
	virtual void end(const Error&) = 0;
	virtual NetworkAddress peer() const = 0;
};
class CrustaceanPeekCaller {
public:
	virtual ~CrustaceanPeekCaller() {}
	virtual void answer(const TLogPeekReply&) = 0;
	virtual void refuse(const Error&) = 0;
};
struct CrustaceanSubmission {
	Version previous, version, knownCommitted, leastKnownCommitted;
};
struct CrustaceanLegacy {
	Version start, recoverAt;
	CrustaceanLogTags tags;
	CrustaceanVersionList olderGenerations;
};

extern "C" {
uint64_t crustacean_work_start(CrustaceanWork*, CrustaceanCompletion);

CrustaceanLogHandle* crustacean_log_open(CrustaceanLogOptions);
void crustacean_log_close(CrustaceanLogHandle*);
CrustaceanBalance* crustacean_log_bytes(CrustaceanLogHandle*);
CrustaceanBalance* crustacean_log_overhead(CrustaceanLogHandle*);
void crustacean_log_enroll(const CrustaceanLogHandle*, const CrustaceanGenerationHandle*);
size_t crustacean_log_remove(const CrustaceanLogHandle*, const CrustaceanGenerationHandle*);
void crustacean_log_append_to_pop(const CrustaceanLogHandle*, const CrustaceanGenerationHandle*);
void crustacean_log_append_to_spill(const CrustaceanLogHandle*, const CrustaceanGenerationHandle*);
uint64_t crustacean_log_maintain(const CrustaceanLogHandle*, CrustaceanCompletion);
uint64_t crustacean_log_check_empty(const CrustaceanLogHandle*, CrustaceanCompletion);
uint64_t crustacean_log_found(const CrustaceanLogHandle*, CrustaceanCompletion);
uint64_t crustacean_log_write(const CrustaceanLogHandle*, CrustaceanKey key, CrustaceanKey value, CrustaceanCompletion);
int64_t* crustacean_log_volatile_bytes(CrustaceanLogHandle*);
uint64_t crustacean_generation_found(const CrustaceanGenerationHandle*, CrustaceanCompletion);
void crustacean_log_announce(const CrustaceanLogHandle*);
uint64_t crustacean_log_commit_queue(const CrustaceanLogHandle*, CrustaceanCompletion);
void crustacean_log_recover(const CrustaceanLogHandle*, Version);
void crustacean_log_terminate(const CrustaceanLogHandle*);
int64_t* crustacean_log_peek_streams(CrustaceanLogHandle*);
int64_t crustacean_log_peek_memory(const CrustaceanLogHandle*);
int64_t crustacean_log_stalled_peeks(const CrustaceanLogHandle*);

CrustaceanGenerationHandle* crustacean_generation_open(const CrustaceanLogHandle*,
                                                       CrustaceanStation*,
                                                       CrustaceanGenerationOptions);
void crustacean_generation_retain(const CrustaceanGenerationHandle*);
void crustacean_generation_release(const CrustaceanGenerationHandle*);
CrustaceanMarks* crustacean_generation_marks(CrustaceanGenerationHandle*);
const CrustaceanMarkHandle* crustacean_generation_version(const CrustaceanGenerationHandle*);
const CrustaceanMarkHandle* crustacean_generation_queue_committed(const CrustaceanGenerationHandle*);
uint64_t crustacean_generation_lock(const CrustaceanGenerationHandle*, CrustaceanCompletion);
void crustacean_generation_retire(const CrustaceanGenerationHandle*);
void crustacean_generation_depart(const CrustaceanGenerationHandle*);
const CrustaceanSignalHandle* crustacean_generation_stopped(const CrustaceanGenerationHandle*);
const CrustaceanSignalHandle* crustacean_generation_recovered(const CrustaceanGenerationHandle*);
CrustaceanLogTag crustacean_generation_least_popped_tag(const CrustaceanGenerationHandle*);
void crustacean_generation_inherit(const CrustaceanGenerationHandle*, CrustaceanLegacy);
void crustacean_generation_catch_up(const CrustaceanGenerationHandle*, Version to);
uint64_t crustacean_generation_await_progress(const CrustaceanGenerationHandle*, Version known, CrustaceanCompletion);
void crustacean_generation_interrupt_commits(const CrustaceanGenerationHandle*);
const CrustaceanSignalHandle* crustacean_generation_committing(const CrustaceanGenerationHandle*);
uint64_t crustacean_generation_commit(const CrustaceanGenerationHandle*,
                                      CrustaceanSubmission,
                                      CrustaceanCommitter*,
                                      CrustaceanCompletion);
uint64_t crustacean_generation_expire_sessions(const CrustaceanGenerationHandle*, CrustaceanCompletion);
uint64_t crustacean_generation_log_sessions(const CrustaceanGenerationHandle*, CrustaceanCompletion);
uint64_t crustacean_generation_peek(const CrustaceanGenerationHandle*,
                                    CrustaceanLogPeek,
                                    CrustaceanPeekCaller*,
                                    CrustaceanCompletion);
uint64_t crustacean_generation_stream_peeks(const CrustaceanGenerationHandle*,
                                            CrustaceanLogPeek,
                                            CrustaceanPeekReceiver*,
                                            CrustaceanCompletion);
void crustacean_harvest_copy(const CrustaceanHarvest*, uint8_t* into);
uint64_t crustacean_generation_pop(const CrustaceanGenerationHandle*, CrustaceanLogTag, Version to, CrustaceanCompletion);
CrustaceanAdmission crustacean_generation_close_pops(const CrustaceanGenerationHandle*, CrustaceanKey owner);
CrustaceanAdmission crustacean_generation_open_pops(const CrustaceanGenerationHandle*, CrustaceanKey owner);
uint64_t crustacean_generation_replay_pops(const CrustaceanGenerationHandle*, CrustaceanCompletion);
}

inline Error crustaceanCaught() {
	try {
		throw;
	} catch (Error& error) {
		return error;
	} catch (...) {
		return unknown_error();
	}
}

template <class Work>
CrustaceanOutcome crustaceanOutcome(Work work) {
	try {
		return { uint64_t(work()), CrustaceanState::Ready, 0, 0 };
	} catch (...) {
		Error error = crustaceanCaught();
		return { 0, CrustaceanState::Failed, uint16_t(error.code()), uint16_t(error.isInjectedFault()) };
	}
}

template <class Work>
CrustaceanOperation* crustaceanOperation(Work work) {
	try {
		return toOperation(work());
	} catch (...) {
		return toOperation(Future<Void>(crustaceanCaught()));
	}
}

template <class T, class Start, class... Arguments>
Future<T> crustaceanRun(Start start, Arguments... arguments) {
	return CrustaceanActor<T>::run([&](CrustaceanCompletion completion) { return start(arguments..., completion); });
}

template <class Reply>
class CrustaceanPeekReplier final : public CrustaceanPeekCaller {
public:
	explicit CrustaceanPeekReplier(Reply reply) : reply(reply) {}
	void answer(const TLogPeekReply& found) override { reply.send(found); }
	void refuse(const Error& error) override { reply.sendError(error); }

private:
	Reply reply;
};

CrustaceanLogOptions crustaceanLogOptions(UID id, IKeyValueStore* store, IDiskQueue* queue, CrustaceanFacility* facility);
CrustaceanLogHandle* crustaceanLog(UID id, IKeyValueStore* store, IDiskQueue* queue, CrustaceanFacility* facility);
std::vector<CrustaceanLogTag> crustaceanTags(const std::vector<Tag>&);
