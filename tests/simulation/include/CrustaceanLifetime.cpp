#include "CrustaceanLifetime.h"

struct CrustaceanPerhapsKey {
	int32_t isPresent;
	CrustaceanKey key;
};

struct CrustaceanExpectation {
	int32_t isTriggered, isRead, isWritten;
	CrustaceanPerhapsKey read, written;
};

static CrustaceanPerhapsKey toPerhaps(const Optional<ValueRef>& value) {
	return { value.present(), toCrustacean(value.orDefault(StringRef())) };
}

extern "C" {
uint64_t crustacean_own_session_run_commit(CrustaceanSessionDesk*, CrustaceanCompletion);
uint64_t crustacean_own_session_run_retry(CrustaceanSessionDesk*, CrustaceanOutcome fault, CrustaceanCompletion);
uint64_t crustacean_own_flight_run(CrustaceanFlightDesk*, CrustaceanCompletion);
uint64_t crustacean_own_deadline_run(CrustaceanDeadlineDesk*, double end, double interval, CrustaceanCompletion);
uint64_t crustacean_own_watched_run(CrustaceanWatchedDesk*, CrustaceanCompletion);
uint64_t crustacean_own_passage_run(CrustaceanPassageDesk*, CrustaceanEnd, CrustaceanCompletion);
CrustaceanReaction crustacean_watch_reaction(const CrustaceanExpectation*, int32_t isKnown, CrustaceanPerhapsKey value);

void crustacean_own_session_drop(CrustaceanSessionDesk* desk) {
	delete desk;
}
int32_t crustacean_own_session_api_version(CrustaceanSessionDesk* desk) {
	return desk->apiVersion();
}
CrustaceanOperation* crustacean_own_session_interruption(CrustaceanSessionDesk* desk) {
	return toOperation(desk->interruption());
}
CrustaceanOutcome crustacean_own_session_interrupted(CrustaceanSessionDesk* desk) {
	const Optional<Error> error = desk->interrupted();
	return error.present() ? failed(error.get()) : CrustaceanOutcome{ 0, CrustaceanState::Ready, 0, 0 };
}
void crustacean_own_session_interrupt(CrustaceanSessionDesk* desk, CrustaceanOutcome fault) {
	desk->interrupt(toError(fault));
}
void crustacean_own_session_renew(CrustaceanSessionDesk* desk) {
	desk->renew();
}
void crustacean_own_session_begin_commit(CrustaceanSessionDesk* desk) {
	desk->beginCommit();
}
void crustacean_own_session_withdraw_commit(CrustaceanSessionDesk* desk) {
	desk->withdrawCommit();
}
CrustaceanOperation* crustacean_own_session_commit_special_keys(CrustaceanSessionDesk* desk) {
	const Optional<Future<Void>> work = desk->commitSpecialKeys();
	return work.present() ? toOperation(work.get()) : nullptr;
}
CrustaceanOperation* crustacean_own_session_reads_finished(CrustaceanSessionDesk* desk) {
	return toOperation(desk->readsFinished());
}
CrustaceanManner crustacean_own_session_manner(CrustaceanSessionDesk* desk) {
	return desk->manner();
}
void crustacean_own_session_stash_ranges(CrustaceanSessionDesk* desk) {
	desk->stashRanges();
}
CrustaceanOutcome crustacean_own_session_hand_over_writes(CrustaceanSessionDesk* desk) {
	return attempted([&] { desk->handOverWrites(); });
}
int32_t crustacean_own_session_loses_commit(CrustaceanSessionDesk* desk, CrustaceanManner manner) {
	return desk->losesCommit(manner);
}
void crustacean_own_session_lose_commit(CrustaceanSessionDesk* desk) {
	desk->loseCommit();
}
CrustaceanOperation* crustacean_own_session_commit(CrustaceanSessionDesk* desk) {
	return toOperation(desk->commit());
}
void crustacean_own_session_log_success(CrustaceanSessionDesk* desk) {
	desk->logSuccess();
}
void crustacean_own_session_start_over(CrustaceanSessionDesk* desk) {
	desk->startOver();
}
void crustacean_own_session_discard(CrustaceanSessionDesk* desk) {
	desk->discard();
}
void crustacean_own_session_complain(CrustaceanSessionDesk* desk, CrustaceanOutcome fault) {
	desk->complain(toError(fault));
}
CrustaceanRetries crustacean_own_session_retries(CrustaceanSessionDesk* desk) {
	return desk->retries();
}
void crustacean_own_session_keep_retries(CrustaceanSessionDesk* desk, int32_t made) {
	desk->keepRetries(made);
}
CrustaceanOperation* crustacean_own_session_recover(CrustaceanSessionDesk* desk, CrustaceanOutcome fault) {
	return toOperation(desk->recover(toError(fault)));
}
void crustacean_own_session_log_retry(CrustaceanSessionDesk* desk, CrustaceanOutcome fault) {
	desk->logRetry(toError(fault));
}

void crustacean_own_flight_drop(CrustaceanFlightDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_own_flight_read_version(CrustaceanFlightDesk* desk) {
	return toOperation(desk->readVersion());
}
void crustacean_own_flight_interrupt(CrustaceanFlightDesk* desk, CrustaceanOutcome fault) {
	desk->interrupt(toError(fault));
}
CrustaceanOperation* crustacean_own_flight_commit(CrustaceanFlightDesk* desk) {
	return toOperation(desk->commit());
}

void crustacean_own_deadline_drop(CrustaceanDeadlineDesk* desk) {
	delete desk;
}
void crustacean_own_deadline_interrupt(CrustaceanDeadlineDesk* desk, CrustaceanOutcome fault) {
	desk->interrupt(toError(fault));
}

void crustacean_own_watched_drop(CrustaceanWatchedDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_own_watched_read(CrustaceanWatchedDesk* desk) {
	return toOperation(desk->read());
}
void crustacean_own_watched_finish_reading(CrustaceanWatchedDesk* desk) {
	desk->finishReading();
}
CrustaceanOperation* crustacean_own_watched_interruption(CrustaceanWatchedDesk* desk) {
	return toOperation(desk->interruption());
}
CrustaceanOperation* crustacean_own_watched_triggered(CrustaceanWatchedDesk* desk) {
	return toOperation(desk->triggered());
}
void crustacean_own_watched_trigger(CrustaceanWatchedDesk* desk) {
	desk->trigger();
}
CrustaceanWatchSighting crustacean_own_watched_adopt(CrustaceanWatchedDesk* desk) {
	return desk->adopt();
}
CrustaceanOutcome crustacean_own_watched_watch(CrustaceanWatchedDesk* desk, CrustaceanOperation** operation) {
	return attempted([&] { *operation = toOperation(desk->watch()); });
}

void crustacean_own_passage_drop(CrustaceanPassageDesk* desk) {
	delete desk;
}
void crustacean_own_passage_last_key(CrustaceanPassageDesk* desk, CrustaceanCollector<CrustaceanKey> text) {
	const Key key = desk->lastKey();
	text(toCrustacean(key));
}
CrustaceanOperation* crustacean_own_passage_find_end(CrustaceanPassageDesk* desk) {
	return toOperation(desk->findEnd());
}
void crustacean_own_passage_move_end(CrustaceanPassageDesk* desk, CrustaceanKey end) {
	desk->moveEnd(toRef(end));
}
CrustaceanOperation* crustacean_own_passage_read(CrustaceanPassageDesk* desk) {
	return toOperation(desk->read());
}
size_t crustacean_own_passage_rows(CrustaceanPassageDesk* desk) {
	return desk->rows();
}
void crustacean_own_passage_key(CrustaceanPassageDesk* desk, size_t row, CrustaceanCollector<CrustaceanKey> text) {
	text(toCrustacean(desk->key(row)));
}
void crustacean_own_passage_keep(CrustaceanPassageDesk* desk, size_t row) {
	desk->keep(row);
}
}

Future<Void> crustaceanCommit(CrustaceanSessionDesk* desk) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_own_session_run_commit(desk, completion); });
}

Future<Void> crustaceanRetry(CrustaceanSessionDesk* desk, const Error& error) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_own_session_run_retry(desk, failed(error), completion); });
}

Future<Void> crustaceanFinishLostCommit(CrustaceanFlightDesk* desk) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_own_flight_run(desk, completion); });
}

Future<Void> crustaceanExpire(CrustaceanDeadlineDesk* desk, double end, double interval) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_own_deadline_run(desk, end, interval, completion); });
}

Future<Void> crustaceanWatch(CrustaceanWatchedDesk* desk) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_own_watched_run(desk, completion); });
}

Future<Void> crustaceanReadThrough(CrustaceanPassageDesk* desk, CrustaceanEnd end) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_own_passage_run(desk, end, completion); });
}

static CrustaceanPerhapsKey toPerhaps(const Optional<Optional<Value>>& value) {
	return toPerhaps(value.present() ? value.get().castTo<ValueRef>() : Optional<ValueRef>());
}

CrustaceanReaction crustaceanReaction(bool isTriggered,
                                      const Optional<Optional<Value>>& read,
                                      const Optional<Optional<Value>>& written,
                                      const Optional<Optional<ValueRef>>& value) {
	const CrustaceanExpectation expectation{
		isTriggered, read.present(), written.present(), toPerhaps(read), toPerhaps(written)
	};
	return crustacean_watch_reaction(&expectation, value.present(), toPerhaps(value.orDefault(Optional<ValueRef>())));
}
