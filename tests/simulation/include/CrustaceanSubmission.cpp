#include "CrustaceanSubmission.h"

namespace {

Value rowsWire(const RangeResult& range) {
	BinaryWriter writer(AssumeVersion(defaultProtocolVersion));
	writer << int32_t(range.size());
	for (const auto& row : range) {
		writer << row.key << row.value;
	}
	writer << range.more;
	return writer.toValue();
}

template <class Attempt>
CrustaceanOperation* attemptedOperation(Attempt attempt) {
	try {
		return toOperation(attempt());
	} catch (Error& e) {
		return toOperation(Future<Void>(e));
	}
}

} // namespace

extern "C" {
uint64_t crustacean_submission_run(CrustaceanSubmitterDesk*, CrustaceanCompletion);
CrustaceanOutcome crustacean_submission_find(CrustaceanKey key,
                                             CrustaceanKey value,
                                             CrustaceanKey id,
                                             CrustaceanCommitRecord*);

void crustacean_submitter_drop(CrustaceanSubmitterDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_submitter_start(CrustaceanSubmitterDesk* desk) {
	return toOperation(desk->start());
}
int32_t crustacean_submitter_misfires(CrustaceanSubmitterDesk* desk, CrustaceanCommitMoment moment) {
	return desk->misfires(moment);
}
CrustaceanOperation* crustacean_submitter_estimate_cost(CrustaceanSubmitterDesk* desk) {
	const Optional<Future<Void>> estimate = desk->estimateCost();
	return estimate.present() ? toOperation(estimate.get()) : nullptr;
}
CrustaceanOutcome crustacean_submitter_prepare(CrustaceanSubmitterDesk* desk) {
	return attempted([&] { desk->prepare(); });
}
CrustaceanOperation* crustacean_submitter_send(CrustaceanSubmitterDesk* desk) {
	return toOperation(desk->send());
}
CrustaceanOperation* crustacean_submitter_changed(CrustaceanSubmitterDesk* desk) {
	return toOperation(desk->proxiesChanged());
}
void crustacean_submitter_accept(CrustaceanSubmitterDesk* desk) {
	desk->accept();
}
void crustacean_submitter_reject(CrustaceanSubmitterDesk* desk) {
	desk->reject();
}
void crustacean_submitter_lament(CrustaceanSubmitterDesk* desk, CrustaceanOutcome fault) {
	desk->lament(toError(fault));
}
int32_t crustacean_submitter_repeats_harmlessly(CrustaceanSubmitterDesk* desk) {
	return desk->repeatsHarmlessly();
}
void crustacean_submitter_idempotency_id(CrustaceanSubmitterDesk* desk, CrustaceanCollector<CrustaceanKey> collect) {
	const IdempotencyIdRef id = desk->idempotencyId();
	if (id.valid()) {
		collect(toCrustacean(id.asStringRefUnsafe()));
	}
}
int64_t crustacean_submitter_snapshot(CrustaceanSubmitterDesk* desk) {
	return desk->snapshot();
}
CrustaceanDecoyDesk* crustacean_submitter_decoy(CrustaceanSubmitterDesk* desk) {
	return desk->decoy();
}
CrustaceanInquestDesk* crustacean_submitter_inquest(CrustaceanSubmitterDesk* desk) {
	return desk->inquest();
}
void crustacean_submitter_stamp(CrustaceanSubmitterDesk* desk, CrustaceanCommitRecord record) {
	desk->stamp(record);
}

void crustacean_decoy_drop(CrustaceanDecoyDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_decoy_commit(CrustaceanDecoyDesk* desk, int32_t retries) {
	return attemptedOperation([&] { return desk->commit(retries); });
}
void crustacean_decoy_lament(CrustaceanDecoyDesk* desk, CrustaceanOutcome fault, int32_t retries) {
	desk->lament(toError(fault), retries);
}
CrustaceanOperation* crustacean_decoy_recover(CrustaceanDecoyDesk* desk, CrustaceanOutcome fault) {
	return toOperation(desk->recover(toError(fault)));
}

void crustacean_inquest_drop(CrustaceanInquestDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_inquest_expired_version(CrustaceanInquestDesk* desk) {
	return attemptedOperation([&] { return desk->expiredVersion(); });
}
CrustaceanOperation* crustacean_inquest_read_version(CrustaceanInquestDesk* desk) {
	return toOperation(desk->readVersion());
}
void crustacean_inquest_sight(CrustaceanInquestDesk* desk, CrustaceanCommitSighting sighting) {
	desk->sight(sighting);
}
CrustaceanOperation* crustacean_inquest_rows(CrustaceanInquestDesk* desk, CrustaceanKey begin, CrustaceanKey end) {
	return toOperation(map(desk->rows(KeyRangeRef(toRef(begin), toRef(end))), &rowsWire));
}
void crustacean_inquest_conclude(CrustaceanInquestDesk* desk, CrustaceanFinding finding, int32_t retries) {
	desk->conclude(finding, retries);
}
void crustacean_inquest_lament(CrustaceanInquestDesk* desk, CrustaceanOutcome fault, int32_t retries) {
	desk->lament(toError(fault), retries);
}
CrustaceanOperation* crustacean_inquest_recover(CrustaceanInquestDesk* desk, CrustaceanOutcome fault) {
	return toOperation(desk->recover(toError(fault)));
}
}

Future<Void> crustaceanSubmit(CrustaceanSubmitterDesk* desk) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_submission_run(desk, completion); });
}

Optional<CommitResult> crustaceanCommitOf(const KeyValueRef& row, StringRef id) {
	CrustaceanCommitRecord record;
	const CrustaceanOutcome found =
	    crustacean_submission_find(toCrustacean(row.key), toCrustacean(row.value), toCrustacean(id), &record);
	if (found.state != CrustaceanState::Ready) {
		throw toError(found);
	}
	return found.value ? Optional<CommitResult>(CommitResult{ record.version, record.batch })
	                   : Optional<CommitResult>();
}
