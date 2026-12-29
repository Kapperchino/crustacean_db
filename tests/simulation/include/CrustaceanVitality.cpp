#include "CrustaceanFlow.h"
#include "CrustaceanIncoming.h"
#include "fdbrpc/FailureMonitor.h"
#include "fdbrpc/fdbrpc.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/WaitFailure.h"
#include "flow/Deque.h"
#include "flow/genericactors.actor.h"

struct CrustaceanVitalityWard {
	FutureStream<ReplyPromise<Void>> arrivals;
	Deque<ReplyPromise<Void>> waiting{};
	Optional<ReplyPromise<Void>> arrived{};
};

struct CrustaceanVitalityPatient {
	Endpoint endpoint() const { return service.getEndpoint(); }

	RequestStream<ReplyPromise<Void>> service;
	double reaction, slope;
	TaskPriority priority;
	bool traced = false;
	double patience = 0;
	Reference<AsyncVar<bool>> failed{};
};

struct CrustaceanVitalityRounds {
	CrustaceanVitalityPatient* patient;
	double interval;
	int32_t priority;
};

extern "C" {
uint64_t crustacean_vitality_wait(CrustaceanVitalityWard*, size_t capacity, CrustaceanCompletion);
uint64_t crustacean_vitality_until_failure(CrustaceanVitalityRounds, CrustaceanCompletion);
uint64_t crustacean_vitality_until_condemned(CrustaceanVitalityRounds, CrustaceanCompletion);
uint64_t crustacean_vitality_track(CrustaceanVitalityRounds, CrustaceanCompletion);

void crustacean_vitality_ward_close(CrustaceanVitalityWard* ward) {
	delete ward;
}
CrustaceanOperation* crustacean_vitality_ward_arrival(CrustaceanVitalityWard* ward) {
	return new CrustaceanIncoming<ReplyPromise<Void>>(ward->arrivals, ward->arrived);
}
size_t crustacean_vitality_ward_admit(CrustaceanVitalityWard* ward) {
	ward->waiting.push_back(ward->arrived.get());
	ward->arrived = Optional<ReplyPromise<Void>>();
	return ward->waiting.size();
}
void crustacean_vitality_ward_release_oldest(CrustaceanVitalityWard* ward) {
	ward->waiting.front().send(Void());
	ward->waiting.pop_front();
}
void crustacean_vitality_patient_close(CrustaceanVitalityPatient* patient) {
	delete patient;
}
CrustaceanOperation* crustacean_vitality_patient_pulse(CrustaceanVitalityPatient* patient) {
	return toOperation(map(patient->service.getReplyUnlessFailedFor(
	                           ReplyPromise<Void>(), patient->reaction, patient->slope, patient->priority),
	                       [](const ErrorOr<Void>& reply) -> int64_t { return reply.present(); }));
}
void crustacean_vitality_patient_mourn(CrustaceanVitalityPatient* patient) {
	if (patient->traced) {
		TraceEvent("WaitFailureClient")
		    .detail("FailedEndpoint", patient->endpoint().getPrimaryAddress().toString())
		    .detail("Token", patient->endpoint().token);
	}
}
int32_t crustacean_vitality_patient_failed(CrustaceanVitalityPatient* patient) {
	return IFailureMonitor::failureMonitor().getState(patient->endpoint()).isFailed();
}
CrustaceanOperation* crustacean_vitality_patient_change(CrustaceanVitalityPatient* patient) {
	return toOperation(IFailureMonitor::failureMonitor().onStateChanged(patient->endpoint()));
}
void crustacean_vitality_patient_publish(CrustaceanVitalityPatient* patient, int32_t failed) {
	patient->failed->set(failed);
}
CrustaceanOperation* crustacean_vitality_patient_respite(CrustaceanVitalityPatient* patient) {
	return toOperation(delay(patient->patience, patient->priority) ||
	                   IFailureMonitor::failureMonitor().onStateEqual(patient->endpoint(), FailureStatus(false)));
}
}

namespace {

using Watch = uint64_t (*)(CrustaceanVitalityRounds, CrustaceanCompletion);

Future<Void> watch(Watch watch, CrustaceanVitalityPatient* patient) {
	const CrustaceanVitalityRounds rounds{ patient,
		                                   SERVER_KNOBS->WAIT_FAILURE_DELAY_LIMIT,
		                                   int32_t(patient->priority) };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) { return watch(rounds, completion); });
}

} // namespace

Future<Void> waitFailureServer(const FutureStream<ReplyPromise<Void>>& waitFailure) {
	const auto ward = new CrustaceanVitalityWard{ waitFailure };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_vitality_wait(ward, SERVER_KNOBS->MAX_OUTSTANDING_WAIT_FAILURE_REQUESTS, completion);
	});
}

Future<Void> waitFailureClient(const RequestStream<ReplyPromise<Void>>& waitFailure,
                               double const& reaction,
                               double const& slope,
                               bool const& trace,
                               TaskPriority const& priority) {
	return watch(crustacean_vitality_until_failure,
	             new CrustaceanVitalityPatient{ waitFailure, reaction, slope, priority, trace });
}

Future<Void> waitFailureClientStrict(const RequestStream<ReplyPromise<Void>>& waitFailure,
                                     double const& reaction,
                                     TaskPriority const& priority) {
	return watch(crustacean_vitality_until_condemned,
	             new CrustaceanVitalityPatient{ waitFailure, 0, 0, priority, false, reaction });
}

Future<Void> waitFailureTracker(const RequestStream<ReplyPromise<Void>>& waitFailure,
                                Reference<AsyncVar<bool>> const& failed,
                                double const& reaction,
                                double const& slope,
                                TaskPriority const& priority) {
	return watch(crustacean_vitality_track,
	             new CrustaceanVitalityPatient{ waitFailure, reaction, slope, priority, false, 0, failed });
}
