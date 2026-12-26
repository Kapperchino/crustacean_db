#include "CrustaceanDepartures.h"

extern "C" {
uint64_t crustacean_departure_committing_run(CrustaceanDepartureCommittingDesk*, CrustaceanCompletion);

void crustacean_departure_committing_drop(CrustaceanDepartureCommittingDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_departure_committing_commit(CrustaceanDepartureCommittingDesk* desk) {
	return toOperation(desk->commit());
}
void crustacean_departure_committing_sample(CrustaceanDepartureCommittingDesk* desk) {
	desk->sample();
}
int32_t crustacean_departure_committing_watches(CrustaceanDepartureCommittingDesk* desk) {
	return desk->watches();
}
void crustacean_departure_committing_set_up_watches(CrustaceanDepartureCommittingDesk* desk) {
	desk->setUpWatches();
}
void crustacean_departure_committing_cancel_watches(CrustaceanDepartureCommittingDesk* desk, CrustaceanOutcome fault) {
	desk->cancelWatches(toError(fault));
}
void crustacean_departure_committing_spoil_stamp(CrustaceanDepartureCommittingDesk* desk) {
	desk->spoilStamp();
}
int32_t crustacean_departure_committing_afterlife(CrustaceanDepartureCommittingDesk* desk) {
	return desk->afterlife();
}
void crustacean_departure_committing_reset(CrustaceanDepartureCommittingDesk* desk) {
	desk->reset();
}
}

Future<Void> crustaceanCommitAndWatch(CrustaceanDepartureCommittingDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_departure_committing_run(desk, completion);
	});
}
