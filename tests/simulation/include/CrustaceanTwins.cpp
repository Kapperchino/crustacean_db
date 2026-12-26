#include "CrustaceanTwins.h"

extern "C" {
uint64_t crustacean_twin_comparing_run(CrustaceanTwinComparingDesk*, double timeout, CrustaceanCompletion);

void crustacean_twin_comparing_drop(CrustaceanTwinComparingDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_twin_comparing_hear_primary(CrustaceanTwinComparingDesk* desk) {
	return desk->hearPrimary();
}
CrustaceanOperation* crustacean_twin_comparing_hear_twin(CrustaceanTwinComparingDesk* desk) {
	return desk->hearTwin();
}
void crustacean_twin_comparing_blame_primary(CrustaceanTwinComparingDesk* desk, CrustaceanOutcome fault) {
	desk->blamePrimary(toError(fault));
}
void crustacean_twin_comparing_blame_twin(CrustaceanTwinComparingDesk* desk, CrustaceanOutcome fault) {
	desk->blameTwin(toError(fault));
}
void crustacean_twin_comparing_count_timeout(CrustaceanTwinComparingDesk* desk) {
	desk->countTimeout();
}
void crustacean_twin_comparing_count_comparison(CrustaceanTwinComparingDesk* desk) {
	desk->countComparison();
}
int32_t crustacean_twin_comparing_compare(CrustaceanTwinComparingDesk* desk) {
	return desk->compare();
}
void crustacean_twin_comparing_finish(CrustaceanTwinComparingDesk* desk) {
	desk->finish();
}
}

Future<Void> crustaceanCompareTwin(CrustaceanTwinComparingDesk* desk, double timeout) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_twin_comparing_run(desk, timeout, completion);
	});
}
