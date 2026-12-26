#include "CrustaceanWatching.h"

extern "C" {
uint64_t crustacean_value_watching_run(CrustaceanValueWatchingDesk*, int64_t version, double moved, double overloaded, double repeated, int32_t priority, CrustaceanCompletion);

void crustacean_value_watching_drop(CrustaceanValueWatchingDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_value_watching_locate(CrustaceanValueWatchingDesk* desk) {
	return toOperation(desk->locate());
}
void crustacean_value_watching_begin(CrustaceanValueWatchingDesk* desk) {
	desk->begin();
}
CrustaceanOperation* crustacean_value_watching_ask(CrustaceanValueWatchingDesk* desk, int64_t version) {
	return toOperation(desk->ask(version));
}
CrustaceanOperation* crustacean_value_watching_cluster_changed(CrustaceanValueWatchingDesk* desk) {
	return toOperation(desk->clusterChanged());
}
void crustacean_value_watching_answered(CrustaceanValueWatchingDesk* desk) {
	desk->answered();
}
CrustaceanOperation* crustacean_value_watching_committed(CrustaceanValueWatchingDesk* desk, int64_t version) {
	return toOperation(desk->committed(version));
}
void crustacean_value_watching_forget(CrustaceanValueWatchingDesk* desk) {
	desk->forget();
}
void crustacean_value_watching_explain(CrustaceanValueWatchingDesk* desk, CrustaceanOutcome fault) {
	desk->explain(toError(fault));
}
void crustacean_value_watching_settle(CrustaceanValueWatchingDesk* desk, int64_t version) {
	desk->settle(version);
}
}

Future<Void> crustaceanWatchValue(CrustaceanValueWatchingDesk* desk, Version version, double moved, double overloaded, double repeated, TaskPriority priority) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_value_watching_run(desk, version, moved, overloaded, repeated, static_cast<int32_t>(priority), completion);
	});
}
