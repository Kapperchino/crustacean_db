#include "CrustaceanSwitching.h"

extern "C" {
uint64_t crustacean_shared_state_run(CrustaceanSharedStateDesk*, CrustaceanCompletion);

void crustacean_shared_state_drop(CrustaceanSharedStateDesk* desk) {
	delete desk;
}
CrustaceanClusterNaming crustacean_shared_state_naming(CrustaceanSharedStateDesk* desk) {
	return desk->naming();
}
CrustaceanOperation* crustacean_shared_state_read_name(CrustaceanSharedStateDesk* desk) {
	return toOperation(desk->readName());
}
CrustaceanOperation* crustacean_shared_state_recover(CrustaceanSharedStateDesk* desk, CrustaceanOutcome fault) {
	return toOperation(desk->recover(toError(fault)));
}
CrustaceanHeldState crustacean_shared_state_held(CrustaceanSharedStateDesk* desk) {
	return desk->held();
}
void crustacean_shared_state_create(CrustaceanSharedStateDesk* desk) {
	desk->create();
}
void crustacean_shared_state_refuse(CrustaceanSharedStateDesk* desk) {
	desk->refuse();
}
CrustaceanOperation* crustacean_shared_state_join(CrustaceanSharedStateDesk* desk) {
	return toOperation(desk->join());
}
}

Future<Void> crustaceanShareState(CrustaceanSharedStateDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_shared_state_run(desk, completion);
	});
}
