#include "CrustaceanHeir.h"

extern "C" {
void crustacean_heir_adopt_encryption(CrustaceanLogHeir* heir, CrustaceanKey mode) {
	heir->adoptEncryption(toRef(mode));
}
void crustacean_heir_quit_simulation(CrustaceanLogHeir*) {
	TraceEvent("ElapsedTime").detail("SimTime", now()).detail("RealTime", 0).detail("RandomUnseed", 0);
	flushAndExit(0);
}
CrustaceanOperation* crustacean_heir_pass_on(CrustaceanLogHeir* heir) {
	return toOperation(heir->passOn());
}
void crustacean_heir_revive(CrustaceanLogHeir* heir, CrustaceanRemnant remnant) {
	heir->revive(remnant.id.toId(), remnant);
}
void crustacean_heir_rejoin(CrustaceanLogHeir* heir, CrustaceanLogId id) {
	heir->rejoin(id.toId());
}
CrustaceanOperation* crustacean_heir_abandoned(CrustaceanLogHeir* heir) {
	return toOperation(heir->abandoned());
}
void crustacean_heir_resume(CrustaceanLogHeir* heir, CrustaceanLogId id) {
	heir->resume(id.toId());
}
void crustacean_heir_register(CrustaceanLogHeir* heir) {
	heir->registerLogs();
}
void crustacean_heir_destroy(CrustaceanLogHeir* heir) {
	delete heir;
}
}
