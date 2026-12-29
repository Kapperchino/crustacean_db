#include "CrustaceanWriteCheck.h"

extern "C" {
uint64_t crustacean_write_check_run(CrustaceanWriteCheckDesk*, CrustaceanCompletion);

void crustacean_write_check_drop(CrustaceanWriteCheckDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_write_check_committed(CrustaceanWriteCheckDesk* desk) {
	return toOperation(desk->committed());
}
void crustacean_write_check_succeed(CrustaceanWriteCheckDesk* desk) {
	desk->succeed();
}
void crustacean_write_check_fail(CrustaceanWriteCheckDesk* desk, CrustaceanOutcome fault) {
	desk->fail(toError(fault));
}
CrustaceanOutcome crustacean_write_check_expect(CrustaceanWriteCheckDesk* desk) {
	return attempted([&] { return desk->expect(); });
}
CrustaceanOperation* crustacean_write_check_read(CrustaceanWriteCheckDesk* desk, size_t position) {
	return toOperation(desk->read(position));
}
CrustaceanWriteJudgment crustacean_write_check_judge(CrustaceanWriteCheckDesk* desk, size_t position) {
	return desk->judge(position);
}
void crustacean_write_check_praise(CrustaceanWriteCheckDesk* desk) {
	desk->praise();
}
void crustacean_write_check_lament(CrustaceanWriteCheckDesk* desk, CrustaceanOutcome fault) {
	desk->lament(toError(fault));
}
}

Future<Void> crustaceanCheckWrites(CrustaceanWriteCheckDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_write_check_run(desk, completion);
	});
}
