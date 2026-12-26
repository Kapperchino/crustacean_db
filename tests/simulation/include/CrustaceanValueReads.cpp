#include "CrustaceanValueReads.h"

extern "C" {
uint64_t crustacean_value_read_run(CrustaceanValueReadDesk*, double seconds, TaskPriority priority, CrustaceanCompletion);
uint64_t crustacean_value_reaching_run(CrustaceanValueReachingDesk*, int64_t wanted, double seconds, TaskPriority priority, double jittered, CrustaceanCompletion);

void crustacean_value_read_drop(CrustaceanValueReadDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_value_read_start(CrustaceanValueReadDesk* desk) {
	return toOperation(desk->start());
}
CrustaceanOutcome crustacean_value_read_open(CrustaceanValueReadDesk* desk) {
	return attempted([&] { desk->open(); });
}
CrustaceanOperation* crustacean_value_read_locate(CrustaceanValueReadDesk* desk) {
	return toOperation(desk->locate());
}
void crustacean_value_read_prepare(CrustaceanValueReadDesk* desk) {
	desk->prepare();
}
CrustaceanOutcome crustacean_value_read_stumble(CrustaceanValueReadDesk* desk) {
	const Optional<Error> error = desk->stumble();
	return error.present() ? failed(error.get()) : CrustaceanOutcome{ 0, CrustaceanState::Ready, 0, 0 };
}
CrustaceanOperation* crustacean_value_read_replaced(CrustaceanValueReadDesk* desk) {
	return toOperation(desk->replaced());
}
CrustaceanOperation* crustacean_value_read_ask(CrustaceanValueReadDesk* desk) {
	return toOperation(desk->ask());
}
void crustacean_value_read_count_answer(CrustaceanValueReadDesk* desk) {
	desk->countAnswer();
}
void crustacean_value_read_accept(CrustaceanValueReadDesk* desk) {
	desk->accept();
}
void crustacean_value_read_mourn(CrustaceanValueReadDesk* desk) {
	desk->mourn();
}
void crustacean_value_read_log_failure(CrustaceanValueReadDesk* desk, CrustaceanOutcome fault) {
	desk->logFailure(toError(fault));
}
void crustacean_value_read_forget(CrustaceanValueReadDesk* desk) {
	desk->forget();
}

void crustacean_value_reaching_drop(CrustaceanValueReachingDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_value_reaching_proxies_changed(CrustaceanValueReachingDesk* desk) {
	return toOperation(desk->proxiesChanged());
}
CrustaceanOperation* crustacean_value_reaching_ask(CrustaceanValueReachingDesk* desk) {
	return toOperation(desk->ask());
}
int64_t crustacean_value_reaching_accept(CrustaceanValueReachingDesk* desk) {
	return desk->accept();
}
void crustacean_value_reaching_complain(CrustaceanValueReachingDesk* desk, CrustaceanOutcome fault) {
	desk->complain(toError(fault));
}
}

Future<Void> crustaceanReadValue(CrustaceanValueReadDesk* desk, double seconds, TaskPriority priority) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_value_read_run(desk, seconds, priority, completion);
	});
}

Future<Void> crustaceanReachVersion(CrustaceanValueReachingDesk* desk, Version wanted, double seconds, TaskPriority priority, double jittered) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_value_reaching_run(desk, wanted, seconds, priority, jittered, completion);
	});
}
