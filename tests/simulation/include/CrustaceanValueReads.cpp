#include "CrustaceanValueReads.h"

extern "C" {
uint64_t crustacean_read_run(CrustaceanReadDesk*, double seconds, TaskPriority priority, CrustaceanCompletion);
uint64_t crustacean_fallback_run(CrustaceanFallbackDesk*, CrustaceanCompletion);
uint64_t crustacean_value_reaching_run(CrustaceanValueReachingDesk*, int64_t wanted, double seconds, TaskPriority priority, double jittered, CrustaceanCompletion);

void crustacean_read_drop(CrustaceanReadDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_read_start(CrustaceanReadDesk* desk) {
	return toOperation(desk->start());
}
CrustaceanOutcome crustacean_read_open(CrustaceanReadDesk* desk, CrustaceanReadingStep* step) {
	return attempted([&] { *step = desk->open(); });
}
CrustaceanOperation* crustacean_read_locate(CrustaceanReadDesk* desk) {
	return toOperation(desk->locate());
}
CrustaceanOutcome crustacean_read_prepare(CrustaceanReadDesk* desk) {
	return attempted([&] { desk->prepare(); });
}
CrustaceanOutcome crustacean_read_stumble(CrustaceanReadDesk* desk) {
	const Optional<Error> error = desk->stumble();
	return error.present() ? failed(error.get()) : CrustaceanOutcome{ 0, CrustaceanState::Ready, 0, 0 };
}
CrustaceanOperation* crustacean_read_replaced(CrustaceanReadDesk* desk) {
	return toOperation(desk->replaced());
}
CrustaceanOperation* crustacean_read_ask(CrustaceanReadDesk* desk) {
	return toOperation(desk->ask());
}
void crustacean_read_count_answer(CrustaceanReadDesk* desk) {
	desk->countAnswer();
}
CrustaceanOutcome crustacean_read_accept(CrustaceanReadDesk* desk, CrustaceanReadingStep* step) {
	return attempted([&] { *step = desk->accept(); });
}
CrustaceanOperation* crustacean_read_fall_back(CrustaceanReadDesk* desk) {
	return toOperation(desk->fallBack());
}
void crustacean_read_mourn(CrustaceanReadDesk* desk, CrustaceanOutcome fault) {
	desk->mourn(toError(fault));
}
CrustaceanReadRecourse crustacean_read_recourse(CrustaceanReadDesk* desk, CrustaceanOutcome fault) {
	return desk->recourse(toError(fault));
}
void crustacean_read_log_failure(CrustaceanReadDesk* desk, CrustaceanOutcome fault) {
	desk->logFailure(toError(fault));
}
void crustacean_read_forget(CrustaceanReadDesk* desk) {
	desk->forget();
}
void crustacean_read_abandon(CrustaceanReadDesk* desk) {
	desk->abandon();
}

void crustacean_fallback_drop(CrustaceanFallbackDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_fallback_resolve(CrustaceanFallbackDesk* desk, CrustaceanReadBound bound) {
	return toOperation(desk->resolve(bound));
}
CrustaceanReadExtent crustacean_fallback_extent(CrustaceanFallbackDesk* desk) {
	return desk->extent();
}
CrustaceanOperation* crustacean_fallback_read(CrustaceanFallbackDesk* desk) {
	return toOperation(desk->read());
}
CrustaceanReadFinding crustacean_fallback_finding(CrustaceanFallbackDesk* desk) {
	return desk->finding();
}
void crustacean_fallback_finish(CrustaceanFallbackDesk* desk, int32_t fromStart, int32_t toEnd) {
	desk->finish(fromStart, toEnd);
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

Future<Void> crustaceanRead(CrustaceanReadDesk* desk, double seconds, TaskPriority priority) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_read_run(desk, seconds, priority, completion);
	});
}

Future<Void> crustaceanReachVersion(CrustaceanValueReachingDesk* desk, Version wanted, double seconds, TaskPriority priority, double jittered) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_value_reaching_run(desk, wanted, seconds, priority, jittered, completion);
	});
}

Future<Void> crustaceanReadResolved(CrustaceanFallbackDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_fallback_run(desk, completion);
	});
}
