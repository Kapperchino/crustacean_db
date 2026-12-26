#include "CrustaceanReadVersions.h"

extern "C" {
uint64_t crustacean_grv_locating_run(CrustaceanGrvLocatingDesk*, CrustaceanReach reach, CrustaceanCompletion);
uint64_t crustacean_grv_warming_run(CrustaceanGrvWarmingDesk*, int64_t rangesPerRequest, CrustaceanCompletion);
uint64_t crustacean_grv_consulting_run(CrustaceanGrvConsultingDesk*, int32_t complainsAlways, CrustaceanCompletion);
uint64_t crustacean_grv_gathering_run(CrustaceanGrvGatheringDesk*, size_t mostRequests, double longest, CrustaceanCompletion);
uint64_t crustacean_grv_arrival_run(CrustaceanGrvArrivalDesk*, CrustaceanCompletion);
uint64_t crustacean_grv_renewing_run(CrustaceanGrvRenewingDesk*, double longestLag, double longestSilence, CrustaceanCompletion);

void crustacean_grv_locating_drop(CrustaceanGrvLocatingDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_grv_locating_back_off(CrustaceanGrvLocatingDesk* desk) {
	return toOperation(desk->backOff());
}
void crustacean_grv_locating_count_request(CrustaceanGrvLocatingDesk* desk) {
	desk->countRequest();
}
CrustaceanOperation* crustacean_grv_locating_proxies_changed(CrustaceanGrvLocatingDesk* desk) {
	return toOperation(desk->proxiesChanged());
}
CrustaceanOperation* crustacean_grv_locating_ask(CrustaceanGrvLocatingDesk* desk) {
	return toOperation(desk->ask());
}
CrustaceanOutcome crustacean_grv_locating_accept(CrustaceanGrvLocatingDesk* desk) {
	return attempted([&] { return desk->accept(); });
}
CrustaceanOutcome crustacean_grv_locating_remember(CrustaceanGrvLocatingDesk* desk, size_t shard) {
	return attempted([&] { desk->remember(shard); });
}
void crustacean_grv_locating_conclude(CrustaceanGrvLocatingDesk* desk) {
	desk->conclude();
}
void crustacean_grv_locating_lament_overload(CrustaceanGrvLocatingDesk* desk, CrustaceanOutcome fault) {
	desk->lamentOverload(toError(fault));
}

void crustacean_grv_warming_drop(CrustaceanGrvWarmingDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_grv_warming_start(CrustaceanGrvWarmingDesk* desk) {
	return toOperation(desk->start());
}
CrustaceanOperation* crustacean_grv_warming_locate(CrustaceanGrvWarmingDesk* desk) {
	return toOperation(desk->locate());
}
int32_t crustacean_grv_warming_remainder(CrustaceanGrvWarmingDesk* desk) {
	return desk->remainder();
}
int64_t crustacean_grv_warming_most_ranges(CrustaceanGrvWarmingDesk* desk) {
	return desk->mostRanges();
}
void crustacean_grv_warming_advance(CrustaceanGrvWarmingDesk* desk) {
	desk->advance();
}
void crustacean_grv_warming_begin_reading(CrustaceanGrvWarmingDesk* desk) {
	desk->beginReading();
}
CrustaceanOperation* crustacean_grv_warming_read_version(CrustaceanGrvWarmingDesk* desk) {
	return toOperation(desk->readVersion());
}
CrustaceanOperation* crustacean_grv_warming_recover(CrustaceanGrvWarmingDesk* desk, CrustaceanOutcome fault) {
	return toOperation(desk->recover(toError(fault)));
}

void crustacean_grv_consulting_drop(CrustaceanGrvConsultingDesk* desk) {
	delete desk;
}
void crustacean_grv_consulting_begin(CrustaceanGrvConsultingDesk* desk) {
	desk->begin();
}
void crustacean_grv_consulting_prepare(CrustaceanGrvConsultingDesk* desk) {
	desk->prepare();
}
CrustaceanOperation* crustacean_grv_consulting_proxies_changed(CrustaceanGrvConsultingDesk* desk) {
	return toOperation(desk->proxiesChanged());
}
CrustaceanOperation* crustacean_grv_consulting_ask(CrustaceanGrvConsultingDesk* desk) {
	return toOperation(desk->ask());
}
CrustaceanOutcome crustacean_grv_consulting_accept(CrustaceanGrvConsultingDesk* desk) {
	return attempted([&] { return desk->accept(); });
}
void crustacean_grv_consulting_complain(CrustaceanGrvConsultingDesk* desk, CrustaceanOutcome fault) {
	desk->complain(toError(fault));
}

void crustacean_grv_gathering_drop(CrustaceanGrvGatheringDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_grv_gathering_hear(CrustaceanGrvGatheringDesk* desk) {
	return desk->hear();
}
CrustaceanOperation* crustacean_grv_gathering_latency(CrustaceanGrvGatheringDesk* desk) {
	return desk->latency();
}
CrustaceanOperation* crustacean_grv_gathering_collected(CrustaceanGrvGatheringDesk* desk) {
	return toOperation(desk->collected());
}
size_t crustacean_grv_gathering_take(CrustaceanGrvGatheringDesk* desk) {
	return desk->take();
}
void crustacean_grv_gathering_count_full(CrustaceanGrvGatheringDesk* desk) {
	desk->countFull();
}
void crustacean_grv_gathering_count_expired(CrustaceanGrvGatheringDesk* desk) {
	desk->countExpired();
}
void crustacean_grv_gathering_sample(CrustaceanGrvGatheringDesk* desk, double latency) {
	desk->sample(latency);
}
void crustacean_grv_gathering_dispatch(CrustaceanGrvGatheringDesk* desk) {
	desk->dispatch();
}

void crustacean_grv_arrival_drop(CrustaceanGrvArrivalDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_grv_arrival_reply(CrustaceanGrvArrivalDesk* desk) {
	return toOperation(desk->reply());
}
void crustacean_grv_arrival_note(CrustaceanGrvArrivalDesk* desk) {
	desk->note();
}
int32_t crustacean_grv_arrival_is_locked_out(CrustaceanGrvArrivalDesk* desk) {
	return desk->isLockedOut();
}
CrustaceanOutcome crustacean_grv_arrival_count_completed(CrustaceanGrvArrivalDesk* desk) {
	return attempted([&] { desk->countCompleted(); });
}
int32_t crustacean_grv_arrival_is_throttled(CrustaceanGrvArrivalDesk* desk) {
	return desk->isThrottled();
}
void crustacean_grv_arrival_count_throttled(CrustaceanGrvArrivalDesk* desk) {
	desk->countThrottled();
}
void crustacean_grv_arrival_publish(CrustaceanGrvArrivalDesk* desk) {
	desk->publish();
}

void crustacean_grv_renewing_drop(CrustaceanGrvRenewingDesk* desk) {
	delete desk;
}
int32_t crustacean_grv_renewing_is_off(CrustaceanGrvRenewingDesk* desk) {
	return desk->isOff();
}
CrustaceanOperation* crustacean_grv_renewing_refresh(CrustaceanGrvRenewingDesk* desk) {
	return toOperation(desk->refresh());
}
double crustacean_grv_renewing_confirmed(CrustaceanGrvRenewingDesk* desk) {
	return desk->confirmed();
}
double crustacean_grv_renewing_contacted(CrustaceanGrvRenewingDesk* desk) {
	return desk->contacted();
}
void crustacean_grv_renewing_describe(CrustaceanGrvRenewingDesk* desk, CrustaceanGrvContact contact, double now) {
	desk->describe(contact, now);
}
CrustaceanOperation* crustacean_grv_renewing_read_version(CrustaceanGrvRenewingDesk* desk) {
	return toOperation(desk->readVersion());
}
void crustacean_grv_renewing_renewed(CrustaceanGrvRenewingDesk* desk, double asked, double delay) {
	desk->renewed(asked, delay);
}
void crustacean_grv_renewing_lament(CrustaceanGrvRenewingDesk* desk, CrustaceanOutcome fault) {
	desk->lament(toError(fault));
}
CrustaceanOperation* crustacean_grv_renewing_recover(CrustaceanGrvRenewingDesk* desk, CrustaceanOutcome fault) {
	return toOperation(desk->recover(toError(fault)));
}
CrustaceanOperation* crustacean_grv_renewing_back_off(CrustaceanGrvRenewingDesk* desk) {
	return toOperation(desk->backOff());
}
void crustacean_grv_renewing_fail(CrustaceanGrvRenewingDesk* desk, CrustaceanOutcome fault) {
	desk->fail(toError(fault));
}
}

Future<Void> crustaceanLocate(CrustaceanGrvLocatingDesk* desk, CrustaceanReach reach) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_grv_locating_run(desk, reach, completion);
	});
}

Future<Void> crustaceanWarm(CrustaceanGrvWarmingDesk* desk, int64_t rangesPerRequest) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_grv_warming_run(desk, rangesPerRequest, completion);
	});
}

Future<Void> crustaceanConsult(CrustaceanGrvConsultingDesk* desk, bool complainsAlways) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_grv_consulting_run(desk, complainsAlways, completion);
	});
}

Future<Void> crustaceanGather(CrustaceanGrvGatheringDesk* desk, size_t mostRequests, double longest) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_grv_gathering_run(desk, mostRequests, longest, completion);
	});
}

Future<Void> crustaceanArrive(CrustaceanGrvArrivalDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_grv_arrival_run(desk, completion);
	});
}

Future<Void> crustaceanRenew(CrustaceanGrvRenewingDesk* desk, double longestLag, double longestSilence) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_grv_renewing_run(desk, longestLag, longestSilence, completion);
	});
}
