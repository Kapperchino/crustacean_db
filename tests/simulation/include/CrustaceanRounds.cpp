#include "CrustaceanRounds.h"

extern "C" {
uint64_t crustacean_rounds_patrol_run(CrustaceanRoundsPatrolDesk*, double interval, CrustaceanCompletion);
uint64_t crustacean_rounds_gauge_run(CrustaceanRoundsGaugeDesk*, double interval, double start, double full, CrustaceanCompletion);
uint64_t crustacean_rounds_lookout_run(CrustaceanRoundsLookoutDesk*, CrustaceanCompletion);
uint64_t crustacean_rounds_retried_run(CrustaceanRoundsRetriedDesk*, CrustaceanCompletion);
uint64_t crustacean_rounds_vigil_run(CrustaceanRoundsVigilDesk*, CrustaceanCompletion);
uint64_t crustacean_rounds_costing_run(CrustaceanRoundsCostingDesk*, CrustaceanCompletion);
uint64_t crustacean_rounds_charting_run(CrustaceanRoundsChartingDesk*, CrustaceanCompletion);

void crustacean_rounds_patrol_drop(CrustaceanRoundsPatrolDesk* desk) {
	delete desk;
}
void crustacean_rounds_patrol_log(CrustaceanRoundsPatrolDesk* desk, double elapsed) {
	desk->log(elapsed);
}

void crustacean_rounds_gauge_drop(CrustaceanRoundsGaugeDesk* desk) {
	delete desk;
}
CrustaceanSpell crustacean_rounds_gauge_spell(CrustaceanRoundsGaugeDesk* desk) {
	return desk->spell();
}
void crustacean_rounds_gauge_settle(CrustaceanRoundsGaugeDesk* desk, double busyness) {
	desk->settle(busyness);
}

void crustacean_rounds_lookout_drop(CrustaceanRoundsLookoutDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_rounds_lookout_changed(CrustaceanRoundsLookoutDesk* desk) {
	return toOperation(desk->changed());
}
CrustaceanOperation* crustacean_rounds_lookout_failed(CrustaceanRoundsLookoutDesk* desk) {
	return toOperation(desk->failed());
}
CrustaceanProxyGeneration crustacean_rounds_lookout_generation(CrustaceanRoundsLookoutDesk* desk) {
	return desk->generation();
}
double crustacean_rounds_lookout_doubt(CrustaceanRoundsLookoutDesk* desk) {
	return desk->doubt();
}
void crustacean_rounds_lookout_probe(CrustaceanRoundsLookoutDesk* desk) {
	desk->probe();
}
void crustacean_rounds_lookout_adopt(CrustaceanRoundsLookoutDesk* desk) {
	desk->adopt();
}

void crustacean_rounds_retried_drop(CrustaceanRoundsRetriedDesk* desk) {
	delete desk;
}
void crustacean_rounds_retried_begin(CrustaceanRoundsRetriedDesk* desk) {
	desk->begin();
}
CrustaceanOutcome crustacean_rounds_retried_prepare(CrustaceanRoundsRetriedDesk* desk) {
	return attempted([&] { desk->prepare(); });
}
CrustaceanOperation* crustacean_rounds_retried_read(CrustaceanRoundsRetriedDesk* desk) {
	return toOperation(desk->read());
}
CrustaceanOperation* crustacean_rounds_retried_commit(CrustaceanRoundsRetriedDesk* desk) {
	return toOperation(desk->commit());
}
CrustaceanOutcome crustacean_rounds_retried_conclude(CrustaceanRoundsRetriedDesk* desk) {
	return attempted([&] { desk->conclude(); });
}
void crustacean_rounds_retried_complain(CrustaceanRoundsRetriedDesk* desk, CrustaceanOutcome fault) {
	desk->complain(toError(fault));
}
CrustaceanOperation* crustacean_rounds_retried_recover(CrustaceanRoundsRetriedDesk* desk, CrustaceanOutcome fault) {
	return toOperation(desk->recover(toError(fault)));
}

void crustacean_rounds_vigil_drop(CrustaceanRoundsVigilDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_rounds_vigil_overwritten(CrustaceanRoundsVigilDesk* desk) {
	return toOperation(desk->overwritten());
}
CrustaceanOperation* crustacean_rounds_vigil_armed(CrustaceanRoundsVigilDesk* desk) {
	return toOperation(desk->armed());
}
CrustaceanOperation* crustacean_rounds_vigil_tenant(CrustaceanRoundsVigilDesk* desk) {
	return toOperation(desk->tenant());
}
CrustaceanOperation* crustacean_rounds_vigil_fired(CrustaceanRoundsVigilDesk* desk) {
	return toOperation(desk->fired());
}
CrustaceanOperation* crustacean_rounds_vigil_cluster_changed(CrustaceanRoundsVigilDesk* desk) {
	return toOperation(desk->clusterChanged());
}
void crustacean_rounds_vigil_restart(CrustaceanRoundsVigilDesk* desk) {
	desk->restart();
}
void crustacean_rounds_vigil_let_go(CrustaceanRoundsVigilDesk* desk) {
	desk->letGo();
}

void crustacean_rounds_costing_drop(CrustaceanRoundsCostingDesk* desk) {
	delete desk;
}
uint64_t crustacean_rounds_costing_mutations(CrustaceanRoundsCostingDesk* desk) {
	return desk->mutations();
}
CrustaceanMutationEffort crustacean_rounds_costing_effort(CrustaceanRoundsCostingDesk* desk, size_t place) {
	return desk->effort(place);
}
void crustacean_rounds_costing_count_write(CrustaceanRoundsCostingDesk* desk, size_t place) {
	desk->countWrite(place);
}
void crustacean_rounds_costing_begin_clear(CrustaceanRoundsCostingDesk* desk, size_t place) {
	desk->beginClear(place);
}
CrustaceanOperation* crustacean_rounds_costing_tenant(CrustaceanRoundsCostingDesk* desk) {
	return toOperation(desk->tenant());
}
CrustaceanOperation* crustacean_rounds_costing_weigh(CrustaceanRoundsCostingDesk* desk) {
	return toOperation(desk->weigh());
}
void crustacean_rounds_costing_count_bytes(CrustaceanRoundsCostingDesk* desk, size_t place) {
	desk->countBytes(place);
}
CrustaceanOperation* crustacean_rounds_costing_locate(CrustaceanRoundsCostingDesk* desk) {
	return toOperation(desk->locate());
}
void crustacean_rounds_costing_count_shards(CrustaceanRoundsCostingDesk* desk, size_t place) {
	desk->countShards(place);
}
void crustacean_rounds_costing_conclude(CrustaceanRoundsCostingDesk* desk) {
	desk->conclude();
}

void crustacean_rounds_charting_drop(CrustaceanRoundsChartingDesk* desk) {
	delete desk;
}
CrustaceanOutcome crustacean_rounds_charting_begin(CrustaceanRoundsChartingDesk* desk) {
	return attempted([&] { desk->begin(); });
}
CrustaceanOperation* crustacean_rounds_charting_ask_tags(CrustaceanRoundsChartingDesk* desk) {
	return toOperation(desk->askTags());
}
CrustaceanOutcome crustacean_rounds_charting_ranges(CrustaceanRoundsChartingDesk* desk) {
	return attempted([&] { return desk->ranges(); });
}
CrustaceanOperation* crustacean_rounds_charting_ask_shards(CrustaceanRoundsChartingDesk* desk, size_t place) {
	return toOperation(desk->askShards(place));
}
CrustaceanOutcome crustacean_rounds_charting_note_shards(CrustaceanRoundsChartingDesk* desk) {
	return attempted([&] { desk->noteShards(); });
}
CrustaceanOutcome crustacean_rounds_charting_conclude(CrustaceanRoundsChartingDesk* desk) {
	return attempted([&] { desk->conclude(); });
}
}

Future<Void> crustaceanPatrol(CrustaceanRoundsPatrolDesk* desk, double interval) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_rounds_patrol_run(desk, interval, completion);
	});
}

Future<Void> crustaceanMeasureBusyness(CrustaceanRoundsGaugeDesk* desk, double interval, double start, double full) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_rounds_gauge_run(desk, interval, start, full, completion);
	});
}

Future<Void> crustaceanLookOut(CrustaceanRoundsLookoutDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_rounds_lookout_run(desk, completion);
	});
}

Future<Void> crustaceanPersevere(CrustaceanRoundsRetriedDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_rounds_retried_run(desk, completion);
	});
}

Future<Void> crustaceanKeepVigil(CrustaceanRoundsVigilDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_rounds_vigil_run(desk, completion);
	});
}

Future<Void> crustaceanEstimateCost(CrustaceanRoundsCostingDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_rounds_costing_run(desk, completion);
	});
}

Future<Void> crustaceanChart(CrustaceanRoundsChartingDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_rounds_charting_run(desk, completion);
	});
}
