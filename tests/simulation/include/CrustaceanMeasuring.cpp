#include "CrustaceanMeasuring.h"

extern "C" {
uint64_t crustacean_metrics_errand_visit(CrustaceanMetricsErrandDesk*, CrustaceanCompletion);
uint64_t crustacean_metrics_measure_run(CrustaceanMetricsMeasureDesk*, double moved, double early, CrustaceanCompletion);
uint64_t crustacean_metrics_errand_run(CrustaceanMetricsErrandDesk*, double crowded, double moved, double early, CrustaceanCompletion);
uint64_t crustacean_metrics_totals_run(CrustaceanMetricsTotalsDesk*, CrustaceanCompletion);
uint64_t crustacean_metrics_tracking_run(CrustaceanMetricsTrackingDesk*, CrustaceanCompletion);
uint64_t crustacean_metrics_splitting_run(CrustaceanMetricsSplittingDesk*, CrustaceanCompletion);
uint64_t crustacean_metrics_spreading_run(CrustaceanMetricsSpreadingDesk*, double moved, CrustaceanCompletion);

void crustacean_metrics_measure_drop(CrustaceanMetricsMeasureDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_metrics_measure_ask(CrustaceanMetricsMeasureDesk* desk) {
	return toOperation(desk->ask());
}
void crustacean_metrics_measure_forget(CrustaceanMetricsMeasureDesk* desk) {
	desk->forget();
}
void crustacean_metrics_measure_complain(CrustaceanMetricsMeasureDesk* desk, CrustaceanOutcome fault) {
	desk->complain(toError(fault));
}
CrustaceanOperation* crustacean_metrics_measure_start_over(CrustaceanMetricsMeasureDesk* desk) {
	return toOperation(desk->startOver());
}

void crustacean_metrics_errand_drop(CrustaceanMetricsErrandDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_metrics_errand_start(CrustaceanMetricsErrandDesk* desk) {
	const Optional<Future<Void>> work = desk->start();
	return work.present() ? toOperation(work.get()) : nullptr;
}
CrustaceanOperation* crustacean_metrics_errand_tenant(CrustaceanMetricsErrandDesk* desk) {
	const Optional<Future<Void>> work = desk->tenant();
	return work.present() ? toOperation(work.get()) : nullptr;
}
CrustaceanOperation* crustacean_metrics_errand_locate(CrustaceanMetricsErrandDesk* desk) {
	return toOperation(desk->locate());
}
CrustaceanPlacesReview crustacean_metrics_errand_review(CrustaceanMetricsErrandDesk* desk) {
	return desk->review();
}
CrustaceanOperation* crustacean_metrics_errand_ask(CrustaceanMetricsErrandDesk* desk) {
	return toOperation(desk->ask());
}
void crustacean_metrics_errand_lament(CrustaceanMetricsErrandDesk* desk, CrustaceanOutcome fault) {
	desk->lament(toError(fault));
}
void crustacean_metrics_errand_complain(CrustaceanMetricsErrandDesk* desk, CrustaceanOutcome fault) {
	desk->complain(toError(fault));
}
void crustacean_metrics_errand_forget(CrustaceanMetricsErrandDesk* desk) {
	desk->forget();
}

void crustacean_metrics_totals_drop(CrustaceanMetricsTotalsDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_metrics_totals_ask_all(CrustaceanMetricsTotalsDesk* desk) {
	return toOperation(desk->askAll());
}
CrustaceanBound crustacean_metrics_totals_gather(CrustaceanMetricsTotalsDesk* desk) {
	return desk->gather();
}
void crustacean_metrics_totals_track(CrustaceanMetricsTotalsDesk* desk) {
	desk->track();
}
CrustaceanOperation* crustacean_metrics_totals_hear(CrustaceanMetricsTotalsDesk* desk) {
	return desk->hear();
}
CrustaceanBound crustacean_metrics_totals_add(CrustaceanMetricsTotalsDesk* desk) {
	return desk->add();
}

void crustacean_metrics_tracking_drop(CrustaceanMetricsTrackingDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_metrics_tracking_ask(CrustaceanMetricsTrackingDesk* desk) {
	return toOperation(desk->ask());
}
void crustacean_metrics_tracking_tell(CrustaceanMetricsTrackingDesk* desk) {
	desk->tell();
}
void crustacean_metrics_tracking_fail(CrustaceanMetricsTrackingDesk* desk, CrustaceanOutcome fault) {
	desk->fail(toError(fault));
}

void crustacean_metrics_splitting_drop(CrustaceanMetricsSplittingDesk* desk) {
	delete desk;
}
size_t crustacean_metrics_splitting_places(CrustaceanMetricsSplittingDesk* desk) {
	return desk->places();
}
void crustacean_metrics_splitting_enter(CrustaceanMetricsSplittingDesk* desk, size_t place) {
	desk->enter(place);
}
CrustaceanOperation* crustacean_metrics_splitting_ask(CrustaceanMetricsSplittingDesk* desk, size_t place) {
	return toOperation(desk->ask(place));
}
CrustaceanOutcome crustacean_metrics_splitting_take(CrustaceanMetricsSplittingDesk* desk) {
	return attempted([&] { return desk->take(); });
}
void crustacean_metrics_splitting_finish(CrustaceanMetricsSplittingDesk* desk) {
	desk->finish();
}
void crustacean_metrics_splitting_complain(CrustaceanMetricsSplittingDesk* desk, CrustaceanOutcome fault) {
	desk->complain(toError(fault));
}

void crustacean_metrics_spreading_drop(CrustaceanMetricsSpreadingDesk* desk) {
	delete desk;
}
void crustacean_metrics_spreading_announce(CrustaceanMetricsSpreadingDesk* desk) {
	desk->announce();
}
CrustaceanOperation* crustacean_metrics_spreading_locate(CrustaceanMetricsSpreadingDesk* desk) {
	return toOperation(desk->locate());
}
size_t crustacean_metrics_spreading_begin(CrustaceanMetricsSpreadingDesk* desk) {
	return desk->begin();
}
CrustaceanOperation* crustacean_metrics_spreading_ask(CrustaceanMetricsSpreadingDesk* desk, size_t place) {
	return toOperation(desk->ask(place));
}
CrustaceanOutcome crustacean_metrics_spreading_take(CrustaceanMetricsSpreadingDesk* desk) {
	return attempted([&] { desk->take(); });
}
int32_t crustacean_metrics_spreading_publish(CrustaceanMetricsSpreadingDesk* desk) {
	return desk->publish();
}
void crustacean_metrics_spreading_fail(CrustaceanMetricsSpreadingDesk* desk, CrustaceanOutcome fault) {
	desk->fail(toError(fault));
}
void crustacean_metrics_spreading_forget(CrustaceanMetricsSpreadingDesk* desk) {
	desk->forget();
}
}

Future<Void> crustaceanMeasure(CrustaceanMetricsMeasureDesk* desk, double moved, double early) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_metrics_measure_run(desk, moved, early, completion);
	});
}

Future<Void> crustaceanRunErrand(CrustaceanMetricsErrandDesk* desk, double crowded, double moved, double early) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_metrics_errand_run(desk, crowded, moved, early, completion);
	});
}

Future<Void> crustaceanTotal(CrustaceanMetricsTotalsDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_metrics_totals_run(desk, completion);
	});
}

Future<Void> crustaceanTrack(CrustaceanMetricsTrackingDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_metrics_tracking_run(desk, completion);
	});
}

Future<Void> crustaceanSplit(CrustaceanMetricsSplittingDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_metrics_splitting_run(desk, completion);
	});
}

Future<Void> crustaceanSpread(CrustaceanMetricsSpreadingDesk* desk, double moved) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_metrics_spreading_run(desk, moved, completion);
	});
}

Future<Void> crustaceanVisit(CrustaceanMetricsErrandDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_metrics_errand_visit(desk, completion);
	});
}
