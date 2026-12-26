#include "CrustaceanUpheaval.h"

extern "C" {
uint64_t crustacean_upheaval_shard_run(CrustaceanUpheavalShardDesk*, CrustaceanCompletion);
uint64_t crustacean_upheaval_sweep_run(CrustaceanUpheavalSweepDesk*, double patience, double moved, CrustaceanCompletion);
uint64_t crustacean_upheaval_exclusion_run(CrustaceanUpheavalExclusionDesk*, CrustaceanCompletion);
uint64_t crustacean_upheaval_knock_run(CrustaceanUpheavalKnockDesk*, double patience, CrustaceanCompletion);
uint64_t crustacean_upheaval_reboot_run(CrustaceanUpheavalRebootDesk*, CrustaceanCompletion);

void crustacean_upheaval_shard_drop(CrustaceanUpheavalShardDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_upheaval_shard_ask_all(CrustaceanUpheavalShardDesk* desk) {
	return toOperation(desk->askAll());
}
uint64_t crustacean_upheaval_shard_replicas(CrustaceanUpheavalShardDesk* desk) {
	return desk->replicas();
}
CrustaceanOutcome crustacean_upheaval_shard_outcome(CrustaceanUpheavalShardDesk* desk, size_t place) {
	return attempted([&] { desk->outcome(place); });
}
void crustacean_upheaval_shard_complain(CrustaceanUpheavalShardDesk* desk, size_t place, CrustaceanOutcome fault) {
	desk->complain(place, toError(fault));
}
void crustacean_upheaval_shard_settle(CrustaceanUpheavalShardDesk* desk, size_t place) {
	desk->settle(place);
}

void crustacean_upheaval_sweep_drop(CrustaceanUpheavalSweepDesk* desk) {
	delete desk;
}
void crustacean_upheaval_sweep_begin(CrustaceanUpheavalSweepDesk* desk) {
	desk->begin();
}
CrustaceanOperation* crustacean_upheaval_sweep_locate(CrustaceanUpheavalSweepDesk* desk) {
	return toOperation(desk->locate());
}
void crustacean_upheaval_sweep_ask_all(CrustaceanUpheavalSweepDesk* desk) {
	desk->askAll();
}
CrustaceanOperation* crustacean_upheaval_sweep_cluster_changed(CrustaceanUpheavalSweepDesk* desk) {
	return toOperation(desk->clusterChanged());
}
CrustaceanOperation* crustacean_upheaval_sweep_answered(CrustaceanUpheavalSweepDesk* desk) {
	return toOperation(desk->answered());
}
void crustacean_upheaval_sweep_forget(CrustaceanUpheavalSweepDesk* desk) {
	desk->forget();
}
void crustacean_upheaval_sweep_lament_silence(CrustaceanUpheavalSweepDesk* desk) {
	desk->lamentSilence();
}
void crustacean_upheaval_sweep_complain(CrustaceanUpheavalSweepDesk* desk, CrustaceanOutcome fault) {
	desk->complain(toError(fault));
}
void crustacean_upheaval_sweep_conclude(CrustaceanUpheavalSweepDesk* desk) {
	desk->conclude();
}

void crustacean_upheaval_exclusion_drop(CrustaceanUpheavalExclusionDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_upheaval_exclusion_ask_distributor(CrustaceanUpheavalExclusionDesk* desk) {
	return toOperation(desk->askDistributor());
}
void crustacean_upheaval_exclusion_ask_coordinators(CrustaceanUpheavalExclusionDesk* desk) {
	desk->askCoordinators();
}
CrustaceanOperation* crustacean_upheaval_exclusion_quorum(CrustaceanUpheavalExclusionDesk* desk) {
	return toOperation(desk->quorum());
}
void crustacean_upheaval_exclusion_lament_silence(CrustaceanUpheavalExclusionDesk* desk) {
	desk->lamentSilence();
}
void crustacean_upheaval_exclusion_conclude(CrustaceanUpheavalExclusionDesk* desk) {
	desk->conclude();
}

void crustacean_upheaval_knock_drop(CrustaceanUpheavalKnockDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_upheaval_knock_take_turn(CrustaceanUpheavalKnockDesk* desk) {
	return toOperation(desk->takeTurn());
}
void crustacean_upheaval_knock_hold_turn(CrustaceanUpheavalKnockDesk* desk) {
	desk->holdTurn();
}
CrustaceanOperation* crustacean_upheaval_knock_ask(CrustaceanUpheavalKnockDesk* desk) {
	return toOperation(desk->ask());
}
void crustacean_upheaval_knock_settle(CrustaceanUpheavalKnockDesk* desk, int32_t isGranted) {
	desk->settle(isGranted);
}

void crustacean_upheaval_reboot_drop(CrustaceanUpheavalRebootDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_upheaval_reboot_list_workers(CrustaceanUpheavalRebootDesk* desk) {
	return toOperation(desk->listWorkers());
}
uint64_t crustacean_upheaval_reboot_requested(CrustaceanUpheavalRebootDesk* desk) {
	return desk->requested();
}
int32_t crustacean_upheaval_reboot_worker(CrustaceanUpheavalRebootDesk* desk, size_t place) {
	return desk->worker(place);
}
void crustacean_upheaval_reboot_knock(CrustaceanUpheavalRebootDesk* desk, size_t place) {
	desk->knock(place);
}
CrustaceanOperation* crustacean_upheaval_reboot_all_heard(CrustaceanUpheavalRebootDesk* desk) {
	return toOperation(desk->allHeard());
}
uint64_t crustacean_upheaval_reboot_silent(CrustaceanUpheavalRebootDesk* desk) {
	return desk->silent();
}
void crustacean_upheaval_reboot_send(CrustaceanUpheavalRebootDesk* desk, size_t place) {
	desk->send(place);
}
void crustacean_upheaval_reboot_settle(CrustaceanUpheavalRebootDesk* desk, int32_t isGranted) {
	desk->settle(isGranted);
}
}

Future<Void> crustaceanInspectCheckpoint(CrustaceanUpheavalShardDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_upheaval_shard_run(desk, completion);
	});
}

Future<Void> crustaceanSweepCheckpoints(CrustaceanUpheavalSweepDesk* desk, double patience, double moved) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_upheaval_sweep_run(desk, patience, moved, completion);
	});
}

Future<Void> crustaceanWeighExclusion(CrustaceanUpheavalExclusionDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_upheaval_exclusion_run(desk, completion);
	});
}

Future<Void> crustaceanKnock(CrustaceanUpheavalKnockDesk* desk, double patience) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_upheaval_knock_run(desk, patience, completion);
	});
}

Future<Void> crustaceanReboot(CrustaceanUpheavalRebootDesk* desk) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_upheaval_reboot_run(desk, completion);
	});
}
