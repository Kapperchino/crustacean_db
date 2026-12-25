#pragma once
#include "CrustaceanFlow.h"
#include "fdbserver/ClusterRecovery.actor.h"

struct CrustaceanBacklog {
	uint64_t oldGenerations;
	double overridden, stopping, slowing, secondsEach, calming;
	void (*calm)();
};

extern "C" {
uint64_t crustacean_hold_for_old_generations(CrustaceanBacklog, CrustaceanCompletion);
}

Future<Void> crustaceanHoldForOldGenerations(size_t oldGenerations);
