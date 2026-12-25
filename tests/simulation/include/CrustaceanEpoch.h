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
int64_t crustacean_first_version(int64_t previousEnd, int64_t gap, int64_t floor);
}

Future<Void> crustaceanHoldForOldGenerations(size_t oldGenerations);
Version crustaceanFirstVersion(Version previousEnd, int64_t gap, Version floor);
