#pragma once
#include "CrustaceanAttempt.h"
#include "fdbserver/ClusterRecovery.actor.h"

struct CrustaceanCensus {
	uint64_t logSets, expectedLogSets, oldGenerations;
};
struct CrustaceanSurvey {
	int32_t code;
	CrustaceanCensus census;
	CrustaceanOperation* change;
};
struct CrustaceanLogKeeper {
	void* context;
	CrustaceanSurvey (*survey)(void* context);
	CrustaceanOperation* (*write)(void* context, int32_t final);
	void (*declareDurable)(void* context);
	CrustaceanOperation* (*minimumDuration)(void* context);
	int32_t (*releaseOldLogs)(void* context);
	int32_t (*stage)(void* context);
	void (*advance)(void* context, int32_t stage);
	void (*registerRecovery)(void* context);
	void (*retire)(void* context);
	void (*release)(void* context);
};

extern "C" {
uint64_t crustacean_track_log_recovery(CrustaceanLogKeeper, CrustaceanCompletion);
}

Future<Void> crustaceanTrackLogRecovery(Reference<ClusterRecoveryData>,
                                        Reference<AsyncVar<Reference<ILogSystem>>> oldLogSystems,
                                        Future<Void> minimumDuration);
