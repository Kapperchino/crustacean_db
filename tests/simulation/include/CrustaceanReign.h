#pragma once
#include "CrustaceanAttempt.h"
#include "fdbserver/ClusterController.actor.h"

struct CrustaceanVigilance {
	double reaction, slopeDuringRecovery, secondsUntilCertain, interlude;
};
struct CrustaceanPalace {
	void* context;
	uint64_t id[2];
	CrustaceanOperation* (*recruit)(void* context);
	int32_t (*enthrone)(void* context);
	void (*noteRecovery)(void* context);
	CrustaceanOperation* (*recovery)(void* context);
	int32_t (*registered)(void* context);
	CrustaceanOperation* (*downfall)(void* context, double reaction, double slope);
	CrustaceanOperation* (*news)(void* context);
	CrustaceanOperation* (*dispatch)(void* context);
	int32_t (*acknowledge)(void* context);
	CrustaceanOperation* (*desertion)(void* context);
	int32_t (*resigning)(void* context);
	void (*noteLoss)(void* context);
	void (*noteFailure)(void* context, int32_t code);
	void (*abandon)(void* context);
	CrustaceanOperation* (*settleActors)(void* context);
	void (*clearActors)(void* context);
	CrustaceanOperation* (*rest)(void* context);
	void (*dismissRequests)(void* context);
	void (*release)(void* context);
	CrustaceanVigilance vigilance;
};

extern "C" uint64_t crustacean_endure(CrustaceanPalace, CrustaceanCompletion);

Future<Void> crustaceanReign(ClusterControllerData*, ClusterControllerData::DBInfo*, ServerCoordinators);
