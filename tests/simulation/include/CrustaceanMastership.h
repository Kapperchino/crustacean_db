#pragma once
#include "CrustaceanFlow.h"
#include "fdbserver/ClusterController.actor.h"

struct CrustaceanNominee {
	int32_t code, fitness, besideController;
};
struct CrustaceanThrone {
	void* context;
	uint64_t id[2];
	int32_t (*patient)(void* context);
	CrustaceanNominee (*nominate)(void* context);
	CrustaceanOperation* (*summon)(void* context);
	CrustaceanOperation* (*forcedFailure)(void* context);
	void (*crown)(void* context);
	void (*release)(void* context);
	int32_t expected;
	double retry, spin;
};

extern "C" {
uint64_t crustacean_settle_mastership(CrustaceanThrone, CrustaceanCompletion);
}

Future<Void> crustaceanRecruitMaster(ClusterControllerData*, ClusterControllerData::DBInfo*, MasterInterface* master);
