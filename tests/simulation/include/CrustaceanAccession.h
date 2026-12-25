#pragma once
#include "CrustaceanFlow.h"
#include "fdbserver/ClusterController.actor.h"

struct CrustaceanReignTenure {
	uint64_t master[2];
	int64_t registrations;
};

struct CrustaceanClaim {
	CrustaceanReignTenure tenure;
	int32_t stage;
	size_t oldGenerations;
	int32_t configured;
};

struct CrustaceanChancery {
	void* context;
	void (*acknowledge)(void* context);
	CrustaceanReignTenure (*known)(void* context);
	void (*turnAway)(void* context);
	void (*countGenerations)(void* context);
	void (*record)(void* context);
	void (*configure)(void* context, int32_t committed);
	void (*draft)(void* context);
	int32_t (*differs)(void* context, int32_t field);
	void (*amend)(void* context, int32_t field);
	void (*publish)(void* context);
	void (*reconsider)(void* context);
};

extern "C" CrustaceanOutcome crustacean_register_master(CrustaceanChancery, CrustaceanClaim);

void crustaceanRegisterMaster(ClusterControllerData*, const RegisterMasterRequest&);
