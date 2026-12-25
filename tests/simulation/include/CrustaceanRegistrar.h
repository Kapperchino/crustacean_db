#pragma once
#include "CrustaceanAttempt.h"
#include "fdbserver/ClusterController.actor.h"
#include "fdbserver/ClusterRecovery.actor.h"

struct CrustaceanReignRegistry {
	void* context;
	void (*listen)(void* context);
	CrustaceanOperation* (*summons)(void* context);
	int32_t (*announce)(void* context);
	int32_t (*standing)(void* context);
	void (*publishLogs)(void* context);
	CrustaceanOperation* (*enroll)(void* context, int32_t proxies);
	void (*release)(void* context);
};

extern "C" uint64_t crustacean_keep_registered(CrustaceanReignRegistry, CrustaceanCompletion);

Future<Void> crustaceanKeepRegistered(Reference<ClusterRecoveryData>, Reference<ILogSystem>);
