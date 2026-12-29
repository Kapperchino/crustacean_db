#pragma once
#include "CrustaceanAttempt.h"
#include "fdbserver/ClusterController.actor.h"
#include "fdbserver/ClusterRecovery.actor.h"

struct CrustaceanRealm {
	void* context;
	int32_t (*enter)(void* context, int32_t stage);
	CrustaceanOperation* (*readState)(void* context);
	int32_t (*inherit)(void* context);
	CrustaceanOperation* (*settleBacklog)(void* context);
	CrustaceanOperation* (*lockState)(void* context);
	int32_t (*predecessorKnown)(void* context);
	CrustaceanOperation* (*predecessorChange)(void* context);
	int32_t (*followPredecessor)(void* context);
	int32_t (*startMinimumDuration)(void* context);
	int32_t (*announce)(void* context);
	CrustaceanOperation* (*rebuild)(void* context);
	CrustaceanOperation* (*announcement)(void* context);
	CrustaceanOperation* (*epochEnd)(void* context);
	CrustaceanAnswer (*settle)(void* context);
	int32_t (*commit)(void* context);
	CrustaceanOperation* (*rehearse)(void* context);
	int32_t (*rehearsed)(void* context);
	int32_t (*acknowledge)(void* context);
	CrustaceanOperation* (*confirmation)(void* context);
	int32_t (*trackLogs)(void* context);
	CrustaceanOperation* (*durable)(void* context);
	int32_t (*serve)(void* context, double duration);
	void (*release)(void* context);
};

extern "C" uint64_t crustacean_recover(CrustaceanRealm, CrustaceanCompletion);

Future<Void> crustaceanRecover(Reference<ClusterRecoveryData>);
