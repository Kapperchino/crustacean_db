#pragma once
#include "CrustaceanAttempt.h"
#include "fdbserver/ClusterController.actor.h"
#include "fdbserver/ClusterRecovery.actor.h"

using CrustaceanTransactions = std::vector<Standalone<CommitTransactionRef>>;

struct CrustaceanWorkshop {
	void* context;
	int32_t (*begin)(void* context);
	CrustaceanOperation* (*popped)(void* context);
	CrustaceanOperation* (*readSystem)(void* context);
	int32_t (*adopt)(void* context);
	int32_t (*recruit)(void* context);
	CrustaceanOperation* (*recruits)(void* context);
	CrustaceanOperation* (*emergency)(void* context, double seconds);
	CrustaceanAnswer (*amend)(void* context);
	int32_t (*conclude)(void* context);
	void (*release)(void* context);
	double seconds, growth, ceiling;
};

extern "C" uint64_t crustacean_rebuild(CrustaceanWorkshop, CrustaceanCompletion);

Future<Void> crustaceanRebuild(Reference<ClusterRecoveryData>,
                               Reference<ILogSystem> oldLogSystem,
                               std::vector<StorageServerInterface>* seedServers,
                               CrustaceanTransactions* changes,
                               Future<Version> popped);
