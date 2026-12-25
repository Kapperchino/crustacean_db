#pragma once
#include "CrustaceanMuster.h"
#include "CrustaceanRecollection.h"
#include "CrustaceanRegent.h"

struct CrustaceanWorkshop {
	void* context;
	int32_t (*begin)(void* context);
	CrustaceanOperation* (*popped)(void* context);
	CrustaceanAnnals* (*annals)(void* context);
	int32_t (*adopt)(void* context);
	CrustaceanMuster (*muster)(void* context);
	CrustaceanRegency* (*throne)(void* context, double seconds);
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
