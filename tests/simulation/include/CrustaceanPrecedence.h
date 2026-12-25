#pragma once
#include "CrustaceanItems.h"
#include "CrustaceanFlow.h"
#include "fdbserver/ClusterController.actor.h"

struct CrustaceanPreference {
	int32_t present;
	CrustaceanReignItems<CrustaceanKey> dataCenters;
};
struct CrustaceanProposal {
	int32_t controllerFirst;
	CrustaceanPreference preference;
};
struct CrustaceanReignCandidate {
	CrustaceanKey dataCenter;
	uint8_t proximity, fitness, withdrawn;
	uint64_t index;
};
struct CrustaceanPrecinct {
	void* context;
	uint64_t id[2];
	void (*desired)(void* context, void* receiver, void (*receive)(void* receiver, const CrustaceanPreference&));
	CrustaceanOperation* (*desiredChange)(void* context);
	void (*proposal)(void* context, void* receiver, void (*receive)(void* receiver, const CrustaceanProposal&));
	CrustaceanOperation* (*proposalChange)(void* context);
	void (*propose)(void* context, const CrustaceanProposal&);
	void (*adopt)(void* context, const CrustaceanProposal&);
	void (*controller)(void* context,
	                   void* receiver,
	                   void (*receive)(void* receiver, CrustaceanReignItems<CrustaceanReignCandidate>));
	void (*informController)(void* context, uint8_t proximity);
	void (*others)(void* context, void* receiver, void (*receive)(void* receiver, CrustaceanReignItems<CrustaceanReignCandidate>));
	void (*inform)(void* context, uint64_t index, uint8_t proximity);
	double registration, quiet, rank;
};

extern "C" {
uint64_t crustacean_follow_desired(CrustaceanPrecinct, CrustaceanCompletion);
uint64_t crustacean_follow_proposals(CrustaceanPrecinct, CrustaceanCompletion);
}

Future<Void> crustaceanFollowDesired(ClusterControllerData*);
Future<Void> crustaceanFollowProposals(ClusterControllerData*);
