#pragma once
#include <functional>
#include "CrustaceanStatusDocument.h"
#include "fdbserver/ServerDBInfo.actor.h"

#ifdef CRUSTACEAN_SHADOW
using CrustaceanStatusTally = std::function<JsonBuilderObject(const std::vector<std::string>&)>;

struct CrustaceanStatusCase {
	std::vector<TraceEventFields> dataEvents;
	int copiesRemaining;
	DatabaseConfiguration configuration;
	std::vector<WorkerDetails> workers, scattered;
	ServerCoordinators coordinators;
	std::vector<NetworkAddress> coordinatorAddresses;
	Reference<AsyncVar<ServerDBInfo>> db;
	CrustaceanSeats seats;
	CrustaceanSurvivors survivors;
	TraceEventFields ratekeeper;
	double released, limit;

	static CrustaceanStatusCase sound();
	static CrustaceanStatusCase damaged();
};

void crustaceanRehearse(const CrustaceanStatusTally&);
void crustaceanConform(const JsonBuilderObject& cluster);
#endif
