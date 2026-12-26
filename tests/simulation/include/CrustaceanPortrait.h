#pragma once
#include "CrustaceanGuard.h"
#include "fdbserver/DDTxnProcessor.h"

struct CrustaceanPortraitPose {
	double interval;
	int32_t yieldEvery, desiredPerServer, mostPerServer;
};
struct CrustaceanPortraitCanvas {
	int32_t teamSize;
	size_t servers, teams, machines, machineTeams;
};
struct CrustaceanPortraitServerSketch {
	CrustaceanServer server;
	size_t teams;
	CrustaceanTeamAnswer isDesired;
	int64_t dataInFlight, readInFlight;
	CrustaceanTeamAnswer isPaused, isMeasured;
	int64_t available, capacity, load;
	CrustaceanTeamAnswer hasStatistics;
	double cpu;
};
struct CrustaceanPortraitStandingSketch {
	CrustaceanServer server;
	CrustaceanTeamAnswer hasMachine, hasHealthyMachine;
	int64_t machineTeams;
	CrustaceanTeamAnswer isKnown, isUnhealthy, isWiggling, isFailed, isUndesired, isMisconfigured, isInitialized, barsRecruits;
};
struct CrustaceanPortraitTeamSketch {
	CrustaceanTeamAnswer isHealthy;
	size_t size;
	int64_t dataInFlight, load;
	double readLoad, cpu;
	int64_t readInFlight, available;
	double availableRatio;
	CrustaceanTeamAnswer isOptimal, isMisconfigured;
	int32_t priority;
	CrustaceanTeamAnswer isPaused;
	size_t shards;
};
struct CrustaceanPortraitMachineSketch {
	CrustaceanTeamAnswer isFound;
	size_t servers;
	CrustaceanTeamAnswer hasHealthyServer;
	size_t teams;
};
struct CrustaceanPortraitSitter {
	void* context;
	CrustaceanServer distributor;
	CrustaceanTeamAnswer primary;
	CrustaceanPortraitPose pose;
	void (*release)(void*);
	CrustaceanOperation* (*asked)(void*);
	CrustaceanPortraitCanvas (*capture)(void*);
	CrustaceanPortraitServerSketch (*server)(void*, size_t);
	void (*serverMachine)(void*, size_t, CrustaceanCollector<CrustaceanKey>);
	CrustaceanPortraitStandingSketch (*standing)(void*, size_t);
	void (*locality)(void*, size_t, CrustaceanCollector<CrustaceanKey>);
	CrustaceanPortraitTeamSketch (*team)(void*, size_t);
	void (*teamName)(void*, size_t, CrustaceanCollector<CrustaceanKey>);
	void (*teamMembers)(void*, size_t, CrustaceanCollector<CrustaceanKey>);
	CrustaceanPortraitMachineSketch (*machine)(void*, size_t);
	void (*machineName)(void*, size_t, CrustaceanCollector<CrustaceanKey>);
	void (*machineServers)(void*, size_t, CrustaceanCollector<CrustaceanKey>);
	size_t (*machineTeam)(void*, size_t);
	void (*machineTeamMembers)(void*, size_t, CrustaceanCollector<CrustaceanKey>);
};

extern "C" {
uint64_t crustacean_portrait_print(CrustaceanPortraitSitter, CrustaceanCompletion);
}

struct CrustaceanPortraitContext {
	Reference<DDTeamCollection> collection;
	int32_t teamSize;
	std::vector<Reference<TCServerInfo>> servers;
	std::map<UID, ServerStatus> standings;
	std::vector<Reference<TCTeamInfo>> teams;
	std::map<Standalone<StringRef>, Reference<TCMachineInfo>> machines;
	std::vector<std::pair<Standalone<StringRef>, Reference<TCMachineInfo>>> listedMachines;
	std::vector<Reference<TCMachineTeamInfo>> machineTeams;
};
