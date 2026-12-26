#pragma once
#include "CrustaceanDatabase.h"
#include "CrustaceanEnlisting.h"
#include "CrustaceanFlow.h"
#include "CrustaceanRoster.h"
#include "CrustaceanWiggle.h"
#include "fdbserver/DataDistribution.actor.h"

enum class CrustaceanGuardRecorded : int32_t { Nothing, Healthy, Unhealthy };
enum class CrustaceanGuardChange : int32_t { Fewer = -1, More = 1 };
struct CrustaceanGuardHealth {
	CrustaceanTeamAnswer failed, undesired, misconfigured, wiggling;
};
struct CrustaceanGuardVacancy {
	int64_t freshVersions;
	double recheckDelay;
};
struct CrustaceanGuardNeighbour {
	CrustaceanServer server;
	size_t shards;
	CrustaceanTeamAnswer failed, undesired;
};
struct CrustaceanGuardAptitude {
	int32_t fitness, optimalTeams;
	CrustaceanTeamAnswer unfit;
};
struct CrustaceanGuardArrival {
	CrustaceanServer token, lastToken;
	CrustaceanTeamAnswer addressChanged, localityChanged, zoneChanged;
};
struct CrustaceanGuardProspects {
	size_t teams;
	CrustaceanTeamAnswer lastBuildFailed;
};
struct CrustaceanGuardListing {
	CrustaceanKey address;
	CrustaceanBan ban;
};
struct CrustaceanGuardOutdated {
	CrustaceanServer server;
	CrustaceanKey store;
};
struct CrustaceanGuardVitals {
	void* context;
	CrustaceanServer distributor;
	DatabaseContext* database;
	CrustaceanServer server;
	CrustaceanCalling calling;
	void (*release)(void*);
	void (*address)(void*, CrustaceanCollector<CrustaceanKey>);
	void (*zone)(void*, CrustaceanCollector<CrustaceanKey>);
	void (*shelteredZone)(void*, CrustaceanCollector<CrustaceanKey>);
	CrustaceanOperation* (*shelterChanged)(void*);
	CrustaceanTeamAnswer (*isShelterSettled)(void*);
	void (*endShelter)(void*);
	void (*forgetShelter)(void*);
	CrustaceanGuardRecorded (*recorded)(void*);
	void (*record)(void*, CrustaceanGuardHealth);
	void (*countUnhealthy)(void*, CrustaceanGuardChange);
	void (*recruitAgain)(void*);
	void (*wantTeams)(void*);
	CrustaceanOperation* (*revived)(void*);
	CrustaceanOperation* (*lost)(void*);
	CrustaceanTeamAnswer (*isAvailable)(void*);
	CrustaceanGuardVacancy (*vacancy)(void*);
	CrustaceanOperation* (*isVacant)(void*, CrustaceanBackupTransaction*);
	int32_t (*shards)(void*);
};
struct CrustaceanGuardClerk {
	void* context;
	CrustaceanServer distributor;
	DatabaseContext* database;
	CrustaceanServer server;
	CrustaceanCalling calling;
	void (*release)(void*);
	CrustaceanOperation* (*identify)(void*);
	CrustaceanTeamAnswer (*isUnsupported)(void*);
	void (*draft)(void*);
	void (*entries)(void*, CrustaceanCollector<CrustaceanKey>);
	CrustaceanOutcome (*keepAge)(void*, CrustaceanKey);
	void (*drafted)(void*, CrustaceanCollector<CrustaceanKey>);
	void (*token)(void*, CrustaceanCollector<CrustaceanKey>);
	CrustaceanTeamAnswer (*isWanted)(void*);
	CrustaceanTeamAnswer (*isRetiring)(void*);
	void (*retire)(void*);
	void (*enqueue)(void*);
};
struct CrustaceanGuardDepot {
	void* context;
	CrustaceanServer distributor;
	double firstDelay;
	void (*release)(void*);
	size_t (*servers)(void*);
	CrustaceanOperation* (*calm)(void*);
	int32_t (*migration)(void*);
	void (*configured)(void*, CrustaceanCollector<CrustaceanKey>);
	void (*outdated)(void*, CrustaceanCollector<CrustaceanGuardOutdated>);
	void (*condemn)(void*, CrustaceanServer);
};
struct CrustaceanGuardWard {
	void* context;
	CrustaceanServer distributor;
	CrustaceanServer server;
	CrustaceanCalling calling;
	CrustaceanTeamAnswer primary;
	void (*release)(void*);
	CrustaceanGuardVitals (*vitals)(void*);
	CrustaceanGuardClerk (*clerk)(void*);
	CrustaceanOperation* (*measured)(void*);
	size_t (*desiredTeams)(void*);
	CrustaceanTeamAnswer (*isLagging)(void*);
	CrustaceanTeamAnswer (*isLocal)(void*);
	CrustaceanTeamAnswer (*isWellPlaced)(void*);
	CrustaceanTeamAnswer (*isStoreDue)(void*);
	void (*address)(void*, CrustaceanCollector<CrustaceanKey>);
	void (*process)(void*, CrustaceanCollector<CrustaceanKey>);
	size_t (*shards)(void*);
	void (*neighbours)(void*, CrustaceanCollector<CrustaceanGuardNeighbour>);
	void (*rouse)(void*, CrustaceanTeamServers);
	CrustaceanGuardAptitude (*aptitude)(void*);
	void (*listings)(void*, CrustaceanCollector<CrustaceanGuardListing>);
	CrustaceanWiggleFound (*wiggling)(void*);
	void (*expectNothing)(void*);
	void (*expectNeighbour)(void*, CrustaceanServer);
	void (*expectOptimalTeams)(void*);
	void (*expectListings)(void*);
	CrustaceanOperation* (*expected)(void*);
	CrustaceanTeamAnswer (*isEnabled)(void*);
	void (*expel)(void*);
	void (*recruitAgain)(void*);
	void (*wantTeams)(void*);
	void (*buildAgain)(void*);
	CrustaceanGuardProspects (*prospects)(void*);
	CrustaceanOperation* (*released)(void*);
	void (*finishUpdate)(void*);
	CrustaceanOperation* (*remove)(void*);
	void (*depart)(void*);
	CrustaceanOperation* (*moved)(void*);
	CrustaceanGuardArrival (*arrival)(void*);
	void (*adopt)(void*);
	size_t (*residents)(void*);
	void (*razeMachine)(void*);
	void (*leaveMachine)(void*);
	void (*findMachine)(void*);
	CrustaceanTeamAnswer (*rehouse)(void*, CrustaceanTeamAnswer);
	CrustaceanTeamAnswer (*isDiscarding)(void*);
	void (*discard)(void*);
	void (*followMoves)(void*);
	CrustaceanOperation* (*storeCondemned)(void*);
	void (*stores)(void*, CrustaceanCollector<CrustaceanKey>);
	CrustaceanOperation* (*roused)(void*);
	void (*rest)(void*);
	CrustaceanOperation* (*lagChanged)(void*);
	CrustaceanOperation* (*lagPolicyChanged)(void*);
	CrustaceanOperation* (*queueChanged)(void*);
	int64_t (*queue)(void*);
	int64_t (*queueThreshold)(void*);
	void (*rebalance)(void*);
	void (*traceTeams)(void*);
	CrustaceanTeamAnswer (*hearsFaults)(void*);
	void (*complain)(void*, int32_t);
};

extern "C" {
uint64_t crustacean_guard_run(CrustaceanGuardWard, int64_t added, CrustaceanCompletion);
uint64_t crustacean_guard_clear_outdated(CrustaceanGuardDepot, CrustaceanCompletion);
}

struct CrustaceanGuardContext {
	DDTeamCollection* collection;
	Reference<TCServerInfo> server;
	Promise<Void> errorOut;
	const DDEnabledState* enabled;
	Future<std::pair<StorageServerInterface, ProcessClass>> interfaceChanged;
	std::vector<Future<Void>> changes;
};
struct CrustaceanGuardVitalsContext {
	DDTeamCollection* collection;
	TCServerInfo* server;
	StorageServerInterface interface;
};
struct CrustaceanGuardClerkContext {
	DDTeamCollection* collection;
	TCServerInfo* server;
	KeyBackedObjectMap<UID, StorageMetadataType, decltype(IncludeVersion())> metadata;
	StorageMetadataType draft;
};
inline void crustaceanGuardTell(CrustaceanCollector<CrustaceanKey> text, const std::string& told) {
	text(crustaceanEnlistText(told));
}
