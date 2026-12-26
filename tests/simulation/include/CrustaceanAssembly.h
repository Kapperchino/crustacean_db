#pragma once
#include "CrustaceanGuard.h"

struct CrustaceanAssemblyQuotas {
	int32_t teamSize, relief, desiredPerMember, mostPerMember;
	double absenceLimit;
};
struct CrustaceanAssemblyHoldings {
	size_t servers, teams, badTeams, machines, machineTeams;
};
struct CrustaceanAssemblySpread {
	int64_t least, most;
};
struct CrustaceanAssemblyTally {
	int32_t healthyServers, healthyMachines, healthyMachineTeams;
	CrustaceanAssemblySpread perServer, perMachine;
	CrustaceanTeamAnswer awaitsBuilding;
};
enum class CrustaceanAssemblyAchievement : int32_t { Succeeded, Failed };
struct CrustaceanAssemblyWorkshop {
	void* context;
	CrustaceanServer distributor;
	CrustaceanTeamAnswer primary;
	void (*release)(void*);
	CrustaceanAssemblyQuotas (*quotas)(void*);
	void (*topic)(void*, CrustaceanCollector<CrustaceanKey>);
	CrustaceanAssemblyHoldings (*holdings)(void*);
	CrustaceanAssemblyTally (*tally)(void*);
	CrustaceanTeamAnswer (*isRescued)(void*);
	size_t (*gather)(void*);
	void (*ableMembers)(void*, size_t, CrustaceanCollector<CrustaceanServer>);
	size_t (*teamsOf)(void*, CrustaceanServer);
	void (*members)(void*, CrustaceanServer, size_t, CrustaceanCollector<CrustaceanServer>);
	CrustaceanTeamAnswer (*satisfies)(void*, CrustaceanTeamServers);
	void (*select)(void*, CrustaceanTeamServers, CrustaceanCollector<CrustaceanServer>);
	void (*adopt)(void*, CrustaceanTeamServers);
	void (*endRescue)(void*);
	CrustaceanOperation* (*restarted)(void*);
	CrustaceanTeamAnswer (*awaitsRecruit)(void*);
	CrustaceanOperation* (*absenceChanged)(void*);
	CrustaceanBuildPlan (*plan)(void*);
	void (*mark)(void*, CrustaceanAssemblyAchievement);
	CrustaceanTeamAnswer (*lacksTeams)(void*);
	int32_t (*build)(void*, int64_t, int64_t, int64_t);
	void (*judgeQuality)(void*);
};
struct CrustaceanAssemblyForeman {
	void* context;
	void (*release)(void*);
	CrustaceanOperation* (*rested)(void*);
	CrustaceanTeamAnswer (*isBuilding)(void*);
	CrustaceanOperation* (*built)(void*);
	CrustaceanTeamAnswer (*takesOrder)(void*);
	void (*start)(void*);
};
struct CrustaceanAssemblyHerald {
	void* context;
	double delay;
	void (*release)(void*);
	CrustaceanOperation* (*signalled)(void*);
	CrustaceanTeamAnswer (*announces)(void*);
	CrustaceanServer (*distributor)(void*);
	void (*topic)(void*, CrustaceanCollector<CrustaceanKey>);
};

extern "C" {
uint64_t crustacean_assembly_assemble(CrustaceanAssemblyWorkshop, CrustaceanCompletion);
uint64_t crustacean_assembly_check_teams(CrustaceanAssemblyForeman, CrustaceanCompletion);
uint64_t crustacean_assembly_announce_tracking(CrustaceanAssemblyHerald, CrustaceanCompletion);
void crustacean_assembly_report_teams(CrustaceanAssemblyWorkshop);
}

struct CrustaceanAssemblyWorkshopContext {
	DDTeamCollection* collection;
	std::vector<Reference<TCTeamInfo>> gathered;
};
struct CrustaceanAssemblyHeraldContext {
	DDTeamCollection* collection;
	Future<Void> signal;
};
