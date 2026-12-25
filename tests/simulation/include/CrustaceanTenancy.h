#pragma once
#include "CrustaceanRoster.h"

struct CrustaceanMachineSize {
	size_t servers, teams;
};
extern "C" {
void crustacean_team_open(const TCTeamInfo*, int32_t priority);
void crustacean_team_close(const TCTeamInfo*);
int32_t crustacean_team_unhealthy(const TCTeamInfo*);
void crustacean_team_assess(const TCTeamInfo*, int32_t unhealthy);
CrustaceanTeamAnswer crustacean_team_configuration(const TCTeamInfo*);
void crustacean_team_configure(const TCTeamInfo*, CrustaceanTeamAnswer wrong);
int32_t crustacean_team_priority(const TCTeamInfo*);
void crustacean_team_prioritize(const TCTeamInfo*, int32_t priority);
void crustacean_roster_teams_of(const void* owner, CrustaceanServer, void* list, void (*add)(void* list, TCTeamInfo*));
TCTeamInfo* crustacean_roster_first_lodger(const void* owner, const TCMachineTeamInfo*);
size_t crustacean_roster_lodger_count(const void* owner, const TCMachineTeamInfo*);
void crustacean_roster_residence(const void* owner, CrustaceanServer, void* list, void (*add)(void* list, CrustaceanKey));
void crustacean_roster_residents(const void* owner,
                                 CrustaceanKey machine,
                                 void* list,
                                 void (*add)(void* list, CrustaceanServer));
CrustaceanMachineSize crustacean_roster_machine_size(const void* owner, CrustaceanKey machine);
int32_t crustacean_roster_machine_healthy(const void* owner, CrustaceanKey machine);
TCMachineTeamInfo* crustacean_roster_machine_team_of(const void* owner, CrustaceanMachines sorted);
int32_t crustacean_roster_housed(const void* owner, CrustaceanTeamServers);
int64_t crustacean_roster_first_team_with(const void* owner, CrustaceanServer, size_t from);
void crustacean_roster_forget(const void* owner, CrustaceanServer);
}

class CrustaceanTenancy {
public:
	using Teams = std::vector<Reference<TCTeamInfo>>;

	explicit CrustaceanTenancy(const DDTeamCollection* owner) : owner(owner) {}

	Teams teamsOf(const UID& server) const {
		Teams teams;
		crustacean_roster_teams_of(owner, crustaceanServer(server), &teams, addTeam);
		return teams;
	}

	Reference<TCTeamInfo> firstLodger(const TCMachineTeamInfo& machineTeam) const {
		const auto team = crustacean_roster_first_lodger(owner, &machineTeam);
		return team ? Reference<TCTeamInfo>::addRef(team) : Reference<TCTeamInfo>();
	}

	size_t lodgerCount(const TCMachineTeamInfo& machineTeam) const {
		return crustacean_roster_lodger_count(owner, &machineTeam);
	}

	Optional<Key> residence(const UID& server) const {
		Optional<Key> machine;
		crustacean_roster_residence(owner, crustaceanServer(server), &machine, [](void* machine, CrustaceanKey name) {
			*static_cast<Optional<Key>*>(machine) = Key(toRef(name));
		});
		return machine;
	}

	std::vector<UID> residents(const Key& machine) const {
		std::vector<UID> servers;
		crustacean_roster_residents(owner, toCrustacean(machine), &servers, crustaceanCollect);
		return servers;
	}

	CrustaceanMachineSize sizeOf(const Key& machine) const {
		return crustacean_roster_machine_size(owner, toCrustacean(machine));
	}

	bool isHealthy(const Key& machine) const { return crustacean_roster_machine_healthy(owner, toCrustacean(machine)); }

	bool isHoused(const TCTeamInfo& team) const {
		const auto servers = crustaceanServers(team.getServerIDs());
		return crustacean_roster_housed(owner, { servers.data(), servers.size() });
	}

	int64_t firstTeamWith(const UID& server, int64_t from) const {
		return crustacean_roster_first_team_with(owner, crustaceanServer(server), from);
	}

	Reference<TCMachineTeamInfo> machineTeamOf(const std::vector<Key>& sorted) const {
		std::vector<CrustaceanKey> machines;
		for (const auto& machine : sorted) {
			machines.push_back(toCrustacean(machine));
		}
		const auto team = crustacean_roster_machine_team_of(owner, { machines.data(), machines.size() });
		return team ? Reference<TCMachineTeamInfo>::addRef(team) : Reference<TCMachineTeamInfo>();
	}

private:
	static void addTeam(void* teams, TCTeamInfo* team) {
		static_cast<Teams*>(teams)->push_back(Reference<TCTeamInfo>::addRef(team));
	}

	const DDTeamCollection* owner;
};

class CrustaceanLingeringInterfaces {
public:
	static void keep(const StorageServerInterface& server) { instance().servers.push_back(server); }

private:
	static CrustaceanLingeringInterfaces& instance() {
		static auto& lingering = *new CrustaceanLingeringInterfaces();
		return lingering;
	}

	std::vector<StorageServerInterface> servers;
};
