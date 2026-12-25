#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanReplicaPlacement.h"
#include "fdbserver/DDTeamCollection.h"
#include "fdbserver/Knobs.h"

struct CrustaceanServer {
	uint64_t high, low;
};
struct CrustaceanTeamServers {
	const CrustaceanServer* first;
	size_t count;
};
struct CrustaceanMachines {
	const CrustaceanKey* first;
	size_t count;
};
struct CrustaceanGoals {
	CrustaceanKey policy;
	size_t teamSize, desiredPerServer, mostPerServer, attempts;
	int64_t overlapPenalty;
	size_t extraWhenStuck;
	int32_t machineTeamsAsServerTeams, needsLocality;
};
struct CrustaceanSpread {
	int64_t least, most;
};
struct CrustaceanTeamCensus {
	size_t healthyServers, healthyMachines;
	CrustaceanSpread teamsOnServer, machineTeamsOnMachine;
};
struct CrustaceanPick {
	int64_t position;
	size_t count;
};
struct CrustaceanBuilt {
	size_t teams, desiredMachineTeams, mostMachineTeams, healthyMachines;
};
struct CrustaceanYard {
	void* collection;
	int32_t primary;
	void (*raiseMachineTeam)(void* collection, CrustaceanMachines);
	void (*raiseTeam)(void* collection, CrustaceanTeamServers);
	void (*surveyMachines)(void* collection);
	void (*foundNoServer)(void* collection);
	void (*fellShort)(void* collection, int32_t ofServerTeams);
};
struct CrustaceanFigures {
	int64_t load, readLoad, available, capacity, queue, dataInFlight, readInFlight;
	double cpu;
	int32_t measured, hasCpu;
};
struct CrustaceanCrew {
	const CrustaceanFigures* first;
	size_t count;
};
struct CrustaceanSpaceRules {
	double cutoff, target, leastRatio, buffer;
	int64_t leastSpace;
};
struct CrustaceanRules {
	CrustaceanSpaceRules space;
	double spacePivot, cpuPivot, mostCpu, queuePercentile;
	size_t options, tries, mostShards;
};
struct CrustaceanPivots {
	double space, cpu, leastCpu;
};
struct CrustaceanTeamRequest {
	int32_t prefersSources, considersEveryTeam, prefersLowDisk, prefersLowReads, ranksByReads, needsShards;
	int32_t prefersFewShards, avoidsQueues, zeroHealthy;
	double inflightPenalty;
	CrustaceanTeamServers completeSources, paused;
};
enum class CrustaceanStuck : int32_t { Unchanged, Cleared, Longer };
struct CrustaceanChoice {
	TCTeamInfo* team;
	int32_t settled;
	CrustaceanStuck stuck;
	size_t unmeasured, overlong;
};
struct CrustaceanLedger {
	void* collection;
	CrustaceanServer distributor;
	int32_t primary;
	int32_t (*hasShards)(void* collection, CrustaceanTeamServers);
	size_t (*shards)(void* collection, CrustaceanTeamServers);
	void (*shortOfSpace)(void* collection, double pivot);
};
enum class CrustaceanTeamAnswer : int32_t { No, Yes };
enum class CrustaceanTrouble : int32_t { Failed, Undesired, Misconfigured, Wiggling };
enum class CrustaceanDuty : int32_t { Serving, Discarded, Redundant };
enum class CrustaceanCounting : int32_t { Ignored, Awaited, Counted };
enum class CrustaceanTeamHolding : int32_t { Nobody, Team, Untracked, Departed };
struct CrustaceanTroubles {
	const CrustaceanTrouble* first;
	size_t count;
};
struct CrustaceanSigns {
	size_t left;
	CrustaceanTeamAnswer undesired, misconfigured, wiggling;
};
struct CrustaceanTeamScene {
	CrustaceanTeamAnswer settled, noneHealthy, condemned, fit;
};
struct CrustaceanPriorities {
	int32_t healthy, wiggling, undesired, redundant, populateRegion, unhealthy, twoLeft, oneLeft, failed, noneLeft;
};
struct CrustaceanTeamSighting {
	CrustaceanSigns signs;
	CrustaceanTeamAnswer healthy, optimal, recheck, changed;
	int32_t priority;
	CrustaceanTeamAnswer joinedHealthy, joinedOptimal;
	int32_t healthyStep, optimalStep;
};
struct CrustaceanTracker {
	CrustaceanDuty duty;
	CrustaceanCounting counting;
	CrustaceanSigns signs;
	CrustaceanTeamAnswer settled, noneHealthy, healthy, optimal;
};
struct CrustaceanHolder {
	CrustaceanTeamHolding holding;
	int32_t priority;
};
struct CrustaceanHolders {
	const CrustaceanHolder* first;
	size_t count;
};
enum class CrustaceanNeed : int32_t { Usual, Relief };
struct CrustaceanBuildPlan {
	size_t healthyServers, zones;
	int64_t desired, most;
	size_t healthyTeams, usableTeams, wigglingTeams;
	int64_t wanted;
	CrustaceanNeed need;
};
struct CrustaceanLoads {
	double total, average, least;
	size_t servers, light;
};
enum class CrustaceanFound : int32_t { Unmeasured, Lacking, Idle, Loaded };
struct CrustaceanTeamBalance {
	CrustaceanFound found;
	CrustaceanServer server;
	CrustaceanLoads loads;
};
struct CrustaceanRoom {
	CrustaceanFound found;
	CrustaceanServer server;
};
struct CrustaceanStrain {
	int32_t relocations, healthyTeams, stuck, teams;
};
struct CrustaceanTolerance {
	int32_t relocations, stuck;
};
struct CrustaceanCaution {
	int32_t reserve, penalty;
};
enum class CrustaceanPause : int32_t { Running, Paused };
struct CrustaceanLargeTeam {
	CrustaceanTeamServers servers;
	size_t shards;
	int32_t unhealthy;
};
struct CrustaceanLargeTeams {
	const CrustaceanLargeTeam* first;
	size_t count;
};
struct CrustaceanTeamLimits {
	size_t teamSize, shards;
};
enum class CrustaceanHarvest : int32_t { Crowded, TooFew, Gathered };
struct CrustaceanGathering {
	CrustaceanHarvest outcome;
	int32_t satisfied;
	size_t count;
};
struct CrustaceanPressure {
	CrustaceanTeamAnswer noneHealthy, unhealthy, wiggling;
};
enum class CrustaceanWiggles : int32_t { Tolerated, Awaited };
enum class CrustaceanWatch : int32_t { Absent, Running, Paused };
enum class CrustaceanKind : int32_t { Machines, Servers };
struct CrustaceanTeamStock {
	size_t members, healthy, teams;
};
struct CrustaceanSurplus {
	size_t position, count, teams, desired;
};
struct CrustaceanClosing {
	size_t desired, healthy, removed;
};
struct CrustaceanTeamPace {
	double machineDelay, serverDelay, calmDelay, stallCheck, lowSpaceDelay, targetSpace, redundancy;
	size_t desiredPerMember;
	CrustaceanTeamAnswer yieldsToWiggle;
};
struct CrustaceanTeamGround {
	void* collection;
	CrustaceanServer distributor;
	CrustaceanTeamAnswer primary;
	CrustaceanTeamPace pace;
	CrustaceanPressure (*pressure)(void* collection);
	CrustaceanOperation* (*pressureChange)(void* collection);
	CrustaceanWatch (*watch)(void* collection);
	CrustaceanOperation* (*watchChange)(void* collection);
	CrustaceanOperation* (*ready)(void* collection);
	CrustaceanOperation* (*subsetAdded)(void* collection);
	CrustaceanOperation* (*discardedGone)(void* collection);
	void (*clearDiscarded)(void* collection);
	double (*spacePivot)(void* collection);
	CrustaceanTeamStock (*stock)(void* collection, CrustaceanKind);
	CrustaceanPick (*spare)(void* collection, CrustaceanKind);
	void (*discard)(void* collection, CrustaceanKind, CrustaceanSurplus);
	void (*finished)(void* collection, CrustaceanKind, CrustaceanClosing);
};
enum class CrustaceanBan : int32_t { None, Wiggling, Excluded, Failed };
struct CrustaceanBans {
	const CrustaceanBan* first;
	size_t count;
};
struct CrustaceanTeamVerdict {
	CrustaceanBan ban;
	size_t address;
};
enum class CrustaceanCalling : int32_t { Storage, Twin };
enum class CrustaceanRivalry : int32_t { Harmless, Prevailing, Yielding };
enum class CrustaceanFate : int32_t { Stays, Wiggles, Expelled };
struct CrustaceanCase {
	CrustaceanTeamAnswer lagging, outranked, misplaced, misconfigured;
	CrustaceanBan ban;
	CrustaceanCalling calling;
};
struct CrustaceanFitness {
	CrustaceanTeamAnswer undesired, misconfigured;
	CrustaceanFate fate;
};
struct CrustaceanTeamRecovery {
	CrustaceanTeamAnswer wasUnhealthy, unhealthy;
	CrustaceanCalling calling;
	size_t teams, desiredTeams;
	CrustaceanTeamAnswer lastBuildFailed;
};
struct CrustaceanTeamAddress {
	uint64_t family, high, low;
	int64_t port;
};
struct CrustaceanAddresses {
	const CrustaceanTeamAddress* first;
	size_t count;
};
enum class CrustaceanOccupation : int32_t { Blocking, Ignored };
struct CrustaceanTeamResident {
	CrustaceanTeamAddress address;
	CrustaceanOccupation occupation;
};
struct CrustaceanResidents {
	const CrustaceanTeamResident* first;
	size_t count;
};
struct CrustaceanTeamRegister {
	void* list;
	void (*crowded)(void* list, CrustaceanTeamAddress, size_t ignored);
	void (*exclude)(void* list, CrustaceanTeamAddress);
};
struct CrustaceanTwins {
	int64_t missing;
	size_t existing;
	CrustaceanTeamAnswer recruiting, noneHealthy;
};
enum class CrustaceanTeamHeld : int32_t { Nothing, Elsewhere, Here };
enum class CrustaceanTeamAssignment : int32_t { Alone, Hold, Pair };
enum class CrustaceanResponse : int32_t { Cancel, Kill, Recheck, Rest };
struct CrustaceanAudit {
	CrustaceanResponse response;
	size_t kills;
};
extern "C" {
uint64_t crustacean_thinning_calm(CrustaceanTeamGround, double extra, CrustaceanWiggles, CrustaceanCompletion);
uint64_t crustacean_thinning_clear_discarded(CrustaceanTeamGround, CrustaceanCompletion);
uint64_t crustacean_thinning_run(CrustaceanTeamGround, CrustaceanKind, CrustaceanCompletion);
CrustaceanTeamVerdict crustacean_fitness_worst_ban(CrustaceanBans);
CrustaceanRivalry crustacean_fitness_rivalry(CrustaceanTeamAnswer healthy, size_t itsShards, size_t ownShards);
CrustaceanFitness crustacean_fitness_judge(CrustaceanCase);
CrustaceanTeamAnswer crustacean_fitness_needs_teams(CrustaceanTeamRecovery);
void crustacean_recruiting_exclusions(CrustaceanResidents, CrustaceanAddresses barred, CrustaceanTeamRegister);
CrustaceanTeamAnswer crustacean_twins_need_audit(CrustaceanTwins);
CrustaceanTeamAnswer crustacean_twins_need_audit_when_unhealthy(CrustaceanTwins);
CrustaceanTeamAssignment crustacean_twins_assign(CrustaceanTwins, CrustaceanTeamAnswer teamExists, CrustaceanTeamHeld);
CrustaceanAudit crustacean_twins_audit(CrustaceanTwins);
CrustaceanGathering crustacean_roster_gather(const void* owner,
                                             CrustaceanGoals,
                                             CrustaceanTeamLimits,
                                             CrustaceanLargeTeams,
                                             void* members,
                                             void (*add)(void* members, CrustaceanServer));
CrustaceanHolder crustacean_roster_holder(const void* owner, CrustaceanTeamServers);
CrustaceanTracker crustacean_tracker_new(CrustaceanDuty,
                                         CrustaceanCounting,
                                         size_t size,
                                         CrustaceanTeamAnswer misconfigured,
                                         CrustaceanTeamAnswer noneHealthy);
CrustaceanTeamSighting crustacean_tracker_observe(CrustaceanTracker*,
                                              size_t size,
                                              CrustaceanTroubles,
                                              CrustaceanTeamScene,
                                              CrustaceanPriorities);
int32_t crustacean_tracker_shard_priority(CrustaceanDuty,
                                          int32_t own,
                                          CrustaceanTeamAnswer condemned,
                                          CrustaceanHolders,
                                          CrustaceanPriorities);
CrustaceanBuildPlan crustacean_upkeep_plan(const void* owner, CrustaceanGoals, int64_t relief, int32_t wiggling);
int64_t crustacean_upkeep_first_exposed(const void* owner, CrustaceanTeamServers excluded, size_t replicas);
CrustaceanTeamBalance crustacean_upkeep_balance(const void* owner, int64_t small, double lightest);
CrustaceanRoom crustacean_upkeep_room(const void* owner, double ratio);
CrustaceanPause crustacean_caution_judge(CrustaceanCaution*, CrustaceanStrain, CrustaceanTolerance, CrustaceanPause);
void crustacean_roster_measure(const void* owner, CrustaceanServer, CrustaceanFigures);
TCTeamInfo* crustacean_roster_team_within(const void* owner, CrustaceanTeamServers, int32_t healthy);
TCTeamInfo* crustacean_roster_team_of(const void* owner, CrustaceanTeamServers);
void crustacean_roster_random_team_without(const void* owner,
                                           CrustaceanServer excluded,
                                           void* members,
                                           void (*add)(void* members, CrustaceanServer));
int64_t crustacean_crew_load(CrustaceanCrew, int32_t counted, double penalty, CrustaceanSpaceRules);
double crustacean_crew_read_load(CrustaceanCrew, int32_t counted, double penalty);
double crustacean_crew_average_cpu(CrustaceanCrew);
int64_t crustacean_crew_longest_queue(CrustaceanCrew);
int64_t crustacean_crew_least_space(CrustaceanCrew, int32_t counted);
double crustacean_crew_least_ratio(CrustaceanCrew, int32_t counted);
int32_t crustacean_crew_has_room(CrustaceanCrew, double ratio, CrustaceanSpaceRules);
CrustaceanPivots crustacean_chooser_update_pivots(const void* owner,
                                                  CrustaceanRules,
                                                  CrustaceanLedger,
                                                  CrustaceanPivots previous);
int64_t crustacean_chooser_queue_threshold(const void* owner, CrustaceanRules, CrustaceanLedger);
CrustaceanChoice crustacean_chooser_choose(const void* owner, CrustaceanRules, CrustaceanLedger, CrustaceanTeamRequest);
void crustacean_roster_open(const void* owner);
void crustacean_roster_close(const void* owner);
void crustacean_roster_admit(const void* owner, CrustaceanServer, CrustaceanSite);
void crustacean_roster_relocate(const void* owner, CrustaceanServer, CrustaceanSite);
void crustacean_roster_assess(const void* owner, CrustaceanServer, int32_t unhealthy);
void crustacean_roster_redraw(const void* owner);
void crustacean_roster_house(const void* owner, CrustaceanServer);
void crustacean_roster_leave(const void* owner, CrustaceanServer);
void crustacean_roster_remove_server(const void* owner, CrustaceanServer);
void crustacean_roster_remove_machine(const void* owner,
                                      CrustaceanKey machine,
                                      void* list,
                                      void (*add)(void* list, size_t position));
void crustacean_roster_raise_machine_team(const void* owner, const TCMachineTeamInfo*, CrustaceanMachines);
int64_t crustacean_roster_remove_machine_team(const void* owner, const TCMachineTeamInfo*);
void crustacean_roster_raise_team(const void* owner, const TCTeamInfo*, CrustaceanTeamServers);
void crustacean_roster_settle(const void* owner, const TCTeamInfo*, const TCMachineTeamInfo*);
void crustacean_roster_part(const void* owner, CrustaceanServer removed);
int64_t crustacean_roster_remove_team(const void* owner, const TCTeamInfo*);
int32_t crustacean_roster_satisfies(const void* owner, CrustaceanGoals, CrustaceanTeamServers);
CrustaceanTeamCensus crustacean_roster_census(const void* owner);
size_t crustacean_roster_healthy_machine_teams(const void* owner, CrustaceanGoals);
int32_t crustacean_roster_lacks_teams(const void* owner, CrustaceanGoals);
size_t crustacean_roster_raise_machine_teams(const void* owner, CrustaceanGoals, CrustaceanYard, size_t wanted);
CrustaceanBuilt crustacean_roster_raise_teams(const void* owner, CrustaceanGoals, CrustaceanYard, size_t wanted);
CrustaceanPick crustacean_roster_emptiest_machine_team(const void* owner, double inspectionChance);
CrustaceanPick crustacean_roster_most_shared_machine_team(const void* owner, CrustaceanGoals);
CrustaceanPick crustacean_roster_most_shared_team(const void* owner, CrustaceanGoals);
void crustacean_roster_report_quality(const void* owner, CrustaceanGoals, CrustaceanServer distributor, int32_t lenient);
void crustacean_roster_verify(const void* owner, CrustaceanKey expected);
}

inline CrustaceanServer crustaceanServer(const UID& id) {
	return { id.first(), id.second() };
}

inline std::vector<CrustaceanServer> crustaceanServers(const std::vector<UID>& ids) {
	std::vector<CrustaceanServer> servers;
	for (const auto& id : ids) {
		servers.push_back(crustaceanServer(id));
	}
	return servers;
}

inline CrustaceanFigures crustaceanFigures(const TCServerInfo& server) {
	const auto& stats = server.getStorageStats();
	const double cpu = stats.present() ? stats.get().cpuUsage : 0;
	const int64_t incoming = server.getDataInFlightToServer(), reads = server.getReadInFlightToServer();
	const auto measured = [&](const GetStorageMetricsReply& metrics) -> CrustaceanFigures {
		return { metrics.load.bytes,
			     metrics.load.readLoadKSecond(),
			     metrics.available.bytes,
			     metrics.capacity.bytes,
			     metrics.bytesInput - metrics.bytesDurable,
			     incoming,
			     reads,
			     cpu,
			     true,
			     stats.present() };
	};
	return server.metricsPresent()
	           ? measured(server.getMetrics())
	           : CrustaceanFigures{ 0, 0, 0, 0, 0, incoming, reads, cpu, false, stats.present() };
}

class CrustaceanTeamMembers {
public:
	explicit CrustaceanTeamMembers(const std::vector<Reference<TCServerInfo>>& servers) {
		for (const auto& server : servers) {
			figures.push_back(crustaceanFigures(*server));
		}
	}

	operator CrustaceanCrew() const { return { figures.data(), figures.size() }; }

private:
	std::vector<CrustaceanFigures> figures;
};

inline void crustaceanMeasure(const DDTeamCollection* collection, const TCServerInfo& server) {
	crustacean_roster_measure(collection, crustaceanServer(server.getId()), crustaceanFigures(server));
}

inline CrustaceanSpaceRules crustaceanSpaceRules() {
	return { SERVER_KNOBS->AVAILABLE_SPACE_RATIO_CUTOFF,
		     SERVER_KNOBS->TARGET_AVAILABLE_SPACE_RATIO,
		     SERVER_KNOBS->MIN_AVAILABLE_SPACE_RATIO,
		     SERVER_KNOBS->MIN_AVAILABLE_SPACE_RATIO_SAFETY_BUFFER,
		     SERVER_KNOBS->MIN_AVAILABLE_SPACE };
}

inline CrustaceanRules crustaceanRules() {
	return { crustaceanSpaceRules(),
		     SERVER_KNOBS->AVAILABLE_SPACE_PIVOT_RATIO,
		     SERVER_KNOBS->CPU_PIVOT_RATIO,
		     SERVER_KNOBS->MAX_DEST_CPU_PERCENT,
		     SERVER_KNOBS->DD_LONG_STORAGE_QUEUE_TEAM_MAJORITY_PERCENTILE,
		     size_t(SERVER_KNOBS->BEST_TEAM_OPTION_COUNT),
		     size_t(SERVER_KNOBS->BEST_TEAM_MAX_TEAM_TRIES),
		     size_t(SERVER_KNOBS->DESIRED_MAX_SHARDS_PER_TEAM) };
}

inline CrustaceanTeamAnswer crustaceanAnswer(bool holds) {
	return holds ? CrustaceanTeamAnswer::Yes : CrustaceanTeamAnswer::No;
}

inline CrustaceanCalling crustaceanCalling(bool isTwin) {
	return isTwin ? CrustaceanCalling::Twin : CrustaceanCalling::Storage;
}

inline CrustaceanTeamAddress toCrustacean(const AddressExclusion& exclusion) {
	uint64_t halves[2] = { 0, exclusion.ip.isV4() ? bigEndian64(exclusion.ip.toV4()) : 0 };
	if (exclusion.ip.isV6()) {
		memcpy(halves, exclusion.ip.toV6().data(), sizeof(halves));
	}
	return { exclusion.ip.isV6(), bigEndian64(halves[0]), bigEndian64(halves[1]), exclusion.port };
}

inline AddressExclusion toExclusion(CrustaceanTeamAddress address) {
	const uint64_t halves[2] = { bigEndian64(address.high), bigEndian64(address.low) };
	IPAddress::IPAddressStore store;
	memcpy(store.data(), halves, sizeof(halves));
	return AddressExclusion(address.family == 0 ? IPAddress(uint32_t(address.low)) : IPAddress(store), address.port);
}

inline CrustaceanPriorities crustaceanPriorities() {
	return { SERVER_KNOBS->PRIORITY_TEAM_HEALTHY,      SERVER_KNOBS->PRIORITY_PERPETUAL_STORAGE_WIGGLE,
		     SERVER_KNOBS->PRIORITY_TEAM_CONTAINS_UNDESIRED_SERVER,
		     SERVER_KNOBS->PRIORITY_TEAM_REDUNDANT,    SERVER_KNOBS->PRIORITY_POPULATE_REGION,
		     SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY,    SERVER_KNOBS->PRIORITY_TEAM_2_LEFT,
		     SERVER_KNOBS->PRIORITY_TEAM_1_LEFT,       SERVER_KNOBS->PRIORITY_TEAM_FAILED,
		     SERVER_KNOBS->PRIORITY_TEAM_0_LEFT };
}

class CrustaceanPlan {
public:
	explicit CrustaceanPlan(const DatabaseConfiguration& configuration)
	  : policy(crustaceanPolicy(configuration.storagePolicy)), teamSize(configuration.storageTeamSize) {}

	operator CrustaceanGoals() const {
		return { toCrustacean(policy),
			     teamSize,
			     size_t(SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER),
			     size_t(SERVER_KNOBS->MAX_TEAMS_PER_SERVER),
			     size_t(SERVER_KNOBS->BEST_OF_AMT),
			     SERVER_KNOBS->DD_OVERLAP_PENALTY,
			     size_t(std::max(0, SERVER_KNOBS->DD_BUILD_EXTRA_TEAMS_OVERRIDE)),
			     SERVER_KNOBS->TR_FLAG_REMOVE_MT_WITH_MOST_TEAMS,
			     SERVER_KNOBS->DD_VALIDATE_LOCALITY };
	}

private:
	Standalone<StringRef> policy;
	size_t teamSize;
};

inline void crustaceanCollect(void* members, CrustaceanServer id) {
	static_cast<std::vector<UID>*>(members)->emplace_back(id.high, id.low);
}

inline void crustaceanVerify(DDTeamCollection* self) {
	std::string text;
	for (const auto& [id, server] : self->server_info) {
		text += "server " + id.toString() + (self->server_status.get(id).isUnhealthy() ? " 1 " : " 0 ");
		const auto figures = crustaceanFigures(*server);
		uint64_t cpu;
		memcpy(&cpu, &figures.cpu, sizeof(cpu));
		for (const int64_t figure : { figures.load, figures.available, figures.dataInFlight, figures.readInFlight }) {
			text += std::to_string(figure) + " ";
		}
		text += std::to_string(cpu) + "\n";
	}
	const auto named = [](const char* kind, const auto& handle) {
		return kind + std::to_string(reinterpret_cast<uintptr_t>(handle.getPtr())) + "\n";
	};
	for (const auto& [id, _] : self->machine_info) {
		text += "machine " + id.toString() + "\n";
	}
	for (const auto& team : self->machineTeams) {
		text += named("machine team ", team);
	}
	for (const auto& team : self->teams) {
		text += named("team ", team);
	}
	crustacean_roster_verify(self, { reinterpret_cast<const uint8_t*>(text.data()), text.size() });
}
