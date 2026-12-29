#pragma once
#include "CrustaceanAssembly.h"
#include "CrustaceanBulletin.h"
#include "CrustaceanEnlisting.h"
#include "CrustaceanGuard.h"
#include "CrustaceanPortrait.h"
#include "CrustaceanSteering.h"
#include "CrustaceanTenancy.h"
#include "CrustaceanWiggle.h"

#define ROSTER(call) crustacean_roster_##call
#define MEASURE(server) crustaceanMeasure(collection.get(), *server)

struct CrustaceanReplicas {
	int32_t wanted, usual;
};
struct CrustaceanTeamSearch {
	int64_t unmeasured, overlong;
	int32_t hasTeam;
};
struct CrustaceanTeamOutlook {
	int64_t healthyTeams;
	double cpu, space;
	CrustaceanTeamAnswer heedsQueues;
};
struct CrustaceanTeamPost {
	CrustaceanServer distributor;
	CrustaceanDuty duty;
	CrustaceanTeamAnswer isPrimary;
	size_t size, usualSize;
	CrustaceanPriorities priorities;
};
struct CrustaceanTeamCondition {
	CrustaceanTeamAnswer condemned, fit;
};
struct CrustaceanShortage {
	double since;
	int32_t isKnown;
};
enum class CrustaceanTeamRank : uint32_t { Bad, Large, Usual };
struct CrustaceanTeamNewcomer {
	CrustaceanDuty duty;
	CrustaceanTeamAnswer fitsPolicy, largeTeams;
	size_t size, usualSize;
};
struct CrustaceanTwinGoal {
	int32_t desired, regions;
	CrustaceanTeamAnswer isPrimary;
};
extern "C" {
CrustaceanTeamRank crustacean_team_rank(CrustaceanTeamNewcomer);
int32_t crustacean_twin_goal(CrustaceanTwinGoal);
CrustaceanTeamAnswer crustacean_roster_fall_behind(const void* owner, CrustaceanKey zone, size_t teamSize);
CrustaceanTeamAnswer crustacean_roster_catch_up(const void* owner, CrustaceanKey zone, size_t teamSize);
uint64_t crustacean_team_desk_hold(void* desk, CrustaceanServer distributor, CrustaceanCompletion);
uint64_t crustacean_team_vigil_hold(void* vigil, CrustaceanTeamPost, CrustaceanCompletion);
}

namespace {
template <class MapContainer, class K>
auto get(MapContainer& m, K const& k) -> decltype(m.at(k)) {
	auto it = m.find(k);
	ASSERT(it != m.end());
	return it->second;
}

}

static void collectPosition(void* positions, size_t position) {
	static_cast<std::vector<size_t>*>(positions)->push_back(position);
}

static Optional<Key> residenceOf(const DDTeamCollection& collection, const TCServerInfo& server) {
	return CrustaceanTenancy(&collection).residence(server.getId());
}

static Reference<TCMachineInfo> machineOf(const DDTeamCollection& collection, const TCServerInfo& server) {
	const auto machine = collection.machine_info.find(residenceOf(collection, server).orDefault(Key()));
	return machine == collection.machine_info.end() ? Reference<TCMachineInfo>() : machine->second;
}

static std::vector<Reference<TCServerInfo>> residentsOf(const DDTeamCollection& collection,
                                                        const TCMachineInfo& machine) {
	std::vector<Reference<TCServerInfo>> servers;
	for (const UID& id : CrustaceanTenancy(&collection).residents(machine.machineID)) {
		servers.push_back(collection.server_info.at(id));
	}
	return servers;
}

static int64_t machineTeamsNear(const DDTeamCollection& collection, const TCServerInfo& server) {
	const auto machine = residenceOf(collection, server);
	return machine.present() ? int64_t(CrustaceanTenancy(&collection).sizeOf(machine.get()).teams) : -1;
}

static size_t lodgerCount(const DDTeamCollection& collection, const TCMachineTeamInfo& machineTeam) {
	return CrustaceanTenancy(&collection).lodgerCount(machineTeam);
}

template <class T>
static bool takeOut(std::vector<T>& handles, int64_t position) {
	const bool found = position >= 0;
	if (found) {
		handles[position] = handles.back();
		handles.pop_back();
	}
	return found;
}

static int64_t firstTeamWith(const DDTeamCollection& collection, const UID& server, int64_t from) {
	return CrustaceanTenancy(&collection).firstTeamWith(server, from);
}

static Reference<TCMachineInfo> snapshotOf(const DDTeamCollection& collection, const TCMachineInfo& machine) {
	auto snapshot = machine.clone();
	snapshot->serversOnMachine = residentsOf(collection, machine);
	snapshot->machineTeams.assign(CrustaceanTenancy(&collection).sizeOf(machine.machineID).teams,
	                              Reference<TCMachineTeamInfo>());
	return snapshot;
}

static std::vector<Standalone<StringRef>> machinesOf(const DDTeamCollection& collection, const TCTeamInfo& team) {
	std::vector<Standalone<StringRef>> machines;
	for (const auto& server : team.getServers()) {
		machines.push_back(residenceOf(collection, *server).get());
	}
	std::sort(machines.begin(), machines.end());
	return machines;
}

class DDTeamCollectionImpl {
public:
	static void houseTeam(DDTeamCollection* self, const Reference<TCTeamInfo>& team, IsInitialTeam isInitial) {
		const auto members = crustaceanServers(team->getServerIDs());
		crustacean_roster_raise_team(self, team.getPtr(), { members.data(), members.size() });
		auto machines = machinesOf(*self, *team);
		auto machineTeam = self->findMachineTeam(machines);
		ASSERT(isInitial || machineTeam.isValid());
		if (!machineTeam.isValid() && !machines.empty()) {
			machineTeam = self->addMachineTeam(machines.begin(), machines.end());
		}
		if (!machineTeam.isValid()) {
			TraceEvent(SevWarn, "AddTeamWarning")
			    .detail("NotFoundMachineTeam", "OKIfTeamIsEmpty")
			    .detail("TeamInfo", team->getDesc());
		}
		crustacean_roster_settle(self, team.getPtr(), machineTeam.getPtr());
		if (g_network->isSimulated()) {
			self->traceTeamCollectionInfo();
		}
	}

	static CrustaceanYard crustaceanYard(DDTeamCollection* self) {
		return { self, self->primary, raiseMachineTeam, raiseTeam, surveyMachines, foundNoServer, fellShort };
	}

	static void raiseMachineTeam(void* context, CrustaceanMachines ids) {
		const auto self = static_cast<DDTeamCollection*>(context);
		std::vector<Reference<TCMachineInfo>> machines;
		for (size_t i = 0; i < ids.count; i++) {
			machines.push_back(get(self->machine_info, Standalone<StringRef>(toRef(ids.first[i]))));
		}
		self->addMachineTeam(machines);
	}

	static void raiseTeam(void* context, CrustaceanTeamServers ids) {
		std::vector<UID> servers;
		for (size_t i = 0; i < ids.count; i++) {
			servers.emplace_back(ids.first[i].high, ids.first[i].low);
		}
		static_cast<DDTeamCollection*>(context)->addTeam(servers.begin(), servers.end(), IsInitialTeam::False);
	}

	static void surveyMachines(void* context) {
		static_cast<DDTeamCollection*>(context)->rebuildMachineLocalityMap();
	}

	static void foundNoServer(void* context) {
		const auto self = static_cast<DDTeamCollection*>(context);
		TraceEvent("NoHealthyAndValidLocalityServers")
		    .detail("Servers", self->server_info.size())
		    .detail("UnhealthyServers", self->unhealthyServers);
	}

	static void fellShort(void* context, int32_t ofServerTeams) {
		const auto self = static_cast<DDTeamCollection*>(context);
		if (ofServerTeams) {
			TraceEvent(SevWarn, "BuildTeamsLastBuildTeamsFailed", self->distributorId)
			    .detail("Reason", "Unable to find any valid serverTeam")
			    .detail("Primary", self->primary)
			    .detail("BestServerTeam", describe(std::vector<UID>()))
			    .detail("ConfigStorageTeamSize", self->configuration.storageTeamSize);
		} else {
			self->traceAllInfo(!g_network->isSimulated());
			TraceEvent(SevWarn, "BuildTeamsLastBuildTeamsFailed", self->distributorId)
			    .detail("Primary", self->primary)
			    .detail("Reason", "Unable to make desired machineTeams")
			    .detail("Hint", "Check TraceAllInfo event");
		}
		self->lastBuildTeamsFailed = true;
	}
	static Future<Void> checkAndRemoveInvalidLocalityAddr(DDTeamCollection* self) {
		using Self = CrustaceanSteeringInspectorContext*;
		const CrustaceanSteeringInspector inspector{
			new CrustaceanSteeringInspectorContext{ self, {} },
			crustaceanServer(self->distributorId),
			double(SERVER_KNOBS->DD_CHECK_INVALID_LOCALITY_DELAY),
			crustaceanDropped<CrustaceanSteeringInspectorContext>,
			[](void* self) {
			    Self(self)->workers = Self(self)->collection->db->getWorkers();
			    return toOperation(success(Self(self)->workers));
			},
			[](void* self) { return Self(self)->workers.get().size(); },
			[](void* self, size_t worker, CrustaceanCollector<CrustaceanKey> text) {
			    crustaceanGuardTell(text, Self(self)->address(worker).toString());
			},
			[](void* self, size_t worker) {
			    const auto collection = Self(self)->collection;
			    if (!collection->invalidLocalityAddr.count(Self(self)->address(worker))) {
				    return CrustaceanSteeringPlacement::Unsuspected;
			    }
			    return collection->isValidLocality(collection->configuration.storagePolicy,
				                                   Self(self)->workers.get()[worker].locality)
				           ? CrustaceanSteeringPlacement::Corrected
				           : CrustaceanSteeringPlacement::Misplaced;
			},
			[](void* self, size_t worker) {
			    Self(self)->collection->invalidLocalityAddr.erase(Self(self)->address(worker));
			},
			[](void* self) { return Self(self)->collection->invalidLocalityAddr.size(); },
			[](void* self, size_t place, CrustaceanCollector<CrustaceanKey> text) {
			    crustaceanGuardTell(text, std::next(Self(self)->collection->invalidLocalityAddr.begin(), place)->toString());
			},
			[](void* self, size_t place) {
			    auto& suspects = Self(self)->collection->invalidLocalityAddr;
			    suspects.erase(std::next(suspects.begin(), place));
			},
			[](void* self) { Self(self)->collection->restartRecruiting.trigger(); }
		};
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_steering_inspect_localities(inspector, completion);
		});
	}

public:
	static CrustaceanAssemblyWorkshop workshop(DDTeamCollection* collection) {
		using Self = CrustaceanAssemblyWorkshopContext*;
		return { new CrustaceanAssemblyWorkshopContext{ collection, {} },
			     crustaceanServer(collection->distributorId),
			     crustaceanAnswer(collection->primary),
			     crustaceanDropped<CrustaceanAssemblyWorkshopContext>,
			     [](void* self) {
			         return CrustaceanAssemblyQuotas{ Self(self)->collection->configuration.storageTeamSize,
				                                      SERVER_KNOBS->DD_BUILD_EXTRA_TEAMS_OVERRIDE,
				                                      SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER,
				                                      SERVER_KNOBS->MAX_TEAMS_PER_SERVER,
				                                      SERVER_KNOBS->PERPETUAL_WIGGLE_DELAY };
			     },
			     [](void* self, CrustaceanCollector<CrustaceanKey> text) {
			         crustaceanGuardTell(text, Self(self)->collection->teamCollectionInfoEventHolder->trackingKey);
			     },
			     [](void* self) {
			         const auto collection = Self(self)->collection;
			         return CrustaceanAssemblyHoldings{ collection->server_info.size(),
				                                        collection->teams.size(),
				                                        collection->badTeams.size(),
				                                        collection->machine_info.size(),
				                                        collection->machineTeams.size() };
			     },
			     [](void* self) {
			         const auto collection = Self(self)->collection;
			         const auto [leastOnServer, mostOnServer] = collection->calculateMinMaxServerTeamsOnServer();
			         const auto [leastOnMachine, mostOnMachine] = collection->calculateMinMaxMachineTeamsOnMachine();
			         return CrustaceanAssemblyTally{ collection->calculateHealthyServerCount(),
				                                     collection->calculateHealthyMachineCount(),
				                                     collection->getHealthyMachineTeamCount(),
				                                     { leastOnServer, mostOnServer },
				                                     { leastOnMachine, mostOnMachine },
				                                     crustaceanAnswer(collection->doBuildTeams) };
			     },
			     [](void* self) { return crustaceanAnswer(Self(self)->collection->addSubsetComplete.isSet()); },
			     [](void* self) {
			         auto& [collection, gathered] = *Self(self);
			         gathered = collection->badTeams;
			         gathered.insert(gathered.end(), collection->largeTeams.begin(), collection->largeTeams.end());
			         return gathered.size();
			     },
			     [](void* self, size_t team, CrustaceanCollector<CrustaceanServer> able) {
			         const auto collection = Self(self)->collection;
			         for (const auto& server : Self(self)->gathered[team]->getServers()) {
				         if (server->isInDesiredDC() && !collection->server_status.get(server->getId()).isUnhealthy()) {
					         able(crustaceanServer(server->getId()));
				         }
			         }
			     },
			     [](void* self, CrustaceanServer server) {
			         return Self(self)->collection->server_info.at(idOf(server))->getTeams().size();
			     },
			     [](void* self, CrustaceanServer server, size_t team, CrustaceanCollector<CrustaceanServer> members) {
			         const auto& teams = Self(self)->collection->server_info.at(idOf(server))->getTeams();
			         for (const auto& member : teams[team]->getServerIDs()) {
				         members(crustaceanServer(member));
			         }
			     },
			     [](void* self, CrustaceanTeamServers servers) {
			         return crustaceanAnswer(crustacean_roster_satisfies(
				         Self(self)->collection, CrustaceanPlan(Self(self)->collection->configuration), servers));
			     },
			     [](void* self, CrustaceanTeamServers servers, CrustaceanCollector<CrustaceanServer> chosen) {
			         const auto collection = Self(self)->collection;
			         std::vector<LocalityData> localities;
			         for (const auto& server : idsOf(servers)) {
				         localities.push_back(
				             collection->server_info.at(server)->getLastKnownInterface().locality);
			         }
			         for (const auto place :
			              crustaceanSelectReplicas(localities, collection->configuration.storagePolicy)) {
				         chosen(servers.first[place]);
			         }
			     },
			     [](void* self, CrustaceanTeamServers servers) {
			         const auto members = idsOf(servers);
			         Self(self)->collection->addTeam(members.begin(), members.end(), IsInitialTeam::True);
			     },
			     [](void* self) {
			         Self(self)->gathered.clear();
			         Self(self)->collection->addSubsetComplete.send(Void());
			     },
			     [](void* self) { return toOperation(Self(self)->collection->restartTeamBuilder.onTrigger()); },
			     [](void* self) {
			         const auto collection = Self(self)->collection;
			         return crustaceanAnswer(collection->pauseWiggle && !collection->pauseWiggle->get() &&
				                                 collection->waitUntilRecruited.get());
			     },
			     [](void* self) {
			         const auto collection = Self(self)->collection;
			         return toOperation(collection->waitUntilRecruited.onChange() || collection->pauseWiggle->onChange());
			     },
			     [](void* self) { return planTeams(Self(self)->collection); },
			     [](void* self, CrustaceanAssemblyAchievement achievement) {
			         Self(self)->collection->lastBuildTeamsFailed = achievement == CrustaceanAssemblyAchievement::Failed;
			     },
			     [](void* self) { return crustaceanAnswer(Self(self)->collection->notEnoughTeamsForAServer()); },
			     [](void* self, int64_t wanted, int64_t desired, int64_t most) -> int32_t {
			         return Self(self)->collection->addTeamsBestOf(wanted, desired, most);
			     },
			     [](void* self) { Self(self)->collection->evaluateTeamQuality(); } };
	}

	static std::vector<UID> idsOf(CrustaceanTeamServers servers) {
		std::vector<UID> ids;
		std::transform(servers.first, servers.first + servers.count, std::back_inserter(ids), idOf);
		return ids;
	}

	static Future<Void> logOnCompletion(DDTeamCollection* self, Future<Void> signal) {
		using Self = CrustaceanAssemblyHeraldContext*;
		const CrustaceanAssemblyHerald herald{
			new CrustaceanAssemblyHeraldContext{ self, signal },
			SERVER_KNOBS->LOG_ON_COMPLETION_DELAY,
			crustaceanDropped<CrustaceanAssemblyHeraldContext>,
			[](void* self) { return toOperation(Self(self)->signal); },
			[](void* self) {
			    const auto collection = Self(self)->collection;
			    return crustaceanAnswer(!collection->primary || collection->configuration.usableRegions == 1);
			},
			[](void* self) { return crustaceanServer(Self(self)->collection->distributorId); },
			[](void* self, CrustaceanCollector<CrustaceanKey> text) {
			    crustaceanGuardTell(text, Self(self)->collection->ddTrackerStartingEventHolder->trackingKey);
			}
		};
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_assembly_announce_tracking(herald, completion);
		});
	}

	static Future<Void> interruptableBuildTeams(DDTeamCollection* self) {
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_assembly_assemble(workshop(self), completion);
		});
	}

	static Future<Void> checkBuildTeams(DDTeamCollection* self) {
		using Self = DDTeamCollection*;
		const CrustaceanAssemblyForeman foreman{
			self,
			[](void*) {},
			[](void* self) { return toOperation(Self(self)->checkTeamDelay); },
			[](void* self) { return crustaceanAnswer(!Self(self)->teamBuilder.isReady()); },
			[](void* self) { return toOperation(Self(self)->teamBuilder); },
			[](void* self) {
			    const bool ordered = Self(self)->doBuildTeams && Self(self)->readyToStart.isReady();
			    Self(self)->doBuildTeams = Self(self)->doBuildTeams && !ordered;
			    return crustaceanAnswer(ordered);
			},
			[](void* self) { Self(self)->teamBuilder = Self(self)->interruptableBuildTeams(); }
		};
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_assembly_check_teams(foreman, completion);
		});
	}

	static Optional<Reference<IDataDistributionTeam>> crustaceanTeam(TCTeamInfo* team) {
		return team ? Optional<Reference<IDataDistributionTeam>>(Reference<TCTeamInfo>::addRef(team))
		            : Optional<Reference<IDataDistributionTeam>>();
	}

	static void getTeamByServers(DDTeamCollection* self, GetTeamRequest req) {
		const auto servers = crustaceanServers(req.src);
		req.reply.send(std::make_pair(
		    crustaceanTeam(crustacean_roster_team_of(self, { servers.data(), servers.size() })), false));
	}

	static std::vector<UID> members(CrustaceanTeamServers servers) {
		std::vector<UID> ids;
		for (size_t i = 0; i < servers.count; i++) {
			ids.emplace_back(servers.first[i].high, servers.first[i].low);
		}
		return ids;
	}

	static ShardsAffectedByTeamFailure::Team shardTeam(DDTeamCollection* self, CrustaceanTeamServers servers) {
		return ShardsAffectedByTeamFailure::Team(members(servers), self->primary);
	}

	static int32_t hasShards(void* context, CrustaceanTeamServers servers) {
		const auto self = static_cast<DDTeamCollection*>(context);
		return self->shardsAffectedByTeamFailure->hasShards(shardTeam(self, servers));
	}

	static size_t shards(void* context, CrustaceanTeamServers servers) {
		const auto self = static_cast<DDTeamCollection*>(context);
		return self->shardsAffectedByTeamFailure->getNumberOfShards(shardTeam(self, servers));
	}

	static void shortOfSpace(void* context, double pivot) {
		const auto self = static_cast<DDTeamCollection*>(context);
		self->teamPivots.pivotAvailableSpaceRatio = pivot;
		TraceEvent(SevWarn, "DDTeamPivotAvailableSpaceTooSmall", self->distributorId)
		    .detail("PivotAvailableSpaceRatio", pivot)
		    .detail("TargetAvailableSpaceRatio", SERVER_KNOBS->TARGET_AVAILABLE_SPACE_RATIO)
		    .detail("Primary", self->primary);
		self->printDetailedTeamsInfo.trigger();
	}

	static CrustaceanLedger crustaceanLedger(DDTeamCollection* self) {
		return { self, crustaceanServer(self->distributorId), self->primary, hasShards, shards, shortOfSpace };
	}

	static int64_t calculateTeamStorageQueueThreshold(DDTeamCollection* self) {
		return crustacean_chooser_queue_threshold(self, crustaceanRules(), crustaceanLedger(self));
	}

	static CrustaceanChoice crustaceanChoose(DDTeamCollection* self, const GetTeamRequest& req) {
		const auto sources = crustaceanServers(req.completeSources);
		const bool paused = self->pauseWiggle && self->pauseWiggle->get() && self->wigglingId.present();
		const auto wiggling = crustaceanServer(self->wigglingId.orDefault(UID()));
		const auto choice = crustacean_chooser_choose(
		    self,
		    crustaceanRules(),
		    crustaceanLedger(self),
		    { TeamSelect(req.teamSelect) == TeamSelect::WANT_COMPLETE_SRCS,
		      TeamSelect(req.teamSelect) == TeamSelect::WANT_TRUE_BEST || req.wantTrueBestIfMoveout,
		      req.preferLowerDiskUtil,
		      req.preferLowerReadUtil,
		      req.forReadBalance,
		      req.teamMustHaveShards,
		      SERVER_KNOBS->ENFORCE_SHARD_COUNT_PER_TEAM && req.preferWithinShardLimit,
		      req.storageQueueAware,
		      self->zeroHealthyTeams->get(),
		      req.inflightPenalty,
		      { sources.data(), sources.size() },
		      { &wiggling, size_t(paused) } });
		if (choice.stuck == CrustaceanStuck::Cleared) {
			self->bestTeamKeepStuckCount = 0;
		} else if (choice.stuck == CrustaceanStuck::Longer) {
			self->bestTeamKeepStuckCount++;
		}
		return choice;
	}

	enum class Source : uint32_t { Missing, Found };

	struct Desk {
		DDTeamCollection* const self;
		GetTeamRequest request;
		Reference<TCTeamInfo> large;
		Optional<Reference<IDataDistributionTeam>> caught;

		void answer(Optional<Reference<IDataDistributionTeam>> team, Source source) const {
			request.reply.send(std::make_pair(team, source == Source::Found));
		}

		Future<Void> settle() const { return self->checkBuildTeams(); }
		void refreshPivots() const { self->updateTeamPivotValues(); }
		bool hasTeams() const { return !self->teams.empty(); }
		Optional<double>& firstShortage(int replicas) const { return self->firstLargeTeamFailure[replicas]; }
		void markShort() const { self->underReplication.insert(request.keys.get(), true); }
		bool isPreparing() const { return !self->primary && !self->readyToStart.isReady(); }

		void answerUnprepared() const {
			const auto sources = crustaceanServers(request.completeSources);
			const auto team =
			    crustaceanTeam(crustacean_roster_team_within(self, { sources.data(), sources.size() }, false));
			TraceEvent("GetTeamNotReady", self->distributorId)
			    .suppressFor(1.0)
			    .detail("Primary", self->primary)
			    .detail("Team", team.present() ? describe(team.get()->getServerIDs()) : "");
			answer(team, Source::Found);
		}

		bool knowsSource() const {
			return std::any_of(request.src.begin(), request.src.end(), [this](const UID& id) {
				return self->server_info.count(id);
			});
		}

		CrustaceanReplicas replicas() const {
			CrustaceanReplicas replicas{ self->configuration.storageTeamSize, self->configuration.storageTeamSize };
			if (ddLargeTeamEnabled() && request.keys.present()) {
				for (auto it : self->userRangeConfig->intersectingRanges(request.keys->begin, request.keys->end)) {
					replicas.wanted = std::max(replicas.wanted, it->value().replicationFactor.orDefault(0));
				}
			}
			return replicas;
		}

		int gather(int replicas) {
			large = self->buildLargeTeam(replicas);
			return large ? large->size() : -1;
		}

		void giveLargeTeam(Source source, int replicas) const {
			TraceEvent("ReplicatingToLargeTeam", self->distributorId)
			    .detail("Team", large->getDesc())
			    .detail("Healthy", large->isHealthy())
			    .detail("DesiredReplicas", replicas)
			    .detail("UnderReplicated", large->size() < replicas);
			answer(large, source);
		}

		CrustaceanTeamSearch search() {
			const auto choice = crustaceanChoose(self, request);
			caught = crustaceanTeam(choice.team);
			return { int64_t(choice.unmeasured), int64_t(choice.overlong), choice.team != nullptr };
		}

		CrustaceanTeamOutlook outlook() const {
			return { self->healthyTeamCount,
				     self->teamPivots.pivotCPU,
				     self->teamPivots.pivotAvailableSpaceRatio,
				     crustaceanAnswer(request.storageQueueAware) };
		}

		void refuse(const Error& error) const {
			if (error.code() != error_code_actor_cancelled && request.reply.canBeSet()) {
				request.reply.sendError(error);
			}
		}
	};

	static Future<Void> getTeam(DDTeamCollection* self, GetTeamRequest request) {
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_team_desk_hold(
			    new Desk{ self, request }, crustaceanServer(self->distributorId), completion);
		});
	}

	static Future<Void> init(DDTeamCollection* self,
	                         Reference<InitialDataDistribution> initTeams,
	                         const DDEnabledState* ddEnabledState) {
		using Self = CrustaceanSteeringSettlementContext*;
		self->userRangeConfig = initTeams->userRangeConfig;
		self->healthyZone.set(initTeams->initHealthyZoneValue);
		const auto& teams = self->primary ? initTeams->primaryTeams : initTeams->remoteTeams;
		const CrustaceanSteeringSettlement settlement{
			new CrustaceanSteeringSettlementContext{ self, initTeams, ddEnabledState, teams.size(), teams.begin() },
			crustaceanServer(self->distributorId),
			crustaceanDropped<CrustaceanSteeringSettlementContext>,
			[](void* self) { return Self(self)->origin->allServers.size(); },
			[](void* self, size_t place) {
			    const auto collection = Self(self)->collection;
			    const auto& server = Self(self)->origin->allServers[place].first;
			    if (!collection->shouldHandleServer(server)) {
				    return CrustaceanSteeringResidence::Foreign;
			    }
			    return collection->isValidLocality(collection->configuration.storagePolicy, server.locality)
				           ? CrustaceanSteeringResidence::Sound
				           : CrustaceanSteeringResidence::Unplaced;
			},
			[](void* self, size_t place) {
			    return crustaceanServer(Self(self)->origin->allServers[place].first.uniqueID);
			},
			[](void* self, size_t place, CrustaceanCollector<CrustaceanKey> text) {
			    crustaceanGuardTell(text, Self(self)->origin->allServers[place].first.locality.toString());
			},
			[](void* self, size_t place) {
			    const auto address = Self(self)->origin->allServers[place].first.stableAddress();
			    Self(self)->collection->invalidLocalityAddr.insert(AddressExclusion(address.ip, address.port));
			},
			[](void* self) { return crustaceanAnswer(!Self(self)->collection->checkInvalidLocalities.isReady()); },
			[](void* self) {
			    const auto collection = Self(self)->collection;
			    collection->checkInvalidLocalities = checkAndRemoveInvalidLocalityAddr(collection);
			    collection->addActor.send(collection->checkInvalidLocalities);
			},
			[](void* self, size_t place) {
			    const auto collection = Self(self)->collection;
			    const auto& [server, processClass] = Self(self)->origin->allServers[place];
			    collection->addServer(server, processClass, collection->serverTrackerErrorOut, 0, *Self(self)->enabled);
			},
			[](void* self) { return Self(self)->teams; },
			[](void* self, size_t) {
			    const auto& members = *Self(self)->team++;
			    Self(self)->collection->addTeam(members.begin(), members.end(), IsInitialTeam::True);
			}
		};
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_steering_settle(settlement, completion);
		});
	}

	using BuildPlan = CrustaceanBuildPlan;
	using Need = CrustaceanNeed;

	static BuildPlan planTeams(DDTeamCollection* self) {
		return crustacean_upkeep_plan(self,
		                              CrustaceanPlan(self->configuration),
		                              SERVER_KNOBS->DD_BUILD_EXTRA_TEAMS_OVERRIDE,
		                              SERVER_KNOBS->PRIORITY_PERPETUAL_STORAGE_WIGGLE);
	}

	struct Vigil {
		DDTeamCollection* const self;
		const Reference<TCTeamInfo> team;
		Future<Void> mourning;
		std::vector<Future<Void>> changes, coming;
		std::vector<KeyRange> shards;

		bool isSettled() const { return self->initialFailureReactionDelay.isReady(); }
		bool noneHealthy() const { return self->zeroHealthyTeams->get(); }
		void signalNoneHealthy(CrustaceanTeamAnswer noneHealthy) const {
			self->zeroHealthyTeams->set(noneHealthy == CrustaceanTeamAnswer::Yes);
		}
		void signalNoneOptimal(CrustaceanTeamAnswer noneOptimal) const {
			self->zeroOptimalTeams.set(noneOptimal == CrustaceanTeamAnswer::Yes);
		}
		void countPriority(int priority, int step) const { self->priority_teams[priority] += step; }
		void describeCollection() const { self->traceTeamCollectionInfo(); }
		int64_t countHealthy(int step) const {
			self->healthyTeamCount += step;
			ASSERT_GE(self->healthyTeamCount, 0);
			return self->healthyTeamCount;
		}
		int64_t countOptimal(int step) const {
			self->optimalTeamCount += step;
			ASSERT_GE(self->optimalTeamCount, 0);
			return self->optimalTeamCount;
		}

		CrustaceanTeamCondition examine(CrustaceanCollector<CrustaceanTrouble> troubles) {
			const auto note = [&troubles](bool present, CrustaceanTrouble trouble) {
				if (present) {
					troubles(trouble);
				}
			};
			coming.clear();
			for (const UID& id : team->getServerIDs()) {
				coming.push_back(self->server_status.onChange(id));
				const auto& status = self->server_status.get(id);
				note(status.isFailed, CrustaceanTrouble::Failed);
				note(status.isUndesired, CrustaceanTrouble::Undesired);
				note(status.isWrongConfiguration, CrustaceanTrouble::Misconfigured);
				note(status.isWiggling, CrustaceanTrouble::Wiggling);
			}
			if (!self->initialFailureReactionDelay.isReady()) {
				coming.push_back(self->initialFailureReactionDelay);
			}
			coming.push_back(self->zeroHealthyTeams->onChange());
			return { crustaceanAnswer(self->teamContainsFailedServer(team)), crustaceanAnswer(team->isOptimal()) };
		}

		void trust(size_t left) const {
			if (self->healthyZone.get().present() && self->healthyZone.get().get() == ignoreSSFailuresZoneString) {
				ASSERT_WE_THINK(left == team->size());
			}
		}

		CrustaceanOperation* changed() {
			changes = std::move(coming);
			return awaited(quorum(changes, 1));
		}

		size_t listShards() {
			shards = self->shardsAffectedByTeamFailure->getShardsFor(
			    ShardsAffectedByTeamFailure::Team(team->getServerIDs(), self->primary));
			return shards.size();
		}

		void visitHolders(size_t shard, CrustaceanCollector<CrustaceanHolder> holders) const {
			auto [teams, sources] = self->shardsAffectedByTeamFailure->getTeamsForFirstShard(shards[shard]);
			teams.insert(teams.end(), sources.begin(), sources.end());
			const auto empty =
			    std::find_if(teams.begin(), teams.end(), [](const auto& team) { return team.servers.empty(); });
			for (auto team = teams.begin(); team != empty; ++team) {
				const auto collection = self->teamCollections[team->primary ? 0 : 1];
				if (collection == nullptr) {
					throw dd_cancelled();
				}
				ASSERT_EQ(collection->primary, team->primary);
				const auto servers = crustaceanServers(team->servers);
				const auto holder = crustacean_roster_holder(collection, { servers.data(), servers.size() });
				CODE_PROBE(holder.holding == CrustaceanTeamHolding::Departed,
				           "A removed server is still associated with a team in ShardsAffectedByTeamFailure");
				holders(holder);
			}
			if (empty != teams.end()) {
				holders({ CrustaceanTeamHolding::Nobody, 0 });
			}
		}

		void relocate(size_t shard, int priority, size_t left) const {
			const RelocateShard moved(
			    shards[shard], priority, RelocateReason::OTHER, deterministicRandom()->randomUniqueID());
			self->output.send(moved);
			TraceEvent("SendRelocateToDDQueue", self->distributorId)
			    .suppressFor(1.0)
			    .detail("TraceId", moved.traceId)
			    .detail("ServerPrimary", self->primary)
			    .detail("ServerTeam", team->getDesc())
			    .detail("KeyBegin", moved.keys.begin)
			    .detail("KeyEnd", moved.keys.end)
			    .detail("Priority", moved.priority)
			    .detail("ServerTeamFailedMachines", team->size() - left)
			    .detail("ServerTeamOKMachines", left);
		}
	};

	static Future<Void> teamTracker(DDTeamCollection* self,
	                                Reference<TCTeamInfo> team,
	                                IsBadTeam isBad,
	                                IsRedundantTeam isRedundant) {
		const auto removed = isRedundant ? CrustaceanDuty::Redundant : CrustaceanDuty::Discarded;
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_team_vigil_hold(new Vigil{ self, team },
			                                  { crustaceanServer(self->distributorId),
			                                    isBad ? removed : CrustaceanDuty::Serving,
			                                    crustaceanAnswer(self->primary),
			                                    size_t(team->size()),
			                                    size_t(self->configuration.storageTeamSize),
			                                    crustaceanPriorities() },
			                                  completion);
		});
	}

	static UID idOf(CrustaceanServer server) { return UID(server.high, server.low); }

	static CrustaceanGuardVitals guardVitals(DDTeamCollection* collection, TCServerInfo* server) {
		using Self = CrustaceanGuardVitalsContext*;
		const auto interface = server->getLastKnownInterface();
		return { new CrustaceanGuardVitalsContext{ collection, server, interface },
			     crustaceanServer(collection->distributorId),
			     toCrustacean(collection->dbContext()),
			     crustaceanServer(interface.id()),
			     crustaceanCalling(interface.isTss()),
			     crustaceanDropped<CrustaceanGuardVitalsContext>,
			     [](void* self, CrustaceanCollector<CrustaceanKey> text) {
			         crustaceanGuardTell(text, Self(self)->interface.address().toString());
			     },
			     [](void* self, CrustaceanCollector<CrustaceanKey> text) {
			         const auto zone = Self(self)->interface.locality.zoneId();
			         if (zone.present()) {
				         text(crustaceanEnlistText(zone.get()));
			         }
			     },
			     [](void* self, CrustaceanCollector<CrustaceanKey> text) {
			         const auto zone = Self(self)->collection->healthyZone.get();
			         if (zone.present()) {
				         text(crustaceanEnlistText(zone.get()));
			         }
			     },
			     [](void* self) { return toOperation(Self(self)->collection->healthyZone.onChange()); },
			     [](void* self) { return crustaceanAnswer(Self(self)->collection->clearHealthyZoneFuture.isReady()); },
			     [](void* self) {
			         const auto collection = Self(self)->collection;
			         collection->clearHealthyZoneFuture = clearHealthyZone(collection->dbContext());
			     },
			     [](void* self) { Self(self)->collection->healthyZone.set(Optional<Key>()); },
			     [](void* self) {
			         const auto status = Self(self)->collection->server_status.get(Self(self)->interface.id());
			         return !status.initialized     ? CrustaceanGuardRecorded::Nothing
				            : status.isUnhealthy() ? CrustaceanGuardRecorded::Unhealthy
				                                   : CrustaceanGuardRecorded::Healthy;
			     },
			     [](void* self, CrustaceanGuardHealth health) {
			         ServerStatus status(health.failed == CrustaceanTeamAnswer::Yes,
				                         health.undesired == CrustaceanTeamAnswer::Yes,
				                         health.wiggling == CrustaceanTeamAnswer::Yes,
				                         Self(self)->server->getLastKnownInterface().locality);
			         status.isWrongConfiguration = health.misconfigured == CrustaceanTeamAnswer::Yes;
			         crustacean_roster_assess(
				         Self(self)->collection, crustaceanServer(Self(self)->interface.id()), status.isUnhealthy());
			         Self(self)->collection->server_status.set(Self(self)->interface.id(), status);
			     },
			     [](void* self, CrustaceanGuardChange change) {
			         Self(self)->collection->unhealthyServers += int(change);
			     },
			     [](void* self) { Self(self)->collection->restartRecruiting.trigger(); },
			     [](void* self) { Self(self)->collection->doBuildTeams = true; },
			     [](void* self) {
			         return toOperation(IFailureMonitor::failureMonitor().onStateEqual(
				         Self(self)->interface.waitFailure.getEndpoint(), FailureStatus(false)));
			     },
			     [](void* self) {
			         return toOperation(waitFailureClientStrict(Self(self)->interface.waitFailure,
				                                                SERVER_KNOBS->DATA_DISTRIBUTION_FAILURE_REACTION_TIME,
				                                                TaskPriority::DataDistribution));
			     },
			     [](void* self) {
			         const auto& endpoint = Self(self)->interface.waitFailure.getEndpoint();
			         return crustaceanAnswer(IFailureMonitor::failureMonitor().getState(endpoint).isAvailable());
			     },
			     [](void*) {
			         return CrustaceanGuardVacancy{ SERVER_KNOBS->MAX_READ_TRANSACTION_LIFE_VERSIONS,
				                                    SERVER_KNOBS->ALL_DATA_REMOVED_DELAY };
			     },
			     [](void* self, CrustaceanBackupTransaction* transaction) {
			         return toOperation(
				         canRemoveStorageServer(toReadYourWrites(transaction), Self(self)->interface.id()));
			     },
			     [](void* self) -> int32_t {
			         return Self(self)->collection->shardsAffectedByTeamFailure->getNumberOfShards(
				         Self(self)->interface.id());
			     } };
	}

	static StorageMetadataType storeMetadata(DDTeamCollection const* self, TCServerInfo const* server) {
		const auto& configuration = self->configuration;
		const auto wanted = server->getLastKnownInterface().isTss()       ? configuration.testingStorageServerStoreType
		                    : configuration.perpetualStoreType.isValid() ? configuration.perpetualStoreType
		                                                                 : configuration.storageServerStoreType;
		return StorageMetadataType(
		    StorageMetadataType::currentTime(), server->getStoreType(), !server->isCorrectStoreType(wanted));
	}

	static bool hasWantedStore(DDTeamCollection const* self, TCServerInfo const* server) {
		return server->isCorrectStoreType(self->configuration.storageServerStoreType) ||
		       server->isCorrectStoreType(self->configuration.perpetualStoreType);
	}

	static CrustaceanGuardClerk guardClerk(DDTeamCollection* collection, TCServerInfo* server) {
		using Self = CrustaceanGuardClerkContext*;
		return { new CrustaceanGuardClerkContext{
			         collection, server, { serverMetadataKeys.begin, IncludeVersion() }, StorageMetadataType() },
			     crustaceanServer(collection->distributorId),
			     toCrustacean(collection->dbContext()),
			     crustaceanServer(server->getId()),
			     crustaceanCalling(server->getLastKnownInterface().isTss()),
			     crustaceanDropped<CrustaceanGuardClerkContext>,
			     [](void* self) { return toOperation(Self(self)->server->updateStoreType()); },
			     [](void* self) {
			         return crustaceanAnswer(Self(self)->server->getStoreType() == KeyValueStoreType::SSD_SHARDED_ROCKSDB &&
				                             !SERVER_KNOBS->SHARD_ENCODE_LOCATION_METADATA);
			     },
			     [](void* self) { Self(self)->draft = storeMetadata(Self(self)->collection, Self(self)->server); },
			     [](void* self, CrustaceanCollector<CrustaceanKey> entries) {
			         const UID id = Self(self)->server->getId();
			         const Key listing = serverListKeyFor(id), metadata = Self(self)->metadata.packKey(id);
			         entries(crustaceanEnlistText(listing));
			         entries(crustaceanEnlistText(metadata));
			     },
			     [](void* self, CrustaceanKey stored) {
			         return attempted([&] {
				         const StringRef value(stored.first, stored.count);
				         Self(self)->draft.createdTime = Self(self)->metadata.unpackValue(value).createdTime;
			         });
			     },
			     [](void* self, CrustaceanCollector<CrustaceanKey> text) {
			         const Value value = Self(self)->metadata.packValue(Self(self)->draft);
			         text(crustaceanEnlistText(value));
			     },
			     [](void*, CrustaceanCollector<CrustaceanKey> text) {
			         crustaceanGuardTell(text, deterministicRandom()->randomUniqueID().toString());
			     },
			     [](void* self) { return crustaceanAnswer(hasWantedStore(Self(self)->collection, Self(self)->server)); },
			     [](void* self) { return crustaceanAnswer(!Self(self)->collection->wrongStoreTypeRemover.isReady()); },
			     [](void* self) {
			         const auto collection = Self(self)->collection;
			         collection->wrongStoreTypeRemover = removeWrongStoreType(collection);
			         collection->addActor.send(collection->wrongStoreTypeRemover);
			     },
			     [](void* self) {
			         const UID id = Self(self)->server->getId();
			         const auto wiggler = Self(self)->collection->storageWiggler;
			         if (wiggler->contains(id)) {
				         wiggler->updateMetadata(id, Self(self)->draft);
			         } else {
				         wiggler->addServer(id, Self(self)->draft);
			         }
			     } };
	}

	static void meetNeighbours(DDTeamCollection const* self,
	                           TCServerInfo const* server,
	                           CrustaceanCollector<CrustaceanGuardNeighbour> neighbours) {
		const auto address = server->getLastKnownInterface().address();
		for (const auto& [id, other] : self->server_and_tss_info) {
			if (other.getPtr() != server && other->getLastKnownInterface().address() == address) {
				const auto status = self->server_status.get(id);
				neighbours({ crustaceanServer(id),
				             size_t(self->shardsAffectedByTeamFailure->getNumberOfShards(id)),
				             crustaceanAnswer(status.isFailed),
				             crustaceanAnswer(status.isUndesired) });
			}
		}
	}

	static void rouseTrackers(DDTeamCollection const* self, CrustaceanTeamServers servers) {
		std::vector<Promise<Void>> trackers;
		for (size_t place = 0; place < servers.count; ++place) {
			trackers.push_back(self->server_and_tss_info.at(idOf(servers.first[place]))->wakeUpTracker);
		}
		for (auto& tracker : trackers) {
			if (!tracker.isSet()) {
				tracker.send(Void());
			}
		}
	}

	static std::vector<AddressExclusion> exclusionsCovering(const StorageServerInterface& interface) {
		const auto primary = interface.address();
		std::vector<AddressExclusion> covering{ AddressExclusion(primary.ip, primary.port), AddressExclusion(primary.ip) };
		if (interface.secondaryAddress().present()) {
			const auto secondary = interface.secondaryAddress().get();
			covering.push_back(AddressExclusion(secondary.ip, secondary.port));
			covering.push_back(AddressExclusion(secondary.ip));
		}
		return covering;
	}

	static CrustaceanGuardArrival compareInterfaces(CrustaceanGuardContext const* self) {
		const auto& arrived = self->interfaceChanged.get().first;
		const auto& last = self->server->getLastKnownInterface();
		return { crustaceanServer(arrived.waitFailure.getEndpoint().token),
			     crustaceanServer(last.waitFailure.getEndpoint().token),
			     crustaceanAnswer(arrived.waitFailure.getEndpoint().getPrimaryAddress() !=
			                      last.waitFailure.getEndpoint().getPrimaryAddress()),
			     crustaceanAnswer(last.locality != arrived.locality),
			     crustaceanAnswer(last.locality.zoneId().get() != arrived.locality.zoneId().get()) };
	}

	static CrustaceanTeamAnswer rehouseTeams(DDTeamCollection* self,
	                                         TCServerInfo* server,
	                                         CrustaceanTeamAnswer zoneChanged) {
		std::vector<Reference<TCTeamInfo>> badTeams;
		for (const auto& team : server->getTeams()) {
			const bool satisfied = self->satisfiesPolicy(team->getServers());
			if (!satisfied) {
				badTeams.push_back(team);
			}
			if (satisfied && zoneChanged == CrustaceanTeamAnswer::Yes) {
				const auto machineTeam = self->checkAndCreateMachineTeam(team);
				ASSERT(machineTeam.isValid());
			}
		}
		server->updateInDesiredDC(self->includedDCs);
		self->resetLocalitySet();
		bool replaced = false;
		for (const auto& team : badTeams) {
			if (self->removeTeam(team)) {
				self->addTeam(team->getServers(), IsInitialTeam::True);
				replaced = true;
			}
		}
		return crustaceanAnswer(replaced);
	}

	static void requestQueueRebalance(DDTeamCollection* self, TCServerInfo const* server) {
		std::vector<ShardsAffectedByTeamFailure::Team> teams;
		for (const auto& team : server->getTeams()) {
			teams.push_back(ShardsAffectedByTeamFailure::Team(team->getServerIDs(), self->primary));
		}
		self->triggerStorageQueueRebalance.send(RebalanceStorageQueueRequest(server->getId(), teams, self->primary));
	}

	static CrustaceanGuardWard guardWard(DDTeamCollection* collection,
	                                     TCServerInfo* server,
	                                     Promise<Void> errorOut,
	                                     const DDEnabledState* enabled,
	                                     bool isTss) {
		using Self = CrustaceanGuardContext*;
		return { new CrustaceanGuardContext{ collection, Reference<TCServerInfo>::addRef(server), errorOut, enabled, {}, {} },
			     crustaceanServer(collection->distributorId),
			     crustaceanServer(server->getId()),
			     crustaceanCalling(isTss),
			     crustaceanAnswer(collection->primary),
			     crustaceanDropped<CrustaceanGuardContext>,
			     [](void* self) { return guardVitals(Self(self)->collection, Self(self)->server.getPtr()); },
			     [](void* self) { return guardClerk(Self(self)->collection, Self(self)->server.getPtr()); },
			     [](void* self) {
			         return toOperation(Self(self)->server->serverMetricsPolling(Self(self)->collection->db));
			     },
			     [](void* self) -> size_t {
			         return (SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER *
				             (Self(self)->collection->configuration.storageTeamSize + 1)) /
				            2;
			     },
			     [](void* self) {
			         return crustaceanAnswer(!Self(self)->collection->disableFailingLaggingServers.get() &&
				                             Self(self)->server->ssVersionTooFarBehind.get());
			     },
			     [](void* self) { return crustaceanAnswer(Self(self)->collection->isCorrectDC(*Self(self)->server)); },
			     [](void* self) {
			         const auto collection = Self(self)->collection;
			         return crustaceanAnswer(
				         collection->isValidLocality(collection->configuration.storagePolicy,
				                                     Self(self)->server->getLastKnownInterface().locality));
			     },
			     [](void* self) { return crustaceanAnswer(Self(self)->server->wrongStoreTypeToRemove.get()); },
			     [](void* self, CrustaceanCollector<CrustaceanKey> text) {
			         crustaceanGuardTell(text, Self(self)->server->getLastKnownInterface().address().toString());
			     },
			     [](void* self, CrustaceanCollector<CrustaceanKey> text) {
			         const auto process = Self(self)->server->getLastKnownInterface().locality.processId();
			         crustaceanGuardTell(text, Traceable<Optional<Standalone<StringRef>>>::toString(process));
			     },
			     [](void* self) -> size_t {
			         return Self(self)->collection->shardsAffectedByTeamFailure->getNumberOfShards(
				         Self(self)->server->getId());
			     },
			     [](void* self, CrustaceanCollector<CrustaceanGuardNeighbour> neighbours) {
			         meetNeighbours(Self(self)->collection, Self(self)->server.getPtr(), neighbours);
			     },
			     [](void* self, CrustaceanTeamServers servers) { rouseTrackers(Self(self)->collection, servers); },
			     [](void* self) {
			         const auto fitness =
				         Self(self)->server->getLastKnownClass().machineClassFitness(ProcessClass::Storage);
			         return CrustaceanGuardAptitude{ int32_t(fitness),
				                                     Self(self)->collection->optimalTeamCount,
				                                     crustaceanAnswer(fitness > ProcessClass::UnsetFit) };
			     },
			     [](void* self, CrustaceanCollector<CrustaceanGuardListing> listings) {
			         for (const auto& covering : exclusionsCovering(Self(self)->server->getLastKnownInterface())) {
				         const std::string address = covering.toString();
				         listings({ crustaceanEnlistText(address),
				                    CrustaceanBan(Self(self)->collection->excludedServers.get(covering)) });
			         }
			     },
			     [](void* self) { return crustaceanFound(Self(self)->collection->wigglingId); },
			     [](void* self) { Self(self)->changes.clear(); },
			     [](void* self, CrustaceanServer id) {
			         Self(self)->changes.push_back(Self(self)->collection->server_status.onChange(idOf(id)));
			     },
			     [](void* self) {
			         Self(self)->changes.push_back(Self(self)->collection->zeroOptimalTeams.onChange());
			     },
			     [](void* self) {
			         for (const auto& covering : exclusionsCovering(Self(self)->server->getLastKnownInterface())) {
				         Self(self)->changes.push_back(Self(self)->collection->excludedServers.onChange(covering));
			         }
			     },
			     [](void* self) {
			         return toOperation(Self(self)->changes.empty() ? Never() : quorum(Self(self)->changes, 1));
			     },
			     [](void* self) { return crustaceanAnswer(Self(self)->enabled->isDDEnabled()); },
			     [](void* self) {
			         if (Self(self)->collection->removeFailedServer.canBeSet()) {
				         Self(self)->collection->removeFailedServer.send(Self(self)->server->getId());
			         }
			     },
			     [](void* self) { Self(self)->collection->restartRecruiting.trigger(); },
			     [](void* self) { Self(self)->collection->doBuildTeams = true; },
			     [](void* self) { Self(self)->collection->restartTeamBuilder.trigger(); },
			     [](void* self) {
			         return CrustaceanGuardProspects{ Self(self)->server->getTeams().size(),
				                                      crustaceanAnswer(Self(self)->collection->lastBuildTeamsFailed) };
			     },
			     [](void* self) {
			         return toOperation(Self(self)->server->onTSSPairRemoved || Self(self)->server->killTss.getFuture());
			     },
			     [](void* self) {
			         if (Self(self)->server->updated.canBeSet()) {
				         Self(self)->server->updated.send(Void());
			         }
			     },
			     [](void* self) {
			         const auto collection = Self(self)->collection;
			         const auto server = Self(self)->server.getPtr();
			         return toOperation(collection->db->removeStorageServer(server->getId(),
				                                                            server->getLastKnownInterface().tssPairID,
				                                                            collection->lock,
				                                                            Self(self)->enabled));
			     },
			     [](void* self) {
			         const auto collection = Self(self)->collection;
			         const auto server = Self(self)->server.getPtr();
			         const auto id = server->getId();
			         const bool isTwin = server->getLastKnownInterface().isTss();
			         server->removed.send(Void());
			         Self(self)->server.clear();
			         (isTwin ? collection->removedTSS : collection->removedServers).send(id);
			     },
			     [](void* self) { return toOperation(success(Self(self)->interfaceChanged)); },
			     [](void* self) { return compareInterfaces(Self(self)); },
			     [](void* self) {
			         const auto& [interface, processClass] = Self(self)->interfaceChanged.get();
			         Self(self)->server->updateLastKnown(interface, processClass);
			     },
			     [](void* self) -> size_t {
			         const auto& collection = *Self(self)->collection;
			         return residentsOf(collection, *machineOf(collection, *Self(self)->server)).size();
			     },
			     [](void* self) {
			         const auto collection = Self(self)->collection;
			         const auto server = Self(self)->server.getPtr();
			         collection->removeMachine(machineOf(*collection, *server));
			         server->machine = Reference<TCMachineInfo>();
			     },
			     [](void* self) {
			         const auto& collection = *Self(self)->collection;
			         crustacean_roster_leave(&collection, crustaceanServer(Self(self)->server->getId()));
			     },
			     [](void* self) {
			         const auto collection = Self(self)->collection;
			         const auto machine =
				         collection->checkAndCreateMachine(collection->server_info[Self(self)->server->getId()]);
			         ASSERT(machine.isValid());
			     },
			     [](void* self, CrustaceanTeamAnswer zoneChanged) {
			         return rehouseTeams(Self(self)->collection, Self(self)->server.getPtr(), zoneChanged);
			     },
			     [](void* self) { return crustaceanAnswer(!Self(self)->collection->badTeamRemover.isReady()); },
			     [](void* self) {
			         const auto collection = Self(self)->collection;
			         collection->badTeamRemover = removeBadTeams(collection);
			         collection->addActor.send(collection->badTeamRemover);
			     },
			     [](void* self) {
			         Self(self)->interfaceChanged = Self(self)->server->onInterfaceChanged;
			     },
			     [](void* self) { return toOperation(Self(self)->server->wrongStoreTypeToRemove.onChange()); },
			     [](void* self, CrustaceanCollector<CrustaceanKey> stores) {
			         crustaceanGuardTell(stores, Self(self)->server->getStoreType().toString());
			         crustaceanGuardTell(stores,
				                         Self(self)->collection->configuration.storageServerStoreType.toString());
			     },
			     [](void* self) { return toOperation(Self(self)->server->wakeUpTracker.getFuture()); },
			     [](void* self) { Self(self)->server->wakeUpTracker = Promise<Void>(); },
			     [](void* self) { return toOperation(Self(self)->server->ssVersionTooFarBehind.onChange()); },
			     [](void* self) {
			         return toOperation(Self(self)->collection->disableFailingLaggingServers.onChange());
			     },
			     [](void* self) { return toOperation(Self(self)->server->longStorageQueue.onChange()); },
			     [](void* self) -> int64_t { return Self(self)->server->longStorageQueue.get(); },
			     [](void* self) { return calculateTeamStorageQueueThreshold(Self(self)->collection); },
			     [](void* self) { requestQueueRebalance(Self(self)->collection, Self(self)->server.getPtr()); },
			     [](void* self) { Self(self)->collection->traceTeamCollectionInfo(); },
			     [](void* self) { return crustaceanAnswer(Self(self)->errorOut.canBeSet()); },
			     [](void* self, int32_t code) { Self(self)->errorOut.sendError(Error::fromCode(code)); } };
	}

	static Future<Void> storageServerTracker(DDTeamCollection* self,
	                                         TCServerInfo* server,
	                                         Promise<Void> errorOut,
	                                         Version addedVersion,
	                                         const DDEnabledState* ddEnabledState,
	                                         bool isTss) {
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_guard_run(
			    guardWard(self, server, errorOut, ddEnabledState, isTss), addedVersion, completion);
		});
	}

	static CrustaceanGuardDepot guardDepot(DDTeamCollection* collection) {
		using Self = DDTeamCollection*;
		return { collection,
			     crustaceanServer(collection->distributorId),
			     SERVER_KNOBS->DD_REMOVE_STORE_ENGINE_DELAY,
			     [](void*) {},
			     [](void* self) { return Self(self)->server_info.size(); },
			     [](void* self) { return toOperation(Self(self)->waitUntilHealthy()); },
			     [](void* self) {
			         const StorageMigrationType::MigrationType migration = Self(self)->configuration.storageMigrationType;
			         return int32_t(migration);
			     },
			     [](void* self, CrustaceanCollector<CrustaceanKey> text) {
			         crustaceanGuardTell(text, Self(self)->configuration.storageServerStoreType.toString());
			     },
			     [](void* self, CrustaceanCollector<CrustaceanGuardOutdated> outdated) {
			         for (const auto& [id, server] : Self(self)->server_info) {
				         if (!hasWantedStore(Self(self), server.getPtr()) && !server->wrongStoreTypeToRemove.get()) {
					         const std::string store = server->getStoreType().toString();
					         outdated({ crustaceanServer(id), crustaceanEnlistText(store) });
				         }
			         }
			     },
			     [](void* self, CrustaceanServer id) {
			         Self(self)->server_info.at(idOf(id))->wrongStoreTypeToRemove.set(true);
			     } };
	}

	static Future<Void> removeWrongStoreType(DDTeamCollection* self) {
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_guard_clear_outdated(guardDepot(self), completion);
		});
	}
	static void discardTeam(DDTeamCollection* self, Reference<TCTeamInfo> team) {
		const bool found = self->removeTeam(team);
		ASSERT(found);
		self->addTeam(team->getServers(), IsInitialTeam::True, IsRedundantTeam::True);
	}

	static void restartBadTeamRemover(DDTeamCollection* self) {
		self->doBuildTeams = true;
		if (self->badTeamRemover.isReady()) {
			self->badTeamRemover = removeBadTeams(self);
			self->addActor.send(self->badTeamRemover);
		}
	}

	static void reportBareServers(DDTeamCollection* self, const TCTeamInfo& team) {
		for (const auto& server : team.getServers()) {
			if (server->getTeams().empty()) {
				TraceEvent(SevError, "MachineTeamRemoverTooAggressive", self->distributorId)
				    .detail("Server", server->getId())
				    .detail("ServerTeam", team.getDesc());
				self->traceAllInfo(true);
			}
		}
	}

	static void discardMachineTeam(DDTeamCollection* self, CrustaceanSurplus surplus) {
		Reference<TCMachineTeamInfo> machineTeam = self->machineTeams[surplus.position];
		const CrustaceanTenancy tenancy(self);
		for (auto team = tenancy.firstLodger(*machineTeam); team; team = tenancy.firstLodger(*machineTeam)) {
			reportBareServers(self, *team);
			discardTeam(self, team);
			CODE_PROBE(true, "Removed machine team");
		}
		restartBadTeamRemover(self);
		TraceEvent("MachineTeamRemover", self->distributorId)
		    .detail("MachineTeamIDToRemove", machineTeam->id().shortString())
		    .detail("MachineTeamToRemove", machineTeam->getMachineIDsStr())
		    .detail("NumProcessTeamsOnTheMachineTeam", surplus.count)
		    .detail("CurrentMachineTeams", self->machineTeams.size())
		    .detail("DesiredMachineTeams", surplus.desired);
		const bool found = self->removeMachineTeam(machineTeam);
		ASSERT(found);
	}

	static void discardServerTeam(DDTeamCollection* self, CrustaceanSurplus surplus) {
		Reference<TCTeamInfo> team = self->teams[surplus.position];
		discardTeam(self, team);
		CODE_PROBE(true, "Marked team as a bad team");
		restartBadTeamRemover(self);
		TraceEvent("ServerTeamRemover", self->distributorId)
		    .detail("ServerTeamToRemove", team->getServerIDsStr())
		    .detail("ServerTeamID", team->getTeamID())
		    .detail("NumProcessTeamsOnTheServerTeam", surplus.count)
		    .detail("CurrentServerTeams", surplus.teams)
		    .detail("DesiredServerTeams", surplus.desired)
		    .detail("Primary", self->primary);
	}

	static void finishMachineTeams(DDTeamCollection* self, CrustaceanClosing closing) {
		TraceEvent("MachineTeamRemoverDone", self->distributorId)
		    .detail("HealthyMachines", closing.healthy)
		    .detail("CurrentMachineTeams", self->machineTeams.size())
		    .detail("DesiredMachineTeams", closing.desired)
		    .detail("NumMachineTeamsRemoved", closing.removed);
		self->traceTeamCollectionInfo();
	}

	static void finishServerTeams(DDTeamCollection* self, CrustaceanClosing closing) {
		TraceEvent("ServerTeamRemoverDone", self->distributorId)
		    .detail("CurrentServerTeams", self->teams.size())
		    .detail("DesiredServerTeams", closing.desired)
		    .detail("NumServerTeamRemoved", closing.removed)
		    .detail("Primary", self->primary);
		self->traceTeamCollectionInfo();
	}

	static CrustaceanTeamStock takeStock(DDTeamCollection* self, CrustaceanKind kind) {
		return kind == CrustaceanKind::Machines
		           ? CrustaceanTeamStock{ self->machine_info.size(),
			                          size_t(self->calculateHealthyMachineCount()),
			                          self->machineTeams.size() }
		           : CrustaceanTeamStock{ self->server_info.size(), self->server_info.size(), self->teams.size() };
	}

	static CrustaceanPick findSpare(DDTeamCollection* self, CrustaceanKind kind) {
		const CrustaceanPlan plan(self->configuration);
		const auto emptiest = [&]() {
			return crustacean_roster_emptiest_machine_team(
			    self, validationIsEnabled(BuggifyType::General) ? P_EXPENSIVE_VALIDATION : 0);
		};
		const auto machineTeam = [&]() {
			return SERVER_KNOBS->TR_FLAG_REMOVE_MT_WITH_MOST_TEAMS
			           ? crustacean_roster_most_shared_machine_team(self, plan)
			           : emptiest();
		};
		return kind == CrustaceanKind::Machines ? machineTeam() : crustacean_roster_most_shared_team(self, plan);
	}

	static CrustaceanTeamPace crustaceanPace() {
		return { SERVER_KNOBS->TR_REMOVE_MACHINE_TEAM_DELAY,
			     SERVER_KNOBS->TR_REMOVE_SERVER_TEAM_DELAY / (g_network->isSimulated() ? 100 : 1),
			     SERVER_KNOBS->TR_REMOVE_SERVER_TEAM_EXTRA_DELAY,
			     SERVER_KNOBS->DD_STALL_CHECK_DELAY,
			     double(SERVER_KNOBS->TR_LOW_SPACE_PIVOT_DELAY_SEC),
			     SERVER_KNOBS->TARGET_AVAILABLE_SPACE_RATIO,
			     SERVER_KNOBS->TR_REDUNDANT_TEAM_PERCENTAGE_THRESHOLD,
			     size_t(SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER),
			     crustaceanAnswer(SERVER_KNOBS->PERPETUAL_WIGGLE_DISABLE_REMOVER) };
	}

	static CrustaceanTeamGround crustaceanGround(DDTeamCollection const* collection) {
		using Self = DDTeamCollection*;
		return { const_cast<Self>(collection),
			     crustaceanServer(collection->distributorId),
			     crustaceanAnswer(collection->primary),
			     crustaceanPace(),
			     [](void* self) -> CrustaceanPressure {
			         return { crustaceanAnswer(Self(self)->zeroHealthyTeams->get()),
				              crustaceanAnswer(Self(self)->processingUnhealthy->get()),
				              crustaceanAnswer(Self(self)->processingWiggle->get()) };
			     },
			     [](void* self) {
			         return toOperation(Self(self)->zeroHealthyTeams->onChange() ||
				                        Self(self)->processingUnhealthy->onChange() ||
				                        Self(self)->processingWiggle->onChange());
			     },
			     [](void* self) {
			         const auto& pause = Self(self)->pauseWiggle;
			         return !pause         ? CrustaceanWatch::Absent
			                : pause->get() ? CrustaceanWatch::Paused
			                               : CrustaceanWatch::Running;
			     },
			     [](void* self) { return toOperation(Self(self)->pauseWiggle->onChange()); },
			     [](void* self) { return toOperation(Self(self)->initialFailureReactionDelay); },
			     [](void* self) { return toOperation(Self(self)->addSubsetComplete.getFuture()); },
			     [](void* self) { return toOperation(Self(self)->badTeamRemover); },
			     [](void* self) {
			         for (auto& team : Self(self)->badTeams) {
				         team->tracker.cancel();
			         }
			         Self(self)->badTeams.clear();
			     },
			     [](void* self) { return Self(self)->teamPivots.pivotAvailableSpaceRatio; },
			     [](void* self, CrustaceanKind kind) { return takeStock(Self(self), kind); },
			     [](void* self, CrustaceanKind kind) { return findSpare(Self(self), kind); },
			     [](void* self, CrustaceanKind kind, CrustaceanSurplus surplus) {
			         (kind == CrustaceanKind::Machines ? discardMachineTeam : discardServerTeam)(Self(self), surplus);
			     },
			     [](void* self, CrustaceanKind kind, CrustaceanClosing closing) {
			         (kind == CrustaceanKind::Machines ? finishMachineTeams : finishServerTeams)(Self(self), closing);
			     } };
	}

	static Future<Void> waitUntilHealthy(DDTeamCollection const* self, double extraDelay, WaitWiggle waitWiggle) {
		const auto wiggles = waitWiggle ? CrustaceanWiggles::Awaited : CrustaceanWiggles::Tolerated;
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_thinning_calm(crustaceanGround(self), extraDelay, wiggles, completion);
		});
	}

	static Future<Void> removeBadTeams(DDTeamCollection* self) {
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_thinning_clear_discarded(crustaceanGround(self), completion);
		});
	}

	static CrustaceanBulletinObituary lostTeam(DDTeamCollection* collection, Reference<TCTeamInfo> team) {
		using Self = CrustaceanBulletinObituaryContext*;
		return { new CrustaceanBulletinObituaryContext{ collection, team },
			     crustaceanServer(collection->distributorId),
			     double(SERVER_KNOBS->DD_TEAM_ZERO_SERVER_LEFT_LOG_DELAY),
			     crustaceanDropped<CrustaceanBulletinObituaryContext>,
			     [](void* self, CrustaceanCollector<CrustaceanKey> text) {
			         crustaceanGuardTell(text, Self(self)->team->getTeamID());
			     },
			     [](void* self, CrustaceanCollector<CrustaceanKey> text) {
			         crustaceanGuardTell(text, Self(self)->team->getDesc());
			     },
			     [](void* self, CrustaceanCollector<CrustaceanSpan> shards) {
			         const auto collection = Self(self)->collection;
			         const ShardsAffectedByTeamFailure::Team team(Self(self)->team->getServerIDs(), collection->primary);
			         for (const auto& shard : collection->shardsAffectedByTeamFailure->getShardsFor(team)) {
				         shards({ crustaceanEnlistText(shard.begin), crustaceanEnlistText(shard.end) });
			         }
			     },
			     [](void* self, CrustaceanSpan shard) {
			         const KeyRange keys = KeyRangeRef(StringRef(shard.begin.first, shard.begin.count),
				                                       StringRef(shard.end.first, shard.end.count));
			         const auto measured = brokenPromiseToNever(
				         Self(self)->collection->getShardMetrics.getReply(GetMetricsRequest(keys)));
			         return toOperation(map(measured, [](const StorageMetrics& metrics) { return metrics.bytes; }));
			     } };
	}

	static Future<Void> zeroServerLeftLoggerActor(DDTeamCollection* self, Reference<TCTeamInfo> team) {
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_bulletin_mourn(lostTeam(self, team), completion);
		});
	}

	static Future<Void> thinTeams(DDTeamCollection* self, CrustaceanKind kind) {
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_thinning_run(crustaceanGround(self), kind, completion);
		});
	}

	static Future<Void> machineTeamRemover(DDTeamCollection* self) {
		return SERVER_KNOBS->TR_FLAG_DISABLE_MACHINE_TEAM_REMOVER ? Future<Void>(Void())
		                                                          : thinTeams(self, CrustaceanKind::Machines);
	}

	static Future<Void> serverTeamRemover(DDTeamCollection* self) {
		return SERVER_KNOBS->TR_FLAG_DISABLE_SERVER_TEAM_REMOVER ? Future<Void>(Void())
		                                                         : thinTeams(self, CrustaceanKind::Servers);
	}

	static CrustaceanSteeringRampart rampart(DDTeamCollection* collection) {
		using Self = CrustaceanSteeringRampartContext*;
		return { new CrustaceanSteeringRampartContext{ collection, {} },
			     crustaceanServer(collection->distributorId),
			     SERVER_KNOBS->DD_FIX_WRONG_REPLICAS_DELAY,
			     SERVER_KNOBS->DD_MAXIMUM_LARGE_TEAM_CLEANUP,
			     crustaceanDropped<CrustaceanSteeringRampartContext>,
			     [](void* self) { return Self(self)->collection->largeTeams.size(); },
			     [](void* self, size_t team) {
			         const auto collection = Self(self)->collection;
			         const ShardsAffectedByTeamFailure::Team members(collection->largeTeams[team]->getServerIDs(),
				                                                     collection->primary);
			         return crustaceanAnswer(!collection->shardsAffectedByTeamFailure->hasShards(members));
			     },
			     [](void* self, size_t team) {
			         auto& teams = Self(self)->collection->largeTeams;
			         teams[team]->tracker.cancel();
			         teams[team] = teams.back();
			         teams.pop_back();
			     },
			     [](void* self) -> int32_t { return Self(self)->collection->maxLargeTeamSize(); },
			     [](void* self, size_t limit) {
			         auto& [collection, exposed] = *Self(self);
			         exposed.clear();
			         for (auto range : collection->underReplication.ranges()) {
				         if (!range.value()) {
					         continue;
				         }
				         for (auto shard : collection->shardsAffectedByTeamFailure->intersectingRanges(range.range())) {
					         if (exposed.size() == limit) {
						         return exposed.size();
					         }
					         int32_t replicas = 0;
					         for (const auto& team : shard.value().first) {
						         replicas = team.primary == collection->primary ? team.servers.size() : replicas;
					         }
					         exposed.push_back({ shard.range(), !shard.value().second.empty(), replicas });
				         }
			         }
			         return exposed.size();
			     },
			     [](void* self, size_t shard) {
			         const auto collection = Self(self)->collection;
			         const auto& [range, moving, replicas] = Self(self)->exposed[shard];
			         int wanted = collection->configuration.storageTeamSize;
			         for (auto custom : collection->userRangeConfig->intersectingRanges(range.begin, range.end)) {
				         wanted = std::max(wanted, custom->value().replicationFactor.orDefault(0));
			         }
			         return CrustaceanSteeringExposure{ crustaceanAnswer(moving), replicas, wanted };
			     },
			     [](void* self, size_t shard) {
			         Self(self)->collection->output.send(RelocateShard(Self(self)->exposed[shard].range,
				                                                       SERVER_KNOBS->PRIORITY_TEAM_UNHEALTHY,
				                                                       RelocateReason::OTHER,
				                                                       deterministicRandom()->randomUniqueID()));
			     },
			     [](void* self, size_t shard) {
			         Self(self)->collection->underReplication.insert(Self(self)->exposed[shard].range, false);
			     } };
	}

	static Future<Void> fixUnderReplicationLoop(DDTeamCollection* self) {
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_steering_mend_replication(rampart(self), completion);
		});
	}

	static const AddressExclusion& listedAddress(CrustaceanBulletinGateContext const* self,
	                                             CrustaceanBulletinRoll roll,
	                                             size_t place) {
		const auto& addresses = roll == CrustaceanBulletinRoll::Known      ? self->known
		                        : roll == CrustaceanBulletinRoll::Excluded ? self->excluded
		                                                                   : self->failed;
		return addresses.at(place);
	}

	static CrustaceanBulletinGate exclusionGate(DDTeamCollection* collection) {
		using Self = CrustaceanBulletinGateContext*;
		return { new CrustaceanBulletinGateContext{ collection, ExclusionTracker(collection->dbContext()), {}, {}, {} },
			     crustaceanServer(collection->distributorId),
			     crustaceanAnswer(collection->isPrimary()),
			     crustaceanDropped<CrustaceanBulletinGateContext>,
			     [](void* self) { return toOperation(Self(self)->tracker.changed.onTrigger()); },
			     [](void* self) {
			         auto& [collection, tracker, known, excluded, failed] = *Self(self);
			         known = collection->excludedServers.getKeys();
			         excluded.assign(tracker.excluded.begin(), tracker.excluded.end());
			         failed.assign(tracker.failed.begin(), tracker.failed.end());
			         return CrustaceanBulletinRolls{ known.size(), excluded.size(), failed.size() };
			     },
			     [](void* self, CrustaceanBulletinRoll roll, size_t place) {
			         const auto& address = listedAddress(Self(self), roll, place);
			         return CrustaceanBulletinEnrolment{
				         crustaceanAnswer(Self(self)->tracker.excluded.count(address)),
				         crustaceanAnswer(Self(self)->tracker.failed.count(address)),
				         CrustaceanBan(Self(self)->collection->excludedServers.get(address))
			         };
			     },
			     [](void* self, CrustaceanBulletinRoll roll, size_t place, CrustaceanBan ban) {
			         Self(self)->collection->excludedServers.set(listedAddress(Self(self), roll, place),
				                                                 DDTeamCollection::Status(ban));
			     },
			     [](void* self) { Self(self)->collection->restartRecruiting.trigger(); } };
	}

	static Future<Void> trackExcludedServers(DDTeamCollection* self) {
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_bulletin_keep_gate(exclusionGate(self), completion);
		});
	}

	static CrustaceanWiggleLocality wiggleLocality(DDTeamCollection const* self) {
		const auto& locality = self->configuration.perpetualStorageWiggleLocality;
		return locality == "0" ? CrustaceanWiggleLocality() : ParsePerpetualStorageWiggleLocality(locality);
	}

	static CrustaceanWiggleStanding wiggleStanding(DDTeamCollection const* self,
	                                               CrustaceanWiggleLocality const& locality,
	                                               CrustaceanServer id) {
		if (locality.empty()) {
			return CrustaceanWiggleStanding::Suited;
		}
		const auto server = self->server_info.find(UID(id.high, id.low));
		if (server == self->server_info.end()) {
			return CrustaceanWiggleStanding::Unknown;
		}
		return localityMatchInList(locality, server->second->getLastKnownInterface().locality)
		           ? CrustaceanWiggleStanding::Suited
		           : CrustaceanWiggleStanding::Unsuited;
	}

	static CrustaceanWiggleQueue wiggleQueue(Reference<StorageWiggler> wiggler,
	                                         CrustaceanWiggleLocality const& locality,
	                                         DDTeamCollection* collection) {
		using Self = CrustaceanWiggleQueueContext*;
		return { new CrustaceanWiggleQueueContext{ wiggler, locality, collection },
			     crustaceanDropped<CrustaceanWiggleQueueContext>,
			     [](void* self) {
			         const auto collection = Self(self)->collection;
			         return crustaceanFound(
			             Self(self)->wiggler->getNextServerId(!collection || collection->reachTSSPairTarget()));
			     },
			     [](void* self) { return toOperation(Self(self)->wiggler->onCheck()); },
			     [](void* self, CrustaceanServer id) {
			         return wiggleStanding(Self(self)->collection, Self(self)->locality, id);
			     },
			     [](void* self) { return crustaceanAnswer(Self(self)->wiggler->empty()); },
			     [](void* self) {
			         const auto collection = Self(self)->collection;
			         TraceEvent("PerpetualStorageWiggleEmptyQueue", collection->distributorId)
			             .detail("WriteValue", "No process matched the given perpetualStorageWiggleLocality")
			             .detail("PerpetualStorageWiggleLocality",
			                     collection->configuration.perpetualStorageWiggleLocality);
			     } };
	}

	static CrustaceanWiggleTempo wiggleTempo() {
		return { SERVER_KNOBS->PERPETUAL_WIGGLE_DELAY,
			     SERVER_KNOBS->CHECK_TEAM_DELAY,
			     SERVER_KNOBS->PERPETUAL_WIGGLE_SMALL_LOAD_RATIO,
			     SERVER_KNOBS->PERPETUAL_WIGGLE_MIN_BYTES_BALANCE_RATIO,
			     SERVER_KNOBS->PW_MAX_SS_LESSTHAN_MIN_BYTES_BALANCE_RATIO,
			     crustaceanAnswer(SERVER_KNOBS->PERPETUAL_WIGGLE_PAUSE_AFTER_TSS_TARGET_MET),
			     { SERVER_KNOBS->DD_STORAGE_WIGGLE_PAUSE_THRESHOLD, SERVER_KNOBS->DD_STORAGE_WIGGLE_STUCK_THRESHOLD } };
	}

	static CrustaceanWiggleGarden wiggleGarden(DDTeamCollection* collection,
	                                           AsyncVar<bool>* stopped,
	                                           PromiseStream<Void> finished,
	                                           FutureStream<Void> finishes) {
		using Self = CrustaceanWiggleContext*;
		const PrimaryRegion region(collection->primary);
		return { new CrustaceanWiggleContext{ collection,
			                                  stopped,
			                                  finished,
			                                  std::move(finishes),
			                                  StorageWiggleData().wigglingStorageServer(region),
			                                  wiggleLocality(collection) },
			     crustaceanServer(collection->distributorId),
			     toCrustacean(collection->dbContext()),
			     crustaceanAnswer(collection->primary),
			     crustaceanDropped<CrustaceanWiggleContext>,
			     wiggleTempo,
			     [](void* self) {
			         const StorageMigrationType::MigrationType type =
			             Self(self)->collection->configuration.storageMigrationType;
			         return int32_t(type);
			     },
			     []() { return crustaceanAnswer(g_simulator->isConsistencyChecked); },
			     [](void* self) { return crustaceanFound(Self(self)->collection->wigglingId); },
			     [](void* self, CrustaceanWiggleFound found) {
			         Self(self)->collection->wigglingId = found.isPresent == CrustaceanTeamAnswer::Yes
			                                                  ? Optional<UID>(UID(found.server.high, found.server.low))
			                                                  : Optional<UID>();
			     },
			     [](void* self) {
			         return Self(self)->collection->pauseWiggle->get() ? CrustaceanPause::Paused : CrustaceanPause::Running;
			     },
			     [](void* self, CrustaceanPause pause) {
			         Self(self)->collection->pauseWiggle->set(pause == CrustaceanPause::Paused);
			     },
			     [](void* self) { return toOperation(Self(self)->collection->pauseWiggle->onChange()); },
			     [](void* self) {
			         return Self(self)->stopped->get() ? CrustaceanWiggleCourse::Stopped : CrustaceanWiggleCourse::Underway;
			     },
			     [](void* self) { return toOperation(Self(self)->stopped->onChange()); },
			     [](void* self, CrustaceanPause pause) {
			         Self(self)->collection->storageWiggler->setWiggleState(
			             pause == CrustaceanPause::Paused ? StorageWiggler::PAUSE : StorageWiggler::RUN);
			     },
			     [](void* self) -> CrustaceanWiggleCensus {
			         const auto collection = Self(self)->collection;
			         return { collection->server_info.size(),
				              collection->machine_info.size(),
				              collection->configuration.storageTeamSize,
				              collection->getTargetTSSInDC(),
				              crustaceanAnswer(collection->reachTSSPairTarget()) };
			     },
			     [](void* self) -> CrustaceanWiggleTeams {
			         const auto collection = Self(self)->collection;
			         return { collection->healthyTeamCount,
				              collection->bestTeamKeepStuckCount,
				              int32_t(collection->teams.size()) };
			     },
			     [](void* self) {
			         Promise<int> moves;
			         Self(self)->collection->getUnhealthyRelocationCount.send(moves);
			         return toOperation(moves.getFuture());
			     },
			     [](void* self) {
			         auto& average = Self(self)->averageShard;
			         average.reset();
			         Self(self)->collection->getAverageShardBytes.send(average);
			         return toOperation(average.getFuture());
			     },
			     [](void* self, int64_t small) -> int32_t {
			         return Self(self)->collection->numSSToBeLoadBytesBalanced(small);
			     },
			     [](void* self, int64_t small) { return Self(self)->collection->loadBytesBalanceRatio(small); },
			     [](void* self) {
			         return crustaceanAnswer(Self(self)->collection->allServersHaveMinAvailableSpace(
			             SERVER_KNOBS->PERPETUAL_WIGGLE_MIN_AVAILABLE_SPACE_RATIO));
			     },
			     [](void* self) {
			         const auto collection = Self(self)->collection;
			         return wiggleQueue(collection->storageWiggler, Self(self)->locality, collection);
			     },
			     [](void* self, CrustaceanServer id, CrustaceanCollector<CrustaceanKey> parts) {
			         const UID server(id.high, id.low);
			         const Key key = Self(self)->wiggling.getProperty(server).key;
			         const Value value = ObjectWriter::toValue(StorageWiggleValue(server), IncludeVersion());
			         parts({ key.begin(), size_t(key.size()) });
			         parts({ value.begin(), size_t(value.size()) });
			     },
			     [](void* self, CrustaceanServer id) {
			         Self(self)->collection->nextWiggleInfo.send(StorageWiggleValue(UID(id.high, id.low)));
			     },
			     [](void* self) {
			         return toOperation(waitAndForward(Self(self)->collection->nextWiggleInfo.getFuture()));
			     },
			     [](void* self) { Self(self)->finished.send(Void()); },
			     [](void* self) { return toOperation(waitAndForward(Self(self)->finishes)); },
			     [](void* self, double seconds) {
			         const auto collection = Self(self)->collection;
			         return toOperation(collection->storageWiggler->wiggleData.addPerpetualWiggleDelay(
			             collection->dbContext().getReference(), PrimaryRegion(collection->primary), seconds));
			     },
			     [](void* self) {
			         const auto collection = Self(self)->collection;
			         return toOperation(collection->storageWiggler->wiggleData.clearPerpetualWiggleDelay(
			             collection->dbContext().getReference(), PrimaryRegion(collection->primary)));
			     },
			     [](void* self) {
			         const auto collection = Self(self)->collection;
			         return toOperation(readStorageWiggleValues(collection->dbContext(), collection->primary, false));
			     },
			     [](void* self, CrustaceanServer id) {
			         return wiggleStanding(Self(self)->collection, Self(self)->locality, id);
			     },
			     [](void* self, CrustaceanServer id) {
			         return toOperation(
			             Self(self)->collection->eraseStorageWiggleMap(&Self(self)->wiggling, UID(id.high, id.low)));
			     },
			     [](void* self) { return toOperation(Self(self)->collection->waitUntilHealthy()); },
			     [](void* self) { return toOperation(Self(self)->collection->storageWiggler->startWiggle()); },
			     [](void* self, CrustaceanServer id) {
			         return toOperation(Self(self)->collection->excludeStorageServersForWiggle(UID(id.high, id.low)));
			     },
			     [](void* self) { Self(self)->collection->includeStorageServersForWiggle(); },
			     [](void* self) {
			         Self(self)->collection->waitUntilRecruited.set(true);
			         Self(self)->collection->restartTeamBuilder.trigger();
			     },
			     [](void* self, CrustaceanServer id) {
			         const auto collection = Self(self)->collection;
			         return toOperation(collection->eraseStorageWiggleMap(&Self(self)->wiggling, UID(id.high, id.low)) &&
			                            collection->storageWiggler->finishWiggle());
			     } };
	}

	static Future<Void> perpetualStorageWiggleIterator(DDTeamCollection* self,
	                                                   AsyncVar<bool>* stopSignal,
	                                                   FutureStream<Void> finishStorageWiggleSignal) {
		return guarded([&]() -> Future<Void> {
			const auto garden = wiggleGarden(self, stopSignal, PromiseStream<Void>(), finishStorageWiggleSignal);
			return CrustaceanActor<Void>::run(
			    [&](CrustaceanCompletion completion) { return crustacean_wiggle_choose(garden, completion); });
		});
	}

	static Future<Void> perpetualStorageWiggler(DDTeamCollection* self,
	                                            AsyncVar<bool>* stopSignal,
	                                            PromiseStream<Void> finishStorageWiggleSignal) {
		return guarded([&]() -> Future<Void> {
			const auto garden = wiggleGarden(self, stopSignal, finishStorageWiggleSignal, FutureStream<Void>());
			return CrustaceanActor<Void>::run(
			    [&](CrustaceanCompletion completion) { return crustacean_wiggle_run(garden, completion); });
		});
	}

	static CrustaceanWiggleGardener wiggleGardener(DDTeamCollection* collection) {
		using Self = CrustaceanWiggleGardenerContext*;
		return { new CrustaceanWiggleGardenerContext{ collection },
			     crustaceanServer(collection->distributorId),
			     toCrustacean(collection->dbContext()),
			     crustaceanAnswer(collection->primary),
			     crustaceanDropped<CrustaceanWiggleGardenerContext>,
			     [](void* self) {
			         Self(self)->collection->pauseWiggle = makeReference<AsyncVar<bool>>(true);
			         ASSERT(Self(self)->collection->storageWiggler->isStopped());
			     },
			     [](void* self) {
			         return Self(self)->collection->storageWiggler->isStopped() ? CrustaceanWiggleCourse::Stopped
			                                                                    : CrustaceanWiggleCourse::Underway;
			     },
			     [](void* self, CrustaceanWiggleCourse course) {
			         Self(self)->collection->storageWiggler->setStopSignal(course == CrustaceanWiggleCourse::Stopped);
			     },
			     [](void* self) { return toOperation(Self(self)->collection->storageWiggler->restoreStats()); },
			     [](void* self) { return toOperation(Self(self)->collection->storageWiggler->resetStats()); },
			     [](void* self) {
			         const auto collection = Self(self)->collection;
			         auto& stopSignal = collection->storageWiggler->stopWiggleSignal;
			         auto& [_, finished, wiggles] = *Self(self);
			         wiggles.add(collection->perpetualStorageWiggleIterator(stopSignal, finished.getFuture()));
			         wiggles.add(collection->perpetualStorageWiggler(stopSignal, finished));
			     },
			     [](void* self) { return toOperation(Self(self)->wiggles.signalAndReset()); },
			     [](void* self) { Self(self)->collection->pauseWiggle->set(true); } };
	}

	static Future<Void> monitorPerpetualStorageWiggle(DDTeamCollection* self) {
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_wiggle_follow(wiggleGardener(self), completion);
		});
	}

	static CrustaceanBulletinRefuge maintenanceRefuge(DDTeamCollection* collection) {
		using Self = DDTeamCollection*;
		return { collection,
			     crustaceanServer(collection->distributorId),
			     toCrustacean(collection->dbContext()),
			     double(SERVER_KNOBS->VERSIONS_PER_SECOND),
			     [](void*) {},
			     [](void* self, CrustaceanCollector<CrustaceanKey> text) {
			         const auto zone = Self(self)->healthyZone.get();
			         if (zone.present()) {
				         text(crustaceanEnlistText(zone.get()));
			         }
			     },
			     [](void* self, CrustaceanKey zone) {
			         Self(self)->healthyZone.set(Optional<Key>(Key(StringRef(zone.first, zone.count))));
			     },
			     [](void* self) { Self(self)->healthyZone.set(Optional<Key>()); } };
	}

	static Future<Void> waitHealthyZoneChange(DDTeamCollection* self) {
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_bulletin_watch_zone(maintenanceRefuge(self), completion);
		});
	}

	static CrustaceanEnlistRole soughtRole(DDTeamCollection const* self) {
		return self->isTssRecruiting ? CrustaceanEnlistRole::Twin : CrustaceanEnlistRole::Server;
	}

	static Future<Void> monitorStorageServerRecruitment(DDTeamCollection* self) {
		using Self = DDTeamCollection*;
		const CrustaceanEnlistBoard board{
			self,
			crustaceanServer(self->distributorId),
			crustaceanAnswer(self->primary),
			SERVER_KNOBS->RECRUITMENT_IDLE_DELAY,
			[](void* self, CrustaceanCollector<CrustaceanKey> topic) {
			    const std::string& key = Self(self)->storageServerRecruitmentEventHolder->trackingKey;
			    topic(crustaceanEnlistText(key));
			},
			[](void* self) -> int32_t { return Self(self)->recruitingStream.get(); },
			[](void* self) { return toOperation(Self(self)->recruitingStream.onChange()); },
			[](void* self) { return soughtRole(Self(self)); }
		};
		return CrustaceanActor<Void>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_enlisting_keep_posted(board, completion); });
	}

	static KeyValueStoreType storeType(DDTeamCollection const* self, CrustaceanEnlistStore store) {
		const auto& configuration = self->configuration;
		return store == CrustaceanEnlistStore::Twin        ? configuration.testingStorageServerStoreType
		       : store == CrustaceanEnlistStore::Perpetual ? configuration.perpetualStoreType
		                                                   : configuration.storageServerStoreType;
	}

	static CrustaceanEnlistPreference storePreference(DDTeamCollection const* self, const LocalityData& home) {
		const auto& configuration = self->configuration;
		const StorageMigrationType::MigrationType migration = configuration.storageMigrationType;
		const bool perpetual = migration == StorageMigrationType::GRADUAL && configuration.perpetualStoreType.isValid();
		const bool suits = perpetual && (configuration.perpetualStorageWiggleLocality == "0" ||
		                                 localityMatchInList(wiggleLocality(self), home));
		return { int32_t(migration), crustaceanAnswer(perpetual), crustaceanAnswer(suits) };
	}

	static CrustaceanOperation* hireStorage(CrustaceanEnlistOfficeContext* office,
	                                        const RecruitStorageReply* candidate,
	                                        CrustaceanEnlistOrder order) {
		const auto self = office->collection;
		InitializeStorageRequest request;
		request.storeType = storeType(self, order.store);
		request.seedTag = invalidTag;
		request.reqId = UID(order.request.high, order.request.low);
		request.interfaceId = UID(order.interface.high, order.interface.low);
		request.encryptMode = self->configuration.encryptionAtRestMode;
		if (order.hasPartner == CrustaceanTeamAnswer::Yes) {
			request.tssPairIDAndVersion =
			    std::pair<UID, Version>(UID(order.partner.high, order.partner.low), order.version);
		}
		office->request = request;
		return toOperation(candidate->worker.storage.tryGetReply(request, TaskPriority::DataDistribution));
	}

	static CrustaceanEnlistOffice enlistOffice(DDTeamCollection* collection,
	                                           const RecruitStorageReply& candidate,
	                                           const DDEnabledState* enabled) {
		using Self = CrustaceanEnlistOfficeContext*;
		return { new CrustaceanEnlistOfficeContext{ collection, enabled },
			     new RecruitStorageReply(candidate),
			     crustaceanServer(collection->distributorId),
			     crustaceanAnswer(collection->primary),
			     SERVER_KNOBS->STORAGE_RECRUITMENT_DELAY,
			     SERVER_KNOBS->TSS_RECRUITMENT_TIMEOUT,
			     crustaceanDropped<CrustaceanEnlistOfficeContext>,
			     [](void* self) -> int32_t { return Self(self)->collection->recruitingStream.get(); },
			     [](void* self, int32_t openings) { Self(self)->collection->recruitingStream.set(openings); },
			     [](void* self, const RecruitStorageReply* candidate) {
			         const auto collection = Self(self)->collection;
			         const NetworkAddress home = candidate->worker.stableAddress();
			         return crustaceanAnswer(collection->numExistingSSOnAddr(crustaceanHome(home)) <= 2 &&
				                             !collection->recruitingLocalities.count(home));
			     },
			     []() { return crustaceanServer(deterministicRandom()->randomUniqueID()); },
			     [](void* self, const RecruitStorageReply* candidate, CrustaceanServer id) {
			         Self(self)->collection->recruitingIds.insert(UID(id.high, id.low));
			         Self(self)->collection->recruitingLocalities.insert(candidate->worker.stableAddress());
			     },
			     [](void* self, const RecruitStorageReply* candidate, CrustaceanServer id) {
			         Self(self)->collection->recruitingIds.erase(UID(id.high, id.low));
			         Self(self)->collection->recruitingLocalities.erase(candidate->worker.stableAddress());
			     },
			     [](void* self, const RecruitStorageReply* candidate) {
			         return storePreference(Self(self)->collection, candidate->worker.locality);
			     },
			     [](void* self, CrustaceanEnlistStore store, CrustaceanCollector<CrustaceanKey> name) {
			         const std::string text = storeType(Self(self)->collection, store).toString();
			         name(crustaceanEnlistText(text));
			     },
			     [](void* self, const RecruitStorageReply* candidate, CrustaceanEnlistOrder order) {
			         return hireStorage(Self(self), candidate, order);
			     },
			     [](void* self, CrustaceanServer id) {
			         return crustaceanAnswer(Self(self)->collection->server_and_tss_info.count(UID(id.high, id.low)));
			     },
			     [](void* self, const RecruitStorageReply* candidate, const ErrorOr<InitializeStorageReply>* hired) {
			         const auto collection = Self(self)->collection;
			         collection->addServer(hired->get().interf,
				                           candidate->processClass,
				                           collection->serverTrackerErrorOut,
				                           hired->get().addedVersion,
				                           *Self(self)->enabled);
			     },
			     [](void* self) { Self(self)->collection->waitUntilRecruited.set(false); },
			     [](void* self) { Self(self)->collection->restartRecruiting.trigger(); } };
	}

	static Future<Void> enlistStorage(DDTeamCollection* self,
	                                  const RecruitStorageReply& candidate,
	                                  const DDEnabledState* enabled,
	                                  CrustaceanEnlistRole role,
	                                  const void* pairing) {
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_enlisting_run(enlistOffice(self, candidate, enabled), role, pairing, completion);
		});
	}

	static void surveyTenants(DDTeamCollection const* self, CrustaceanCollector<CrustaceanEnlistTenant> tenants) {
		for (const auto& [id, server] : self->server_and_tss_info) {
			const auto interface = server->getLastKnownInterface();
			const bool blocks = self->server_status.get(interface.id()).excludeOnRecruit();
			const std::string address = blocks ? interface.address().toString() : std::string();
			tenants({ { toCrustacean(crustaceanHome(interface.stableAddress())),
			            blocks ? CrustaceanOccupation::Blocking : CrustaceanOccupation::Ignored },
			          crustaceanEnlistText(address) });
		}
	}

	static void surveyExcluded(DDTeamCollection const* self, CrustaceanCollector<CrustaceanTeamAddress> addresses) {
		for (const auto& listed : self->excludedServers.getKeys()) {
			if (self->excludedServers.get(listed) != DDTeamCollection::Status::NONE) {
				addresses(toCrustacean(listed));
			}
		}
	}

	static CrustaceanOperation* callController(CrustaceanEnlistAgencyContext* self,
	                                           const CrustaceanTeamAddress* first,
	                                           size_t count,
	                                           CrustaceanTeamAnswer critical) {
		RecruitStorageRequest request;
		std::transform(first, first + count, std::back_inserter(request.excludeAddresses), &toExclusion);
		request.criticalRecruitment = critical == CrustaceanTeamAnswer::Yes;
		request.includeDCs = self->collection->includedDCs;
		self->lastRequest = request;
		return toOperation(
		    brokenPromiseToNever(self->controller->get().getReply(request, TaskPriority::DataDistribution)));
	}

	static CrustaceanWiggleFound doomedTwin(DDTeamCollection* self, size_t place) {
		const auto twin = std::next(self->tss_info_by_pair.begin(), place)->second;
		const UID id = twin->getId();
		const bool isDoomed = self->shouldHandleServer(twin->getLastKnownInterface()) &&
		                      self->server_and_tss_info.count(id) && twin->killTss.canBeSet();
		return crustaceanFound(isDoomed ? Optional<UID>(id) : Optional<UID>());
	}

	static CrustaceanEnlistAftermath killTwin(DDTeamCollection* self, size_t place) {
		Promise<Void> killed = std::next(self->tss_info_by_pair.begin(), place)->second->killTss;
		Promise<Void> shutdown = self->shutdown;
		killed.send(Void());
		return shutdown.canBeSet() ? CrustaceanEnlistAftermath::Continuing : CrustaceanEnlistAftermath::Destroyed;
	}

	static CrustaceanEnlistAgency enlistAgency(
	    DDTeamCollection* collection,
	    Reference<IAsyncListener<RequestStream<RecruitStorageRequest>>> recruitStorage,
	    const DDEnabledState* enabled) {
		using Self = CrustaceanEnlistAgencyContext*;
		using Addresses = CrustaceanCollector<CrustaceanTeamAddress>;
		return { new CrustaceanEnlistAgencyContext{ collection, recruitStorage, enabled },
			     crustaceanServer(collection->distributorId),
			     crustaceanAnswer(collection->primary),
			     SERVER_KNOBS->TSS_DD_CHECK_INTERVAL,
			     FLOW_KNOBS->PREVENT_FAST_SPIN_DELAY,
			     crustaceanDropped<CrustaceanEnlistAgencyContext>,
			     [](void* self, CrustaceanCollector<CrustaceanEnlistTenant> tenants) {
			         surveyTenants(Self(self)->collection, tenants);
			     },
			     [](void* self, Addresses addresses) {
			         for (const auto& address : Self(self)->collection->recruitingLocalities) {
				         addresses(toCrustacean(crustaceanHome(address)));
			         }
			     },
			     [](void* self, Addresses addresses) { surveyExcluded(Self(self)->collection, addresses); },
			     [](void* self, Addresses addresses) {
			         for (const auto& invalid : Self(self)->collection->invalidLocalityAddr) {
				         addresses(toCrustacean(invalid));
			         }
			     },
			     [](CrustaceanTeamAddress address, CrustaceanCollector<CrustaceanKey> name) {
			         const std::string text = toExclusion(address).toString();
			         name(crustaceanEnlistText(text));
			     },
			     [](void* self) -> CrustaceanEnlistMuster {
			         const auto collection = Self(self)->collection;
			         return { collection->getTargetTSSInDC(),
				              collection->healthyTeamCount,
				              collection->includedDCs.size() };
			     },
			     [](void* self, int32_t missing) -> CrustaceanTwins {
			         const auto collection = Self(self)->collection;
			         return { missing,
				              collection->tss_info_by_pair.size(),
				              crustaceanAnswer(collection->isTssRecruiting),
				              crustaceanAnswer(collection->zeroHealthyTeams->get()) };
			     },
			     [](void* self, CrustaceanEnlistRole role) {
			         Self(self)->collection->isTssRecruiting = role == CrustaceanEnlistRole::Twin;
			     },
			     [](void* self) { return toOperation(Self(self)->collection->initialFailureReactionDelay); },
			     [](void* self, const CrustaceanTeamAddress* first, size_t count, CrustaceanTeamAnswer critical) {
			         return callController(Self(self), first, count, critical);
			     },
			     [](void* self) { return toOperation(Self(self)->controller->onChange()); },
			     [](void* self) { return toOperation(Self(self)->collection->zeroHealthyTeams->onChange()); },
			     [](void* self) { return toOperation(Self(self)->collection->restartRecruiting.onTrigger()); },
			     [](void* self, const RecruitStorageReply* candidate, CrustaceanEnlistRole role, const void* pairing) {
			         const auto collection = Self(self)->collection;
			         collection->addActor.send(
			             enlistStorage(collection, *candidate, Self(self)->enabled, role, pairing));
			     },
			     [](void* self, size_t place) { return doomedTwin(Self(self)->collection, place); },
			     [](void* self, size_t place) { return killTwin(Self(self)->collection, place); } };
	}

	static Future<Void> storageRecruiter(
	    DDTeamCollection* self,
	    Reference<IAsyncListener<RequestStream<RecruitStorageRequest>>> recruitStorage,
	    DDEnabledState const* ddEnabledState) {
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_enlisting_recruit(enlistAgency(self, recruitStorage, ddEnabledState), completion);
		});
	}

	static CrustaceanBulletinRegistrar replicaRegistrar(DDTeamCollection* collection, Optional<Key> datacenter) {
		using Self = CrustaceanBulletinRegistrarContext*;
		std::vector<Future<Void>> updates;
		for (const auto& [_, server] : collection->server_info) {
			updates.push_back(server->updated.getFuture());
		}
		return { new CrustaceanBulletinRegistrarContext{ collection, datacenter, updates },
			     crustaceanServer(collection->distributorId),
			     crustaceanAnswer(collection->primary),
			     crustaceanDropped<CrustaceanBulletinRegistrarContext>,
			     [](void* self, CrustaceanCollector<CrustaceanKey> text) {
			         if (Self(self)->datacenter.present()) {
				         text(crustaceanEnlistText(Self(self)->datacenter.get()));
			         }
			     },
			     [](void* self) -> int32_t { return Self(self)->collection->configuration.storageTeamSize; },
			     [](void* self) {
			         return toOperation(Self(self)->collection->initialFailureReactionDelay &&
				                        waitForAll(Self(self)->updates));
			     },
			     [](void* self) { return toOperation(Self(self)->collection->waitUntilHealthy()); },
			     [](void* self, int32_t replicas) {
			         return toOperation(
				         Self(self)->collection->db->tryUpdateReplicasKeyForDc(Self(self)->datacenter, replicas));
			     } };
	}

	static Future<Void> updateReplicasKey(DDTeamCollection* self, Optional<Key> dcId) {
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_bulletin_update_replicas(replicaRegistrar(self, dcId), completion);
		});
	}

	static Future<Void> serverGetTeamRequests(DDTeamCollection* self, TeamCollectionInterface tci) {
		using Self = CrustaceanBulletinCounterContext*;
		const CrustaceanBulletinCounter counter{
			new CrustaceanBulletinCounterContext{ self, tci, {} },
			crustaceanDropped<CrustaceanBulletinCounterContext>,
			[](void* self) {
			    Self(self)->request = waitAndForward(Self(self)->interface.getTeam.getFuture());
			    return toOperation(success(Self(self)->request));
			},
			[](void* self) {
			    return Self(self)->request.get().findTeamByServers ? CrustaceanBulletinInquiry::ByServers
				                                                   : CrustaceanBulletinInquiry::ByWorth;
			},
			[](void* self) {
			    getTeamByServers(Self(self)->collection, Self(self)->request.get());
			    Self(self)->request = Future<GetTeamRequest>();
			},
			[](void* self) {
			    const auto collection = Self(self)->collection;
			    collection->addActor.send(collection->getTeam(Self(self)->request.get()));
			    Self(self)->request = Future<GetTeamRequest>();
			}
		};
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_bulletin_serve_teams(counter, completion);
		});
	}

	static Future<Void> monitorHealthyTeams(DDTeamCollection* self) {
		using Self = DDTeamCollection*;
		const CrustaceanBulletinSiren siren{
			self,
			crustaceanServer(self->distributorId),
			SERVER_KNOBS->DD_ZERO_HEALTHY_TEAM_DELAY,
			[](void*) {},
			[](void* self) { return crustaceanAnswer(Self(self)->zeroHealthyTeams->get()); },
			[](void* self) { return toOperation(Self(self)->zeroHealthyTeams->onChange()); },
			[](void* self) {
			    Self(self)->doBuildTeams = true;
			    return toOperation(Self(self)->checkBuildTeams());
			}
		};
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_bulletin_keep_teams_healthy(siren, completion);
		});
	}

	static CrustaceanBulletinAcquaintance acquaintanceWith(DDTeamCollection* self,
	                                                       const StorageServerInterface& interface,
	                                                       const ProcessClass& processClass) {
		const auto known = self->server_and_tss_info.find(interface.id());
		if (!self->shouldHandleServer(interface)) {
			return CrustaceanBulletinAcquaintance::Foreign;
		}
		if (known == self->server_and_tss_info.end()) {
			return self->recruitingIds.count(interface.id()) ? CrustaceanBulletinAcquaintance::Recruiting
			                                                 : CrustaceanBulletinAcquaintance::Unknown;
		}
		const auto& server = known->second;
		const bool changed =
		    interface.getValue.getEndpoint() != server->getLastKnownInterface().getValue.getEndpoint() ||
		    processClass != server->getLastKnownClass().classType();
		return changed ? CrustaceanBulletinAcquaintance::Changed : CrustaceanBulletinAcquaintance::Unchanged;
	}

	static CrustaceanBulletinDirectory serverDirectory(DDTeamCollection* collection,
	                                                   FutureStream<Void> removals,
	                                                   const DDEnabledState* enabled) {
		using Self = CrustaceanBulletinDirectoryContext*;
		return { new CrustaceanBulletinDirectoryContext{ collection, removals, enabled, {} },
			     crustaceanServer(collection->distributorId),
			     SERVER_KNOBS->SERVER_LIST_DELAY,
			     crustaceanDropped<CrustaceanBulletinDirectoryContext>,
			     [](void* self) {
			         Self(self)->fetched = Self(self)->collection->db->getServerListAndProcessClasses();
			         return toOperation(success(Self(self)->fetched));
			     },
			     [](void* self) { return toOperation(waitAndForward(Self(self)->removals)); },
			     [](void* self) { return Self(self)->fetched.get().servers.size(); },
			     [](void* self, size_t place) {
			         const auto& [interface, processClass] = Self(self)->fetched.get().servers[place];
			         return acquaintanceWith(Self(self)->collection, interface, processClass);
			     },
			     [](void* self, size_t place) {
			         const auto arrived = Self(self)->fetched.get().servers[place];
			         auto& server = Self(self)->collection->server_and_tss_info[arrived.first.id()];
			         const auto changed = server->interfaceChanged;
			         server->interfaceChanged = Promise<std::pair<StorageServerInterface, ProcessClass>>();
			         server->onInterfaceChanged = server->interfaceChanged.getFuture();
			         changed.send(arrived);
			     },
			     [](void* self, size_t place) {
			         const auto collection = Self(self)->collection;
			         const auto& infos = Self(self)->fetched.get();
			         const auto& [interface, processClass] = infos.servers[place];
			         collection->addServer(interface,
				                           processClass,
				                           collection->serverTrackerErrorOut,
				                           infos.readVersion.get(),
				                           *Self(self)->enabled);
			     },
			     [](void* self) { Self(self)->fetched = Future<ServerWorkerInfos>(); } };
	}

	static Future<Void> waitServerListChange(DDTeamCollection* self,
	                                         FutureStream<Void> serverRemoved,
	                                         const DDEnabledState* ddEnabledState) {
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_bulletin_follow_directory(serverDirectory(self, serverRemoved, ddEnabledState), completion);
		});
	}

	static Future<UID> getNextWigglingServerID(Reference<StorageWiggler> wiggler,
	                                           CrustaceanWiggleLocality localityKeyValues = CrustaceanWiggleLocality(),
	                                           DDTeamCollection* teamCollection = nullptr) {
		ASSERT(wiggler->teamCollection == teamCollection);
		const auto next = CrustaceanActor<Standalone<StringRef>>::run([&](CrustaceanCompletion completion) {
			return crustacean_wiggle_next(wiggleQueue(wiggler, localityKeyValues, teamCollection), completion);
		});
		return map(next, [](Standalone<StringRef> const& text) { return crustaceanWiggled(text); });
	}

	static CrustaceanTeamAnswer isDue(DDTeamCollection* self, CrustaceanSteeringWatch watch) {
		switch (watch) {
		case CrustaceanSteeringWatch::DiscardedTeams:
			return crustaceanAnswer(self->badTeamRemover.isReady());
		case CrustaceanSteeringWatch::Replication:
			return crustaceanAnswer(ddLargeTeamEnabled());
		case CrustaceanSteeringWatch::WrongStores:
			return crustaceanAnswer(self->wrongStoreTypeRemover.isReady());
		case CrustaceanSteeringWatch::ReplicaCount:
			return crustaceanAnswer(self->includedDCs.size());
		case CrustaceanSteeringWatch::Exclusions:
		case CrustaceanSteeringWatch::Maintenance:
		case CrustaceanSteeringWatch::Wiggle:
			return crustaceanAnswer(!self->db->isMocked());
		default:
			return CrustaceanTeamAnswer::Yes;
		}
	}

	static Future<Void> watchWith(CrustaceanSteeringHelmContext& helm, CrustaceanSteeringWatch watch) {
		const auto self = helm.collection.getPtr();
		switch (watch) {
		case CrustaceanSteeringWatch::Requests:
			return self->serverGetTeamRequests(helm.interface);
		case CrustaceanSteeringWatch::DiscardedTeams:
			self->badTeamRemover = self->removeBadTeams();
			return self->badTeamRemover;
		case CrustaceanSteeringWatch::SpareMachineTeams:
			return self->machineTeamRemover();
		case CrustaceanSteeringWatch::SpareServerTeams:
			return self->serverTeamRemover();
		case CrustaceanSteeringWatch::Replication:
			return self->fixUnderReplicationLoop();
		case CrustaceanSteeringWatch::WrongStores:
			self->wrongStoreTypeRemover = self->removeWrongStoreType();
			return self->wrongStoreTypeRemover;
		case CrustaceanSteeringWatch::ReplicaCount:
			return self->updateReplicasKey(self->includedDCs[0]);
		case CrustaceanSteeringWatch::Recruiter:
			return self->storageRecruiter(helm.recruitment, *helm.enabled);
		case CrustaceanSteeringWatch::Recruitment:
			return self->monitorStorageServerRecruitment();
		case CrustaceanSteeringWatch::ServerList:
			return self->waitServerListChange(helm.removals.getFuture(), *helm.enabled);
		case CrustaceanSteeringWatch::HealthyTeams:
			return self->monitorHealthyTeams();
		case CrustaceanSteeringWatch::Exclusions:
			return self->trackExcludedServers();
		case CrustaceanSteeringWatch::Maintenance:
			return self->waitHealthyZoneChange();
		case CrustaceanSteeringWatch::Wiggle:
			return self->monitorPerpetualStorageWiggle();
		}
		UNREACHABLE();
	}

	static Future<Void> run(Reference<DDTeamCollection> teamCollection,
	                        Reference<InitialDataDistribution> initData,
	                        TeamCollectionInterface tci,
	                        Reference<IAsyncListener<RequestStream<RecruitStorageRequest>>> recruitStorage,
	                        DDEnabledState const* ddEnabledState) {
		using Self = CrustaceanSteeringHelmContext*;
		const auto collection = teamCollection.getPtr();
		const CrustaceanSteeringHelm helm{
			new CrustaceanSteeringHelmContext{ teamCollection,
			                                   initData,
			                                   tci,
			                                   recruitStorage,
			                                   ddEnabledState,
			                                   {},
			                                   actorCollection(collection->addActor.getFuture()),
			                                   {},
			                                   {} },
			crustaceanServer(collection->distributorId),
			crustaceanAnswer(collection->primary),
			SERVER_KNOBS->DATA_DISTRIBUTION_LOGGING_INTERVAL,
			crustaceanDropped<CrustaceanSteeringHelmContext>,
			[](void* self) { return toOperation(Self(self)->collection->init(Self(self)->origin, *Self(self)->enabled)); },
			[](void* self) { Self(self)->origin.clear(); },
			[](void* self) { return toOperation(Self(self)->failure); },
			[](void* self) { return toOperation(Self(self)->collection->serverTrackerErrorOut.getFuture()); },
			[](void* self) { return toOperation(Self(self)->collection->readyToStart); },
			[](void* self, CrustaceanSteeringWatch watch) { return isDue(Self(self)->collection.getPtr(), watch); },
			[](void* self, CrustaceanSteeringWatch watch) {
			    Self(self)->collection->addActor.send(watchWith(*Self(self), watch));
			},
			[](void* self) { Self(self)->collection->traceTeamCollectionInfo(); },
			[](void* self) {
			    return toOperation(map(waitAndForward(Self(self)->collection->removedServers.getFuture()), [self](UID const& id) {
				    Self(self)->removedServer = id;
				    return Void();
			    }));
			},
			[](void* self) { Self(self)->collection->removeServer(Self(self)->removedServer); },
			[](void* self) {
			    return toOperation(map(waitAndForward(Self(self)->collection->removedTSS.getFuture()), [self](UID const& id) {
				    Self(self)->removedTwin = id;
				    return Void();
			    }));
			},
			[](void* self) { Self(self)->collection->removeTSS(Self(self)->removedTwin); },
			[](void* self) { Self(self)->removals.send(Void()); },
			[](void* self) { Self(self)->collection->restartRecruiting.trigger(); },
			[](void* self) { return toOperation(Self(self)->collection->zeroHealthyTeams->onChange()); },
			[](void* self) { return crustaceanAnswer(Self(self)->collection->zeroHealthyTeams->get()); },
			[](void* self) {
			    const auto& collection = Self(self)->collection;
			    size_t standing = 0;
			    for (const auto& [id, _] : collection->server_info) {
				    standing += !collection->server_status.get(id).isFailed;
			    }
			    return CrustaceanSteeringFreight{ collection->getDebugTotalDataInFlight(),
				                                  collection->unhealthyServers,
				                                  collection->server_info.size(),
				                                  standing,
				                                  collection->teams.size(),
				                                  collection->configuration.storageTeamSize,
				                                  crustaceanAnswer(collection->zeroOptimalTeams.get()) };
			},
			[](void* self, CrustaceanCollector<CrustaceanSteeringRank> ranks) {
			    for (const auto& [priority, teams] : Self(self)->collection->priority_teams) {
				    ranks({ priority, teams });
			    }
			}
		};
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_steering_steer(helm, completion);
		});
	}
	static CrustaceanPortraitCanvas capture(CrustaceanPortraitContext& portrait) {
		const auto& self = *portrait.collection;
		portrait.teamSize = self.configuration.storageTeamSize;
		portrait.servers.clear();
		for (const auto& [_, server] : self.server_info) {
			portrait.servers.push_back(server);
		}
		portrait.teams = self.teams;
		for (const auto& [machineId, info] : self.machine_info) {
			portrait.machines.emplace(machineId, snapshotOf(self, *info));
		}
		portrait.listedMachines.assign(portrait.machines.begin(), portrait.machines.end());
		portrait.machineTeams = self.machineTeams;
		for (const auto& key : self.server_status.getKeys()) {
			portrait.standings[key] = self.server_status.get(key);
		}
		return { portrait.teamSize,
			     portrait.servers.size(),
			     portrait.teams.size(),
			     portrait.listedMachines.size(),
			     portrait.machineTeams.size() };
	}

	static CrustaceanPortraitServerSketch sketchOf(const TCServerInfo& server) {
		const auto statistics = server.getStorageStats();
		const bool measured = server.metricsPresent();
		const auto space = measured ? server.spaceBytes() : std::pair<int64_t, int64_t>(0, 0);
		return { crustaceanServer(server.getId()),
			     server.getTeams().size(),
			     crustaceanAnswer(server.isInDesiredDC()),
			     server.getDataInFlightToServer(),
			     server.getReadInFlightToServer(),
			     crustaceanAnswer(server.isWigglePausedServer()),
			     crustaceanAnswer(measured),
			     space.first,
			     space.second,
			     measured ? server.loadBytes() : 0,
			     crustaceanAnswer(statistics.present()),
			     statistics.present() ? statistics.get().cpuUsage : 0.0 };
	}

	static CrustaceanPortraitStandingSketch standingOf(CrustaceanPortraitContext const& portrait, size_t place) {
		const auto& self = *portrait.collection;
		const auto& server = *portrait.servers[place];
		const auto found = portrait.standings.find(server.getId());
		const auto status = found != portrait.standings.end() ? found->second : ServerStatus();
		return { crustaceanServer(server.getId()),
			     crustaceanAnswer(residenceOf(self, server).present()),
			     crustaceanAnswer(self.isMachineHealthy(machineOf(self, server))),
			     machineTeamsNear(self, server),
			     crustaceanAnswer(found != portrait.standings.end()),
			     crustaceanAnswer(status.isUnhealthy()),
			     crustaceanAnswer(status.isWiggling),
			     crustaceanAnswer(status.isFailed),
			     crustaceanAnswer(status.isUndesired),
			     crustaceanAnswer(status.isWrongConfiguration),
			     crustaceanAnswer(status.initialized),
			     crustaceanAnswer(status.excludeOnRecruit()) };
	}

	static CrustaceanPortraitTeamSketch sketchOf(DDTeamCollection const& self, const TCTeamInfo& team) {
		const ShardsAffectedByTeamFailure::Team members(team.getServerIDs(), self.primary);
		return { crustaceanAnswer(team.isHealthy()),
			     size_t(team.size()),
			     team.getDataInFlightToTeam(),
			     team.getLoadBytes(),
			     team.getReadLoad(),
			     team.getAverageCPU(),
			     team.getReadInFlightToTeam(),
			     team.getMinAvailableSpace(),
			     team.getMinAvailableSpaceRatio(),
			     crustaceanAnswer(team.isOptimal()),
			     crustaceanAnswer(team.isWrongConfiguration()),
			     team.getPriority(),
			     crustaceanAnswer(team.hasWigglePausedServer()),
			     self.shardsAffectedByTeamFailure->getShardsFor(members).size() };
	}

	static CrustaceanPortraitMachineSketch sketchOf(CrustaceanPortraitContext const& portrait, size_t place) {
		const auto& machine = *portrait.listedMachines[place].second;
		const bool healthy =
		    std::any_of(machine.serversOnMachine.begin(), machine.serversOnMachine.end(), [&](const auto& server) {
			    const auto found = portrait.standings.find(server->getId());
			    return found != portrait.standings.end() && !found->second.isUnhealthy();
		    });
		return { crustaceanAnswer(portrait.machines.count(machine.machineID)),
			     machine.serversOnMachine.size(),
			     crustaceanAnswer(healthy),
			     machine.machineTeams.size() };
	}

	static Future<Void> printSnapshotTeamsInfo(Reference<DDTeamCollection> self) {
		using Self = CrustaceanPortraitContext*;
		using Text = CrustaceanCollector<CrustaceanKey>;
		const CrustaceanPortraitSitter sitter{
			new CrustaceanPortraitContext{ self, 0, {}, {}, {}, {}, {}, {} },
			crustaceanServer(self->distributorId),
			crustaceanAnswer(self->primary),
			{ double(SERVER_KNOBS->DD_TEAMS_INFO_PRINT_INTERVAL),
			  SERVER_KNOBS->DD_TEAMS_INFO_PRINT_YIELD_COUNT,
			  SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER,
			  SERVER_KNOBS->MAX_TEAMS_PER_SERVER },
			crustaceanDropped<CrustaceanPortraitContext>,
			[](void* self) {
			    const auto& collection = Self(self)->collection;
			    return toOperation(collection->printDetailedTeamsInfo.onTrigger() ||
				                   collection->db->waitDDTeamInfoPrintSignal());
			},
			[](void* self) { return capture(*Self(self)); },
			[](void* self, size_t place) { return sketchOf(*Self(self)->servers[place]); },
			[](void* self, size_t place, Text text) {
			    crustaceanGuardTell(
				    text, residenceOf(*Self(self)->collection, *Self(self)->servers[place]).get().contents().toString());
			},
			[](void* self, size_t place) { return standingOf(*Self(self), place); },
			[](void* self, size_t place, Text text) {
			    crustaceanGuardTell(text, Self(self)->standings.at(Self(self)->servers[place]->getId()).locality.toString());
			},
			[](void* self, size_t place) { return sketchOf(*Self(self)->collection, *Self(self)->teams[place]); },
			[](void* self, size_t place, Text text) { crustaceanGuardTell(text, Self(self)->teams[place]->getTeamID()); },
			[](void* self, size_t place, Text text) {
			    crustaceanGuardTell(text, Self(self)->teams[place]->getServerIDsStr());
			},
			[](void* self, size_t place) { return sketchOf(*Self(self), place); },
			[](void* self, size_t place, Text text) {
			    crustaceanGuardTell(text, Self(self)->listedMachines[place].first.contents().toString());
			},
			[](void* self, size_t place, Text text) {
			    crustaceanGuardTell(text, Self(self)->listedMachines[place].second->getServersIDStr());
			},
			[](void* self, size_t place) {
			    return lodgerCount(*Self(self)->collection, *Self(self)->machineTeams[place]);
			},
			[](void* self, size_t place, Text text) {
			    crustaceanGuardTell(text, Self(self)->machineTeams[place]->getMachineIDsStr());
			}
		};
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_portrait_print(sitter, completion);
		});
	}
};

using CrustaceanTeamDesk = DDTeamCollectionImpl::Desk;
using CrustaceanTeamVigil = DDTeamCollectionImpl::Vigil;

extern "C" {
void crustacean_team_desk_drop(CrustaceanTeamDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_team_desk_settle(CrustaceanTeamDesk* desk) {
	return awaited(desk->settle());
}
int32_t crustacean_team_desk_is_preparing(CrustaceanTeamDesk* desk) {
	return desk->isPreparing();
}
void crustacean_team_desk_answer_unprepared(CrustaceanTeamDesk* desk) {
	desk->answerUnprepared();
}
void crustacean_team_desk_refresh_pivots(CrustaceanTeamDesk* desk) {
	desk->refreshPivots();
}
int32_t crustacean_team_desk_knows_source(CrustaceanTeamDesk* desk) {
	return desk->knowsSource();
}
int32_t crustacean_team_desk_has_teams(CrustaceanTeamDesk* desk) {
	return desk->hasTeams();
}
CrustaceanReplicas crustacean_team_desk_replicas(CrustaceanTeamDesk* desk) {
	return desk->replicas();
}
int32_t crustacean_team_desk_gather(CrustaceanTeamDesk* desk, int32_t replicas) {
	return desk->gather(replicas);
}
CrustaceanShortage crustacean_team_desk_first_shortage(CrustaceanTeamDesk* desk, int32_t replicas) {
	const auto& since = desk->firstShortage(replicas);
	return { since.orDefault(0), since.present() };
}
void crustacean_team_desk_keep_first_shortage(CrustaceanTeamDesk* desk, int32_t replicas, CrustaceanShortage shortage) {
	desk->firstShortage(replicas) = shortage.isKnown ? Optional<double>(shortage.since) : Optional<double>();
}
double crustacean_team_desk_patience(CrustaceanTeamDesk*) {
	return SERVER_KNOBS->DD_LARGE_TEAM_DELAY;
}
void crustacean_team_desk_mark_short(CrustaceanTeamDesk* desk) {
	desk->markShort();
}
void crustacean_team_desk_give_large_team(CrustaceanTeamDesk* desk,
                                          DDTeamCollectionImpl::Source source,
                                          int32_t replicas) {
	desk->giveLargeTeam(source, replicas);
}
CrustaceanTeamSearch crustacean_team_desk_search(CrustaceanTeamDesk* desk) {
	return desk->search();
}
int32_t crustacean_team_desk_is_strict(CrustaceanTeamDesk* desk) {
	return desk->request.storageQueueAware || desk->request.wantTrueBestIfMoveout;
}
void crustacean_team_desk_relent(CrustaceanTeamDesk* desk) {
	desk->request.storageQueueAware = false;
	desk->request.wantTrueBestIfMoveout = false;
}
void crustacean_team_desk_describe(CrustaceanTeamDesk* desk, CrustaceanCollector<CrustaceanKey> text) {
	crustaceanGuardTell(text, desk->request.getDesc());
}
CrustaceanTeamOutlook crustacean_team_desk_outlook(CrustaceanTeamDesk* desk) {
	return desk->outlook();
}
void crustacean_team_desk_give_catch(CrustaceanTeamDesk* desk, DDTeamCollectionImpl::Source source) {
	desk->answer(desk->caught, source);
}
void crustacean_team_desk_give_nothing(CrustaceanTeamDesk* desk, DDTeamCollectionImpl::Source source) {
	desk->answer({}, source);
}
void crustacean_team_desk_refuse(CrustaceanTeamDesk* desk, CrustaceanOutcome fault) {
	desk->refuse(toError(fault));
}

void crustacean_team_vigil_drop(CrustaceanTeamVigil* vigil) {
	delete vigil;
}
void crustacean_team_vigil_name(CrustaceanTeamVigil* vigil, CrustaceanCollector<CrustaceanKey> text) {
	crustaceanGuardTell(text, vigil->team->getDesc());
}
void crustacean_team_vigil_label(CrustaceanTeamVigil* vigil, CrustaceanCollector<CrustaceanKey> text) {
	crustaceanGuardTell(text, vigil->team->getTeamID());
}
CrustaceanTeamAnswer crustacean_team_vigil_is_misconfigured(CrustaceanTeamVigil* vigil) {
	return crustaceanAnswer(vigil->team->isWrongConfiguration());
}
void crustacean_team_vigil_misconfigure(CrustaceanTeamVigil* vigil, CrustaceanTeamAnswer misconfigured) {
	vigil->team->setWrongConfiguration(misconfigured == CrustaceanTeamAnswer::Yes);
}
CrustaceanTeamAnswer crustacean_team_vigil_is_healthy(CrustaceanTeamVigil* vigil) {
	return crustaceanAnswer(vigil->team->isHealthy());
}
void crustacean_team_vigil_assess(CrustaceanTeamVigil* vigil, CrustaceanTeamAnswer healthy) {
	vigil->team->setHealthy(healthy == CrustaceanTeamAnswer::Yes);
}
int32_t crustacean_team_vigil_priority(CrustaceanTeamVigil* vigil) {
	return vigil->team->getPriority();
}
void crustacean_team_vigil_prioritize(CrustaceanTeamVigil* vigil, int32_t priority) {
	vigil->team->setPriority(priority);
}
void crustacean_team_vigil_count_priority(CrustaceanTeamVigil* vigil, int32_t priority, int32_t step) {
	vigil->countPriority(priority, step);
}
CrustaceanTeamAnswer crustacean_team_vigil_is_settled(CrustaceanTeamVigil* vigil) {
	return crustaceanAnswer(vigil->isSettled());
}
CrustaceanTeamAnswer crustacean_team_vigil_none_healthy(CrustaceanTeamVigil* vigil) {
	return crustaceanAnswer(vigil->noneHealthy());
}
void crustacean_team_vigil_signal_none_healthy(CrustaceanTeamVigil* vigil, CrustaceanTeamAnswer noneHealthy) {
	vigil->signalNoneHealthy(noneHealthy);
}
void crustacean_team_vigil_signal_none_optimal(CrustaceanTeamVigil* vigil, CrustaceanTeamAnswer noneOptimal) {
	vigil->signalNoneOptimal(noneOptimal);
}
int64_t crustacean_team_vigil_count_healthy(CrustaceanTeamVigil* vigil, int32_t step) {
	return vigil->countHealthy(step);
}
int64_t crustacean_team_vigil_count_optimal(CrustaceanTeamVigil* vigil, int32_t step) {
	return vigil->countOptimal(step);
}
void crustacean_team_vigil_describe_collection(CrustaceanTeamVigil* vigil) {
	vigil->describeCollection();
}
CrustaceanTeamCondition crustacean_team_vigil_examine(CrustaceanTeamVigil* vigil,
                                                      CrustaceanCollector<CrustaceanTrouble> troubles) {
	return vigil->examine(troubles);
}
CrustaceanOutcome crustacean_team_vigil_trust(CrustaceanTeamVigil* vigil, size_t left) {
	return attempted([&] { vigil->trust(left); });
}
CrustaceanOperation* crustacean_team_vigil_changed(CrustaceanTeamVigil* vigil) {
	return vigil->changed();
}
void crustacean_team_vigil_mourn(CrustaceanTeamVigil* vigil) {
	vigil->mourning = DDTeamCollectionImpl::zeroServerLeftLoggerActor(vigil->self, vigil->team);
}
void crustacean_team_vigil_stop_mourning(CrustaceanTeamVigil* vigil) {
	vigil->mourning = Void();
}
size_t crustacean_team_vigil_shards(CrustaceanTeamVigil* vigil) {
	return vigil->listShards();
}
CrustaceanOutcome crustacean_team_vigil_holders(CrustaceanTeamVigil* vigil,
                                                size_t shard,
                                                CrustaceanCollector<CrustaceanHolder> holders) {
	return attempted([&] { vigil->visitHolders(shard, holders); });
}
void crustacean_team_vigil_relocate(CrustaceanTeamVigil* vigil, size_t shard, int32_t priority, size_t left) {
	vigil->relocate(shard, priority, left);
}
}

void DDTeamCollection::updateTeamPivotValues() {
	if (now() - teamPivots.lastPivotValuesUpdate >= SERVER_KNOBS->DD_TEAM_PIVOT_UPDATE_DELAY) {
		const auto pivots = crustacean_chooser_update_pivots(
		    this,
		    crustaceanRules(),
		    DDTeamCollectionImpl::crustaceanLedger(this),
		    { teamPivots.pivotAvailableSpaceRatio, teamPivots.pivotCPU, teamPivots.minTeamAvgCPU });
		teamPivots.pivotAvailableSpaceRatio = pivots.space;
		teamPivots.pivotCPU = pivots.cpu;
		teamPivots.minTeamAvgCPU = pivots.leastCpu;
		teamPivots.lastPivotValuesUpdate = now();
	}
}

int32_t DDTeamCollection::getTargetTSSInDC() const {
	return crustacean_twin_goal({ configuration.desiredTSSCount, configuration.usableRegions, crustaceanAnswer(primary) });
}

bool DDTeamCollection::reachTSSPairTarget() const {
	return tss_info_by_pair.size() >= getTargetTSSInDC();
}

Reference<TCMachineTeamInfo> DDTeamCollection::findMachineTeam(
    std::vector<Standalone<StringRef>> const& machineIDs) const {
	if (machineIDs.empty()) {
		return Reference<TCMachineTeamInfo>();
	}

	return CrustaceanTenancy(this).machineTeamOf(machineIDs);
}

void DDTeamCollection::traceServerInfo() const {
	int i = 0;

	TraceEvent("ServerInfo", distributorId).detail("Size", server_info.size());
	for (auto& [serverID, server] : server_info) {
		TraceEvent("ServerInfo", distributorId)
		    .detail("ServerInfoIndex", i++)
		    .detail("ServerID", serverID.toString())
		    .detail("ServerTeamOwned", server->getTeams().size())
		    .detail("MachineID", residenceOf(*this, *server).get().contents().toString())
		    .detail("StoreType", server->getStoreType().toString())
		    .detail("InDesiredDC", server->isInDesiredDC());
	}
	i = 0;
	for (auto& server : server_info) {
		const UID& serverID = server.first;
		const ServerStatus& status = server_status.get(serverID);
		TraceEvent("ServerStatus", distributorId)
		    .detail("ServerInfoIndex", i++)
		    .detail("ServerID", serverID)
		    .detail("Healthy", !status.isUnhealthy())
		    .detail("StatusString", status.toString())
		    .detail("MachineIsValid", residenceOf(*this, *server.second).present())
		    .detail("MachineTeamSize", machineTeamsNear(*this, *server.second));
	}
}

bool DDTeamCollection::isMachineHealthy(Reference<TCMachineInfo> const& machine) const {
	return machine.isValid() && CrustaceanTenancy(this).isHealthy(machine->machineID);
}

bool DDTeamCollection::teamContainsFailedServer(Reference<TCTeamInfo> team) const {
	auto ssis = team->getLastKnownServerInterfaces();
	for (const auto& ssi : ssis) {
		AddressExclusion addr(ssi.address().ip, ssi.address().port);
		AddressExclusion ipaddr(ssi.address().ip);
		if (excludedServers.get(addr) == DDTeamCollection::Status::FAILED ||
		    excludedServers.get(ipaddr) == DDTeamCollection::Status::FAILED) {
			return true;
		}
		if (ssi.secondaryAddress().present()) {
			AddressExclusion saddr(ssi.secondaryAddress().get().ip, ssi.secondaryAddress().get().port);
			AddressExclusion sipaddr(ssi.secondaryAddress().get().ip);
			if (excludedServers.get(saddr) == DDTeamCollection::Status::FAILED ||
			    excludedServers.get(sipaddr) == DDTeamCollection::Status::FAILED) {
				return true;
			}
		}
	}
	return false;
}

Future<Void> DDTeamCollection::logOnCompletion(Future<Void> signal) {
	return DDTeamCollectionImpl::logOnCompletion(this, signal);
}

Future<Void> DDTeamCollection::interruptableBuildTeams() {
	return DDTeamCollectionImpl::interruptableBuildTeams(this);
}

Future<Void> DDTeamCollection::checkBuildTeams() {
	return DDTeamCollectionImpl::checkBuildTeams(this);
}

Future<Void> DDTeamCollection::getTeam(GetTeamRequest req) {
	return DDTeamCollectionImpl::getTeam(this, req);
}

Future<Void> DDTeamCollection::init(Reference<InitialDataDistribution> initTeams,
                                    DDEnabledState const& ddEnabledState) {
	return DDTeamCollectionImpl::init(this, initTeams, &ddEnabledState);
}

Future<Void> DDTeamCollection::teamTracker(Reference<TCTeamInfo> team,
                                           IsBadTeam isBadTeam,
                                           IsRedundantTeam isRedundantTeam) {
	return DDTeamCollectionImpl::teamTracker(this, team, isBadTeam, isRedundantTeam);
}

Future<Void> DDTeamCollection::storageServerTracker(TCServerInfo* server,
                                                    Promise<Void> errorOut,
                                                    Version addedVersion,
                                                    DDEnabledState const& ddEnabledState,
                                                    bool isTss) {
	return DDTeamCollectionImpl::storageServerTracker(this, server, errorOut, addedVersion, &ddEnabledState, isTss);
}

Future<Void> DDTeamCollection::removeWrongStoreType() {
	return DDTeamCollectionImpl::removeWrongStoreType(this);
}

Future<Void> DDTeamCollection::waitUntilHealthy(double extraDelay, WaitWiggle waitWiggle) const {
	return DDTeamCollectionImpl::waitUntilHealthy(this, extraDelay, waitWiggle);
}

bool DDTeamCollection::isCorrectDC(TCServerInfo const& server) const {
	return (includedDCs.empty() ||
	        std::find(includedDCs.begin(), includedDCs.end(), server.getLastKnownInterface().locality.dcId()) !=
	            includedDCs.end());
}

Future<Void> DDTeamCollection::removeBadTeams() {
	return DDTeamCollectionImpl::removeBadTeams(this);
}

bool DDTeamCollection::allServersHaveMinAvailableSpace(double minAvailableSpaceRatio) const {
	const auto room = crustacean_upkeep_room(this, minAvailableSpaceRatio);
	const UID server(room.server.high, room.server.low);
	if (room.found == CrustaceanFound::Unmeasured) {
		TraceEvent(SevDebug, "AllServersHaveMinAvailableSpaceNoMetrics").detail("Server", server);
	} else if (room.found == CrustaceanFound::Lacking) {
		TraceEvent(SevDebug, "AllServersHaveMinAvailableSpaceNotTrue").detail("Server", server);
	}
	return room.found == CrustaceanFound::Idle;
}

double DDTeamCollection::loadBytesBalanceRatio(int64_t smallLoadThreshold) const {
	const auto [found, server, loads] = crustacean_upkeep_balance(this, smallLoadThreshold, 0);
	if (found == CrustaceanFound::Unmeasured) {
		TraceEvent(SevDebug, "LoadBytesBalanceRatioNoMetrics").detail("Server", UID(server.high, server.low));
	} else {
		TraceEvent(SevDebug, "LoadBytesBalanceRatioMetrics")
		    .detail("TotalLoad", loads.total)
		    .detail("MinLoadBytes", loads.least)
		    .detail("SmallLoadThreshold", smallLoadThreshold)
		    .detail("Count", loads.servers);
	}
	CODE_PROBE(found == CrustaceanFound::Idle, "The cluster load is small enough to ignore load bytes balance.");
	const double measured = found == CrustaceanFound::Idle ? 1 : loads.least / loads.average;
	return found == CrustaceanFound::Unmeasured ? 0 : measured;
}

int DDTeamCollection::numSSToBeLoadBytesBalanced(int64_t smallLoadThreshold) const {
	const auto [found, server, loads] = crustacean_upkeep_balance(
	    this, smallLoadThreshold, SERVER_KNOBS->PERPETUAL_WIGGLE_MIN_BYTES_BALANCE_RATIO);
	int light = INT_MAX;
	if (found == CrustaceanFound::Unmeasured) {
		TraceEvent(SevDebug, "NumSSToBeLoadBytesBalancedNoMetrics").detail("Server", UID(server.high, server.low));
	} else if (found == CrustaceanFound::Loaded) {
		light = loads.light;
		TraceEvent(SevDebug, "NumSSToBeLoadBytesBalancedMetrics")
		    .detail("NumSSToBeLoadBytesBalanced", light)
		    .detail("TotalLoad", loads.total)
		    .detail("AvgLoad", loads.average)
		    .detail("SmallLoadThreshold", smallLoadThreshold)
		    .detail("Count", loads.servers);
	} else if (loads.servers > 0) {
		light = 0;
	}
	return light;
}

Future<Void> DDTeamCollection::machineTeamRemover() {
	return DDTeamCollectionImpl::machineTeamRemover(this);
}

Future<Void> DDTeamCollection::serverTeamRemover() {
	return DDTeamCollectionImpl::serverTeamRemover(this);
}

Future<Void> DDTeamCollection::fixUnderReplicationLoop() {
	return DDTeamCollectionImpl::fixUnderReplicationLoop(this);
}

Future<Void> DDTeamCollection::trackExcludedServers() {
	ASSERT(!db->isMocked());
	return DDTeamCollectionImpl::trackExcludedServers(this);
}

Future<Void> DDTeamCollection::perpetualStorageWiggleIterator(AsyncVar<bool>& stopSignal,
                                                              FutureStream<Void> finishStorageWiggleSignal) {
	return DDTeamCollectionImpl::perpetualStorageWiggleIterator(this, &stopSignal, finishStorageWiggleSignal);
}

Future<Void> DDTeamCollection::perpetualStorageWiggler(AsyncVar<bool>& stopSignal,
                                                       PromiseStream<Void> finishStorageWiggleSignal) {
	return DDTeamCollectionImpl::perpetualStorageWiggler(this, &stopSignal, finishStorageWiggleSignal);
}

Future<Void> DDTeamCollection::monitorPerpetualStorageWiggle() {
	ASSERT(!db->isMocked());
	return DDTeamCollectionImpl::monitorPerpetualStorageWiggle(this);
}

Future<Void> DDTeamCollection::waitServerListChange(FutureStream<Void> serverRemoved,
                                                    DDEnabledState const& ddEnabledState) {
	return DDTeamCollectionImpl::waitServerListChange(this, serverRemoved, &ddEnabledState);
}

Future<Void> DDTeamCollection::waitHealthyZoneChange() {
	ASSERT(!db->isMocked());
	return DDTeamCollectionImpl::waitHealthyZoneChange(this);
}

Future<Void> DDTeamCollection::monitorStorageServerRecruitment() {
	return DDTeamCollectionImpl::monitorStorageServerRecruitment(this);
}

Future<Void> DDTeamCollection::storageRecruiter(
    Reference<IAsyncListener<RequestStream<RecruitStorageRequest>>> recruitStorage,
    DDEnabledState const& ddEnabledState) {
	return DDTeamCollectionImpl::storageRecruiter(this, recruitStorage, &ddEnabledState);
}

Future<Void> DDTeamCollection::updateReplicasKey(Optional<Key> dcId) {
	return DDTeamCollectionImpl::updateReplicasKey(this, dcId);
}

Future<Void> DDTeamCollection::serverGetTeamRequests(TeamCollectionInterface tci) {
	return DDTeamCollectionImpl::serverGetTeamRequests(this, tci);
}

Future<Void> DDTeamCollection::monitorHealthyTeams() {
	return DDTeamCollectionImpl::monitorHealthyTeams(this);
}

Future<UID> DDTeamCollection::getNextWigglingServerID() {
	std::vector<std::pair<Optional<Value>, Optional<Value>>> localityKeyValues;
	if (configuration.perpetualStorageWiggleLocality != "0") {
		localityKeyValues = ParsePerpetualStorageWiggleLocality(configuration.perpetualStorageWiggleLocality);
	}
	return DDTeamCollectionImpl::getNextWigglingServerID(storageWiggler, localityKeyValues, this);
}

void DDTeamCollection::resetLocalitySet() {
	crustacean_roster_redraw(this);
}

bool DDTeamCollection::satisfiesPolicy(const std::vector<Reference<TCServerInfo>>& team, int amount) const {
	std::vector<CrustaceanServer> servers;
	for (int i = 0; i < (amount == -1 ? team.size() : amount); i++) {
		servers.push_back(crustaceanServer(team[i]->getId()));
	}
	return crustacean_roster_satisfies(this, CrustaceanPlan(configuration), { servers.data(), servers.size() });
}

DDTeamCollection::DDTeamCollection(DDTeamCollectionInitParams const& params)
  : db(params.db), doBuildTeams(true), lastBuildTeamsFailed(false), teamBuilder(Void()), lock(params.lock),
    output(params.output), unhealthyServers(0), storageWiggler(makeReference<StorageWiggler>(this)),
    processingWiggle(params.processingWiggle), shardsAffectedByTeamFailure(params.shardsAffectedByTeamFailure),
    initialFailureReactionDelay(
        delayed(params.readyToStart, SERVER_KNOBS->INITIAL_FAILURE_REACTION_DELAY, TaskPriority::DataDistribution)),
    initializationDoneActor(logOnCompletion(params.readyToStart && initialFailureReactionDelay)), recruitingStream(0),
    restartRecruiting(SERVER_KNOBS->DEBOUNCE_RECRUITING_DELAY), healthyTeamCount(0),
    zeroHealthyTeams(params.zeroHealthyTeams), optimalTeamCount(0), zeroOptimalTeams(true), isTssRecruiting(false),
    includedDCs(params.includedDCs), otherTrackedDCs(params.otherTrackedDCs),
    processingUnhealthy(params.processingUnhealthy), getAverageShardBytes(params.getAverageShardBytes),
    triggerStorageQueueRebalance(params.triggerStorageQueueRebalance), readyToStart(params.readyToStart),
    checkTeamDelay(delay(SERVER_KNOBS->CHECK_TEAM_DELAY, TaskPriority::DataDistribution)), badTeamRemover(Void()),
    checkInvalidLocalities(Void()), wrongStoreTypeRemover(Void()), clearHealthyZoneFuture(true),
    lowestUtilizationTeam(0), highestUtilizationTeam(0), getShardMetrics(params.getShardMetrics),
    getUnhealthyRelocationCount(params.getUnhealthyRelocationCount), removeFailedServer(params.removeFailedServer),
    ddTrackerStartingEventHolder(makeReference<EventCacheHolder>("DDTrackerStarting")),
    teamCollectionInfoEventHolder(makeReference<EventCacheHolder>("TeamCollectionInfo")),
    storageServerRecruitmentEventHolder(
        makeReference<EventCacheHolder>("StorageServerRecruitment_" + params.distributorId.toString())),
    primary(params.primary), distributorId(params.distributorId), underReplication(false),
    configuration(params.configuration), storageServerSet(new LocalityMap<UID>()) {
	crustacean_roster_open(this);

	if (!primary || configuration.usableRegions == 1) {
		TraceEvent("DDTrackerStarting", distributorId)
		    .detail("State", "Inactive")
		    .trackLatest(ddTrackerStartingEventHolder->trackingKey);
	}
	teamPivots = { .lastPivotValuesUpdate = 0,
		           .pivotAvailableSpaceRatio = SERVER_KNOBS->MIN_AVAILABLE_SPACE_RATIO,
		           .pivotCPU = SERVER_KNOBS->MAX_DEST_CPU_PERCENT,
		           .minTeamAvgCPU = std::numeric_limits<double>::max() };
}

DDTeamCollection::~DDTeamCollection() {
	TraceEvent("DDTeamCollectionDestructed", distributorId).detail("Primary", primary);
	shutdown.send(Void());
	teamBuilder.cancel();
	for (int i = 0; i < teamCollections.size(); i++) {
		if (teamCollections[i] != nullptr && teamCollections[i] != this) {
			for (int j = 0; j < teamCollections[i]->teamCollections.size(); ++j) {
				if (teamCollections[i]->teamCollections[j] == this) {
					teamCollections[i]->teamCollections[j] = nullptr;
				}
			}
		}
	}
	for (auto& team : teams) {
		team->tracker.cancel();
	}
	for (auto& badTeam : badTeams) {
		badTeam->tracker.cancel();
	}

	for (auto& largeTeam : largeTeams) {
		largeTeam->tracker.cancel();
	}
	for (auto& [_, info] : server_and_tss_info) {
		info->cancel();
	}

	storageWiggler->teamCollection = nullptr;
	for (const auto& [_, info] : server_info) {
		CrustaceanLingeringInterfaces::keep(info->getLastKnownInterface());
	}
	crustacean_roster_close(this);
}

void DDTeamCollection::addLaggingStorageServer(Key zoneId) {
	disableFailingLaggingServers.set(
	    crustacean_roster_fall_behind(this, toCrustacean(zoneId), configuration.storageTeamSize) ==
	    CrustaceanTeamAnswer::Yes);
}

void DDTeamCollection::removeLaggingStorageServer(Key zoneId) {
	disableFailingLaggingServers.set(
	    crustacean_roster_catch_up(this, toCrustacean(zoneId), configuration.storageTeamSize) ==
	    CrustaceanTeamAnswer::Yes);
}

bool DDTeamCollection::isWigglePausedServer(const UID& server) const {
	return pauseWiggle && pauseWiggle->get() && wigglingId == server;
}

std::vector<UID> DDTeamCollection::getRandomHealthyTeam(const UID& excludeServer) {
	std::vector<UID> members;
	crustacean_roster_random_team_without(this, crustaceanServer(excludeServer), &members, crustaceanCollect);
	return members;
}

int64_t DDTeamCollection::getDebugTotalDataInFlight() const {
	int64_t total = 0;
	for (const auto& [_, server] : server_info) {
		total += server->getDataInFlightToServer();
	}
	return total;
}

bool DDTeamCollection::isValidLocality(Reference<IReplicationPolicy> storagePolicy,
                                       const LocalityData& locality) const {
	if (!SERVER_KNOBS->DD_VALIDATE_LOCALITY) {
		return true;
	}

	std::set<std::string> replicationPolicyKeys = storagePolicy->attributeKeys();
	for (auto& policy : replicationPolicyKeys) {
		if (!locality.isPresent(policy)) {
			return false;
		}
	}

	return true;
}

void DDTeamCollection::evaluateTeamQuality() const {
	ASSERT_EQ(allServers.size(), server_info.size());
	const bool lenient = !SERVER_KNOBS->DD_VALIDATE_SERVER_TEAM_COUNT_AFTER_BUILD_TEAM || lastBuildTeamsFailed;
	crustacean_roster_report_quality(this, CrustaceanPlan(configuration), crustaceanServer(distributorId), lenient);
}

void DDTeamCollection::cleanupLargeTeams() {
	crustacean_steering_dismiss_abandoned(DDTeamCollectionImpl::rampart(this));
}

int DDTeamCollection::maxLargeTeamSize() const {
	std::vector<Reference<TCServerInfo>> healthy;
	for (auto& [serverID, server] : server_info) {
		if (!server_status.get(serverID).isUnhealthy()) {
			healthy.push_back(server);
		}
	}

	if (!satisfiesPolicy(healthy)) {
		return -1;
	}
	return healthy.size();
}

Reference<TCTeamInfo> DDTeamCollection::buildLargeTeam(int teamSize) {
	cleanupLargeTeams();
	std::vector<std::vector<CrustaceanServer>> servers;
	std::vector<CrustaceanLargeTeam> known;
	for (const auto& team : largeTeams) {
		servers.push_back(crustaceanServers(team->getServerIDs()));
		const int shards = shardsAffectedByTeamFailure->getNumberOfShards(
		    ShardsAffectedByTeamFailure::Team(team->getServerIDs(), primary));
		known.push_back({ { servers.back().data(), servers.back().size() }, size_t(shards), !team->isHealthy() });
	}
	std::vector<UID> members;
	const auto gathered =
	    crustacean_roster_gather(this,
	                             CrustaceanPlan(configuration),
	                             { size_t(teamSize), size_t(std::max(0, SERVER_KNOBS->DD_MAX_SHARDS_ON_LARGE_TEAMS)) },
	                             { known.data(), known.size() },
	                             &members,
	                             crustaceanCollect);
	const auto existing = std::find_if(
	    largeTeams.begin(), largeTeams.end(), [&members](const auto& team) { return team->getServerIDs() == members; });
	Reference<TCTeamInfo> large;
	if (gathered.outcome == CrustaceanHarvest::Crowded) {
		TraceEvent(SevWarnAlways, "TooManyShardsOnLargeTeams", distributorId)
		    .suppressFor(1.0)
		    .detail("TeamCount", largeTeams.size())
		    .detail("ShardCount", gathered.count);
	} else if (gathered.outcome == CrustaceanHarvest::TooFew) {
		TraceEvent(SevWarnAlways, "TooFewServersForLargeTeam", distributorId)
		    .suppressFor(1.0)
		    .detail("TeamSize", gathered.count)
		    .detail("Desired", teamSize)
		    .detail("SatisfiesPolicy", bool(gathered.satisfied));
	} else if (existing != largeTeams.end()) {
		large = *existing;
	} else {
		std::vector<Reference<TCServerInfo>> enlisted;
		for (const auto& id : members) {
			enlisted.push_back(server_info[id]);
		}
		large = makeReference<TCTeamInfo>(enlisted, Optional<Reference<TCTenantInfo>>());
		large->tracker = teamTracker(large, IsBadTeam::False, IsRedundantTeam::False);
		largeTeams.push_back(large);
	}
	return large;
}

void DDTeamCollection::addTeam(const std::vector<Reference<TCServerInfo>>& servers,
                               IsInitialTeam isInitial,
                               IsRedundantTeam isRedundant) {
	const auto team = makeReference<TCTeamInfo>(servers, Optional<Reference<TCTenantInfo>>());
	const auto rank = crustacean_team_rank({ isRedundant ? CrustaceanDuty::Redundant : CrustaceanDuty::Serving,
	                                         crustaceanAnswer(!isRedundant && satisfiesPolicy(team->getServers())),
	                                         crustaceanAnswer(ddLargeTeamEnabled()),
	                                         size_t(team->size()),
	                                         size_t(configuration.storageTeamSize) });
	team->tracker = teamTracker(team, IsBadTeam{ rank == CrustaceanTeamRank::Bad }, isRedundant);
	switch (rank) {
	case CrustaceanTeamRank::Bad:
		badTeams.push_back(team);
		break;
	case CrustaceanTeamRank::Large:
		largeTeams.push_back(team);
		break;
	case CrustaceanTeamRank::Usual:
		teams.push_back(team);
		DDTeamCollectionImpl::houseTeam(this, team, isInitial);
	}
}

Reference<TCMachineTeamInfo> DDTeamCollection::addMachineTeam(std::vector<Reference<TCMachineInfo>> machines) {
	auto machineTeamInfo = makeReference<TCMachineTeamInfo>(machines);
	machineTeams.push_back(machineTeamInfo);

	std::vector<CrustaceanKey> members;
	for (const auto& machine : machines) {
		members.push_back(toCrustacean(machine->machineID));
	}
	crustacean_roster_raise_machine_team(this, machineTeamInfo.getPtr(), { members.data(), members.size() });

	return machineTeamInfo;
}

Reference<TCMachineTeamInfo> DDTeamCollection::addMachineTeam(std::vector<Standalone<StringRef>>::iterator begin,
                                                              std::vector<Standalone<StringRef>>::iterator end) {
	std::vector<Reference<TCMachineInfo>> machines;

	for (auto i = begin; i != end; ++i) {
		if (machine_info.find(*i) != machine_info.end()) {
			machines.push_back(machine_info[*i]);
		} else {
			TraceEvent(SevWarn, "AddMachineTeamError").detail("MachineIDNotExist", i->contents().toString());
		}
	}

	return addMachineTeam(machines);
}

int DDTeamCollection::constructMachinesFromServers() {
	int totalServerIndex = 0;
	for (auto& [serverID, server] : server_info) {
		if (!server_status.get(serverID).isUnhealthy()) {
			checkAndCreateMachine(server);
			totalServerIndex++;
		}
	}

	return totalServerIndex;
}

void DDTeamCollection::traceConfigInfo() const {
	TraceEvent("DDConfig", distributorId)
	    .detail("StorageTeamSize", configuration.storageTeamSize)
	    .detail("DesiredTeamsPerServer", SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER)
	    .detail("MaxTeamsPerServer", SERVER_KNOBS->MAX_TEAMS_PER_SERVER)
	    .detail("StoreType", configuration.storageServerStoreType);
}

void DDTeamCollection::traceServerTeamInfo() const {
	int i = 0;

	TraceEvent("ServerTeamInfo", distributorId).detail("Size", teams.size());
	for (auto& team : teams) {
		TraceEvent("ServerTeamInfo", distributorId)
		    .detail("TeamIndex", i++)
		    .detail("Healthy", team->isHealthy())
		    .detail("TeamSize", team->size())
		    .detail("MemberIDs", team->getServerIDsStr())
		    .detail("TeamID", team->getTeamID());
	}
}

void DDTeamCollection::traceMachineInfo() const {
	int i = 0;

	TraceEvent("MachineInfo").detail("Size", machine_info.size());
	for (auto& [machineName, info] : machine_info) {
		const auto machineInfo = snapshotOf(*this, *info);
		TraceEvent("MachineInfo", distributorId)
		    .detail("MachineInfoIndex", i++)
		    .detail("Healthy", isMachineHealthy(machineInfo))
		    .detail("MachineID", machineName.contents().toString())
		    .detail("MachineTeamOwned", machineInfo->machineTeams.size())
		    .detail("ServerNumOnMachine", machineInfo->serversOnMachine.size())
		    .detail("ServersID", machineInfo->getServersIDStr());
	}
}

void DDTeamCollection::traceMachineTeamInfo() const {
	int i = 0;

	TraceEvent("MachineTeamInfo", distributorId).detail("Size", machineTeams.size());
	for (auto& team : machineTeams) {
		TraceEvent("MachineTeamInfo", distributorId)
		    .detail("TeamIndex", i++)
		    .detail("MachineIDs", team->getMachineIDsStr())
		    .detail("ServerTeams", lodgerCount(*this, *team));
	}
}

void DDTeamCollection::traceLocalityArrayIndexName() const {
	TraceEvent("LocalityRecordKeyName").detail("Size", machineLocalityMap._keymap->_lookuparray.size());
	for (int i = 0; i < machineLocalityMap._keymap->_lookuparray.size(); ++i) {
		TraceEvent("LocalityRecordKeyIndexName")
		    .detail("KeyIndex", i)
		    .detail("KeyName", machineLocalityMap._keymap->_lookuparray[i]);
	}
}

void DDTeamCollection::traceMachineLocalityMap() const {
	int i = 0;

	TraceEvent("MachineLocalityMap", distributorId).detail("Size", machineLocalityMap.size());
	for (auto& uid : machineLocalityMap.getObjects()) {
		Reference<LocalityRecord> record = machineLocalityMap.getRecord(i);
		if (record.isValid()) {
			TraceEvent("MachineLocalityMap", distributorId)
			    .detail("LocalityIndex", i++)
			    .detail("UID", uid->toString())
			    .detail("LocalityRecord", record->toString());
		} else {
			TraceEvent("MachineLocalityMap")
			    .detail("LocalityIndex", i++)
			    .detail("UID", uid->toString())
			    .detail("LocalityRecord", "[NotFound]");
		}
	}
}

void DDTeamCollection::traceAllInfo(bool shouldPrint) const {

	if (!shouldPrint)
		return;
	for (int i = 0; i < teamCollections.size(); ++i) {
		if (teamCollections[i] != nullptr) {
			TraceEvent("TraceAllInfo", distributorId)
			    .detail("TeamCollectionIndex", i)
			    .detail("Primary", teamCollections[i]->primary);
		}
	}
	TraceEvent("TraceAllInfo", distributorId).detail("Primary", primary);
	traceConfigInfo();
	traceServerInfo();
	traceServerTeamInfo();
	traceMachineInfo();
	traceMachineTeamInfo();
	traceLocalityArrayIndexName();
	traceMachineLocalityMap();
}

void DDTeamCollection::rebuildMachineLocalityMap() {
	machineLocalityMap.clear();
	for (auto& [_, machine] : machine_info) {
		const auto residents = residentsOf(*this, *machine);
		if (residents.empty()) {
			TraceEvent(SevWarn, "RebuildMachineLocalityMapError")
			    .detail("Machine", machine->machineID.toString())
			    .detail("NumServersOnMachine", 0);
			continue;
		}
		if (!isMachineHealthy(machine)) {
			continue;
		}
		Reference<TCServerInfo> representativeServer = residents[0];
		auto& locality = representativeServer->getLastKnownInterface().locality;
		if (!isValidLocality(configuration.storagePolicy, locality)) {
			TraceEvent(SevWarn, "RebuildMachineLocalityMapError")
			    .detail("Machine", machine->machineID.toString())
			    .detail("InvalidLocality", locality.toString());
			continue;
		}
		const LocalityEntry& localityEntry = machineLocalityMap.add(locality, &representativeServer->getId());
		machine->localityEntry = localityEntry;
	}
}

int DDTeamCollection::addBestMachineTeams(int machineTeamsToBuild) {
	return crustacean_roster_raise_machine_teams(
	    this, CrustaceanPlan(configuration), DDTeamCollectionImpl::crustaceanYard(this), machineTeamsToBuild);
}

bool DDTeamCollection::isOnSameMachineTeam(TCTeamInfo const& team) const {
	return CrustaceanTenancy(this).isHoused(team);
}

bool DDTeamCollection::sanityCheckTeams() const {
	for (auto& team : teams) {
		if (isOnSameMachineTeam(*team) == false) {
			return false;
		}
	}

	return true;
}

int DDTeamCollection::calculateHealthyServerCount() const {
	return crustacean_roster_census(this).healthyServers;
}

int DDTeamCollection::calculateHealthyMachineCount() const {
	return crustacean_roster_census(this).healthyMachines;
}

std::pair<int64_t, int64_t> DDTeamCollection::calculateMinMaxServerTeamsOnServer() const {
	const auto spread = crustacean_roster_census(this).teamsOnServer;
	return std::make_pair(spread.least, spread.most);
}

std::pair<int64_t, int64_t> DDTeamCollection::calculateMinMaxMachineTeamsOnMachine() const {
	const auto spread = crustacean_roster_census(this).machineTeamsOnMachine;
	return std::make_pair(spread.least, spread.most);
}

int DDTeamCollection::getHealthyMachineTeamCount() const {
	return crustacean_roster_healthy_machine_teams(this, CrustaceanPlan(configuration));
}

bool DDTeamCollection::notEnoughTeamsForAServer() const {
	return crustacean_roster_lacks_teams(this, CrustaceanPlan(configuration));
}

int DDTeamCollection::addTeamsBestOf(int teamsToBuild, int desiredTeams, int maxTeams) {
	const auto built = crustacean_roster_raise_teams(this,
	                                                 CrustaceanPlan(configuration),
	                                                 DDTeamCollectionImpl::crustaceanYard(this),
	                                                 std::max(0, teamsToBuild));
	const int addedTeams = built.teams;
	const int desiredMachineTeams = built.desiredMachineTeams;
	const int maxMachineTeams = built.mostMachineTeams;
	const int totalHealthyMachineCount = built.healthyMachines;
	int healthyMachineTeamCount;
	healthyMachineTeamCount = getHealthyMachineTeamCount();

	auto [minTeamsOnServer, maxTeamsOnServer] = calculateMinMaxServerTeamsOnServer();
	auto [minMachineTeamsOnMachine, maxMachineTeamsOnMachine] = calculateMinMaxMachineTeamsOnMachine();

	TraceEvent("TeamCollectionInfo", distributorId)
	    .detail("Primary", primary)
	    .detail("AddedTeams", addedTeams)
	    .detail("TeamsToBuild", teamsToBuild)
	    .detail("CurrentServerTeams", teams.size())
	    .detail("DesiredTeams", desiredTeams)
	    .detail("MaxTeams", maxTeams)
	    .detail("StorageTeamSize", configuration.storageTeamSize)
	    .detail("CurrentMachineTeams", machineTeams.size())
	    .detail("CurrentHealthyMachineTeams", healthyMachineTeamCount)
	    .detail("DesiredMachineTeams", desiredMachineTeams)
	    .detail("MaxMachineTeams", maxMachineTeams)
	    .detail("TotalHealthyMachines", totalHealthyMachineCount)
	    .detail("MinTeamsOnServer", minTeamsOnServer)
	    .detail("MaxTeamsOnServer", maxTeamsOnServer)
	    .detail("MinMachineTeamsOnMachine", minMachineTeamsOnMachine)
	    .detail("MaxMachineTeamsOnMachine", maxMachineTeamsOnMachine)
	    .detail("DoBuildTeams", doBuildTeams)
	    .trackLatest(teamCollectionInfoEventHolder->trackingKey);

	return addedTeams;
}

void DDTeamCollection::traceTeamCollectionInfo() const {
	crustacean_assembly_report_teams(DDTeamCollectionImpl::workshop(const_cast<DDTeamCollection*>(this)));
}

bool DDTeamCollection::shouldHandleServer(const StorageServerInterface& newServer) const {
	return (includedDCs.empty() ||
	        std::find(includedDCs.begin(), includedDCs.end(), newServer.locality.dcId()) != includedDCs.end() ||
	        (otherTrackedDCs.present() &&
	         std::find(otherTrackedDCs.get().begin(), otherTrackedDCs.get().end(), newServer.locality.dcId()) ==
	             otherTrackedDCs.get().end()));
}

void DDTeamCollection::addServer(StorageServerInterface newServer,
                                 ProcessClass processClass,
                                 Promise<Void> errorOut,
                                 Version addedVersion,
                                 DDEnabledState const& ddEnabledState) {
	if (!shouldHandleServer(newServer)) {
		return;
	}

	if (!newServer.isTss()) {
		allServers.push_back(newServer.id());
	}

	TraceEvent(newServer.isTss() ? "AddedTSS" : "AddedStorageServer", distributorId)
	    .detail("ServerID", newServer.id())
	    .detail("ProcessID", newServer.locality.processId())
	    .detail("ProcessClass", processClass.toString())
	    .detail("WaitFailureToken", newServer.waitFailure.getEndpoint().token)
	    .detail("Address", newServer.waitFailure.getEndpoint().getPrimaryAddress());

	auto& r = server_and_tss_info[newServer.id()] = makeReference<TCServerInfo>(
	    newServer,
	    this,
	    processClass,
	    includedDCs.empty() ||
	        std::find(includedDCs.begin(), includedDCs.end(), newServer.locality.dcId()) != includedDCs.end(),
	    storageServerSet,
	    addedVersion);

	if (newServer.isTss()) {
		tss_info_by_pair[newServer.tssPairID.get()] = r;

		if (server_info.count(newServer.tssPairID.get())) {
			r->onTSSPairRemoved = server_info[newServer.tssPairID.get()]->onRemoved;
		}
	} else {
		server_info[newServer.id()] = r;
		checkAndCreateMachine(r);
	}

	r->setTracker(storageServerTracker(r.getPtr(), errorOut, addedVersion, ddEnabledState, newServer.isTss()));

	if (!newServer.isTss()) {
		if (tss_info_by_pair.count(newServer.id())) {
			tss_info_by_pair[newServer.id()]->onTSSPairRemoved = r->onRemoved;
			if (tss_info_by_pair[newServer.id()]->wakeUpTracker.canBeSet()) {
				auto p = tss_info_by_pair[newServer.id()]->wakeUpTracker;
				p.send(Void());
			}
		}

		doBuildTeams = true;
		restartTeamBuilder.trigger();
	}
}

bool DDTeamCollection::removeTeam(Reference<TCTeamInfo> team) {
	TraceEvent("RemovedServerTeam", distributorId).detail("Team", team->getDesc());
	const bool found = takeOut(teams, crustacean_roster_remove_team(this, team.getPtr()));
	team->tracker.cancel();
	team->setHealthy(false);
	if (g_network->isSimulated()) {
		traceTeamCollectionInfo();
	}
	return found;
}

Reference<TCMachineInfo> DDTeamCollection::checkAndCreateMachine(Reference<TCServerInfo> server) {
	ASSERT(server.isValid() && server_info.find(server->getId()) != server_info.end());
	auto const& locality = server->getLastKnownInterface().locality;
	Standalone<StringRef> machine_id = locality.zoneId().get();

	Reference<TCMachineInfo> machineInfo;
	if (machine_info.find(machine_id) == machine_info.end()) {
		CODE_PROBE(true, "First storage server in process on the machine");
		LocalityEntry localityEntry = machineLocalityMap.add(locality, &server->getId());
		machineInfo = makeReference<TCMachineInfo>(server, localityEntry);
		machine_info.insert(std::make_pair(machine_id, machineInfo));
	} else {
		machineInfo = machine_info.find(machine_id)->second;
	}
	ASSERT(machineInfo->machineID == machine_id);
	crustacean_roster_house(this, crustaceanServer(server->getId()));

	return machineInfo;
}

Reference<TCMachineTeamInfo> DDTeamCollection::checkAndCreateMachineTeam(Reference<TCTeamInfo> serverTeam) {
	auto machines = machinesOf(*this, *serverTeam);
	const auto known = findMachineTeam(machines);
	const auto machineTeam = known ? known : addMachineTeam(machines.begin(), machines.end());
	crustacean_roster_settle(this, serverTeam.getPtr(), machineTeam.getPtr());
	return machineTeam;
}

void DDTeamCollection::removeMachine(Reference<TCMachineInfo> removedMachineInfo) {
	std::vector<size_t> positions;
	crustacean_roster_remove_machine(this, toCrustacean(removedMachineInfo->machineID), &positions, collectPosition);
	for (const size_t position : positions) {
		takeOut(machineTeams, position);
	}
	machine_info.erase(removedMachineInfo->machineID);
	TraceEvent("MachineLocalityMapUpdate").detail("MachineUIDRemoved", removedMachineInfo->machineID.toString());
}

bool DDTeamCollection::removeMachineTeam(Reference<TCMachineTeamInfo> targetMT) {
	return takeOut(machineTeams, crustacean_roster_remove_machine_team(this, targetMT.getPtr()));
}

void DDTeamCollection::removeTSS(UID removedServer) {
	TraceEvent("RemovedTSS", distributorId).detail("ServerID", removedServer);
	Reference<TCServerInfo> removedServerInfo = server_and_tss_info[removedServer];

	tss_info_by_pair.erase(removedServerInfo->getLastKnownInterface().tssPairID.get());
	server_and_tss_info.erase(removedServer);

	server_status.clear(removedServer);
}

void DDTeamCollection::removeServer(UID removedServer) {
	TraceEvent("RemovedStorageServer", distributorId).detail("ServerID", removedServer);
	Reference<TCServerInfo> removedServerInfo = server_info[removedServer];
	storageWiggler->removeServer(removedServer);
	crustacean_roster_part(this, crustaceanServer(removedServer));
	int removedCount = 0;
	for (int64_t t = firstTeamWith(*this, removedServer, 0); t >= 0; t = firstTeamWith(*this, removedServer, t)) {
		TraceEvent("ServerTeamRemoved")
		    .detail("Primary", primary)
		    .detail("TeamServerIDs", teams[t]->getServerIDsStr())
		    .detail("TeamID", teams[t]->getTeamID());
		removeTeam(teams[t]);
		removedCount++;
	}

	if (removedCount == 0) {
		TraceEvent(SevInfo, "NoTeamsRemovedWhenServerRemoved")
		    .detail("Primary", primary)
		    .detail("Debug", "ThisShouldRarelyHappen_CheckInfoBelow");
	}

	for (int t = 0; t < badTeams.size(); t++) {
		if (std::count(badTeams[t]->getServerIDs().begin(), badTeams[t]->getServerIDs().end(), removedServer)) {
			badTeams[t]->tracker.cancel();
			badTeams[t--] = badTeams.back();
			badTeams.pop_back();
		}
	}

	for (int t = 0; t < largeTeams.size(); t++) {
		if (std::count(largeTeams[t]->getServerIDs().begin(), largeTeams[t]->getServerIDs().end(), removedServer)) {
			largeTeams[t]->tracker.cancel();
			largeTeams[t--] = largeTeams.back();
			largeTeams.pop_back();
		}
	}
	Reference<TCMachineInfo> removedMachineInfo = machineOf(*this, *removedServerInfo);
	crustacean_roster_leave(this, crustaceanServer(removedServer));
	if (residentsOf(*this, *removedMachineInfo).empty()) {
		removeMachine(removedMachineInfo);
	}

	if (server_info[removedServer]->wrongStoreTypeToRemove.get()) {
		if (wrongStoreTypeRemover.isReady()) {
			wrongStoreTypeRemover = removeWrongStoreType();
			addActor.send(wrongStoreTypeRemover);
		}
	}
	for (int s = 0; s < allServers.size(); s++) {
		if (allServers[s] == removedServer) {
			allServers[s--] = allServers.back();
			allServers.pop_back();
		}
	}
	server_info.erase(removedServer);
	crustacean_roster_remove_server(this, crustaceanServer(removedServer));
	machineLocalityMap.clear();
	server_and_tss_info.erase(removedServer);

	if (server_status.get(removedServer).initialized && server_status.get(removedServer).isUnhealthy()) {
		unhealthyServers--;
	}
	server_status.clear(removedServer);
	resetLocalitySet();

	doBuildTeams = true;
	restartTeamBuilder.trigger();

	TraceEvent("DataDistributionTeamCollectionUpdate", distributorId)
	    .detail("ServerTeams", teams.size())
	    .detail("BadServerTeams", badTeams.size())
	    .detail("Servers", allServers.size())
	    .detail("Machines", machine_info.size())
	    .detail("MachineTeams", machineTeams.size())
	    .detail("DesiredTeamsPerServer", SERVER_KNOBS->DESIRED_TEAMS_PER_SERVER);
}

Future<Void> DDTeamCollection::excludeStorageServersForWiggle(const UID& id) {
	Future<Void> moveFuture = Void();
	if (this->server_info.count(id) != 0) {
		auto& info = server_info.at(id);
		AddressExclusion addr(info->getLastKnownInterface().address().ip, info->getLastKnownInterface().address().port);
		bool abnormal =
		    this->excludedServers.count(addr) && this->excludedServers.get(addr) != DDTeamCollection::Status::NONE;

		if (info->getLastKnownInterface().secondaryAddress().present()) {
			AddressExclusion addr2(info->getLastKnownInterface().secondaryAddress().get().ip,
			                       info->getLastKnownInterface().secondaryAddress().get().port);
			abnormal |= this->excludedServers.count(addr2) &&
			            this->excludedServers.get(addr2) != DDTeamCollection::Status::NONE;
		}

		if (!abnormal) {
			this->wiggleAddresses.push_back(addr);
			this->excludedServers.set(addr, DDTeamCollection::Status::WIGGLING);
			moveFuture = info->onRemoved;
			this->restartRecruiting.trigger();
		}
	}
	return moveFuture;
}

void DDTeamCollection::includeStorageServersForWiggle() {
	bool included = false;
	for (auto& address : this->wiggleAddresses) {
		if (!this->excludedServers.count(address) ||
		    this->excludedServers.get(address) != DDTeamCollection::Status::WIGGLING) {
			continue;
		}
		included = true;
		this->excludedServers.set(address, DDTeamCollection::Status::NONE);
	}
	this->wiggleAddresses.clear();
	if (included) {
		this->restartRecruiting.trigger();
	}
}

int DDTeamCollection::numExistingSSOnAddr(const AddressExclusion& addr) const {
	int numExistingSS = 0;
	for (auto& server : server_and_tss_info) {
		const NetworkAddress& netAddr = server.second->getLastKnownInterface().stableAddress();
		AddressExclusion usedAddr(netAddr.ip, netAddr.port);
		if (usedAddr == addr) {
			++numExistingSS;
		}
	}

	return numExistingSS;
}

bool DDTeamCollection::exclusionSafetyCheck(std::vector<UID>& excludeServerIDs) {
	std::sort(excludeServerIDs.begin(), excludeServerIDs.end());
	const auto excluded = crustaceanServers(excludeServerIDs);
	const int64_t exposed = crustacean_upkeep_first_exposed(
	    this, { excluded.data(), excluded.size() }, std::max(0, SERVER_KNOBS->DD_EXCLUDE_MIN_REPLICAS));
	const size_t inspected = exposed < 0 ? teams.size() : exposed + 1;
	for (size_t i = 0; i < inspected; i++) {
		TraceEvent(SevDebug, "DDExclusionSafetyCheck", distributorId)
		    .detail("Excluding", describe(excludeServerIDs))
		    .detail("Existing", teams[i]->getDesc());
	}
	return exposed < 0;
}

std::pair<StorageWiggler::State, double> DDTeamCollection::getStorageWigglerState() const {
	if (storageWiggler) {
		return { storageWiggler->getWiggleState(), storageWiggler->lastStateChangeTs };
	}
	return { StorageWiggler::INVALID, 0.0 };
}

Future<Void> DDTeamCollection::run(Reference<DDTeamCollection> teamCollection,
                                   Reference<InitialDataDistribution> initData,
                                   TeamCollectionInterface tci,
                                   Reference<IAsyncListener<RequestStream<RecruitStorageRequest>>> recruitStorage,
                                   DDEnabledState const& ddEnabledState) {
	return DDTeamCollectionImpl::run(teamCollection, initData, tci, recruitStorage, &ddEnabledState);
}

Future<Void> DDTeamCollection::printSnapshotTeamsInfo(Reference<DDTeamCollection> self) {
	return DDTeamCollectionImpl::printSnapshotTeamsInfo(self);
}
