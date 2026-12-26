#pragma once
#include "CrustaceanGuard.h"
#include "fdbserver/DDTxnProcessor.h"

enum class CrustaceanSteeringPlacement : int32_t { Unsuspected, Misplaced, Corrected };
enum class CrustaceanSteeringResidence : int32_t { Foreign, Sound, Unplaced };
enum class CrustaceanSteeringWatch : int32_t {
	Requests,
	DiscardedTeams,
	SpareMachineTeams,
	SpareServerTeams,
	Replication,
	WrongStores,
	ReplicaCount,
	Recruiter,
	Recruitment,
	ServerList,
	HealthyTeams,
	Exclusions,
	Maintenance,
	Wiggle
};
struct CrustaceanSteeringExposure {
	CrustaceanTeamAnswer moving;
	int32_t replicas, wanted;
};
struct CrustaceanSteeringFreight {
	int64_t bytes, unhealthyServers;
	size_t servers, standingServers, teams;
	int32_t teamSize;
	CrustaceanTeamAnswer lacksOptimalTeams;
};
struct CrustaceanSteeringRank {
	int32_t priority, teams;
};
struct CrustaceanSteeringInspector {
	void* context;
	CrustaceanServer distributor;
	double delay;
	void (*release)(void*);
	CrustaceanOperation* (*survey)(void*);
	size_t (*workers)(void*);
	void (*address)(void*, size_t, CrustaceanCollector<CrustaceanKey>);
	CrustaceanSteeringPlacement (*placement)(void*, size_t);
	void (*pardon)(void*, size_t);
	size_t (*suspects)(void*);
	void (*suspect)(void*, size_t, CrustaceanCollector<CrustaceanKey>);
	void (*forget)(void*, size_t);
	void (*recruitAgain)(void*);
};
struct CrustaceanSteeringRampart {
	void* context;
	CrustaceanServer distributor;
	double delay;
	int32_t mostChecked;
	void (*release)(void*);
	size_t (*largeTeams)(void*);
	CrustaceanTeamAnswer (*isAbandoned)(void*, size_t);
	void (*dismiss)(void*, size_t);
	int32_t (*largestTeam)(void*);
	size_t (*expose)(void*, size_t);
	CrustaceanSteeringExposure (*exposure)(void*, size_t);
	void (*relocate)(void*, size_t);
	void (*cover)(void*, size_t);
};
struct CrustaceanSteeringSettlement {
	void* context;
	CrustaceanServer distributor;
	void (*release)(void*);
	size_t (*servers)(void*);
	CrustaceanSteeringResidence (*residence)(void*, size_t);
	CrustaceanServer (*server)(void*, size_t);
	void (*locality)(void*, size_t, CrustaceanCollector<CrustaceanKey>);
	void (*suspect)(void*, size_t);
	CrustaceanTeamAnswer (*isInspected)(void*);
	void (*inspect)(void*);
	void (*admit)(void*, size_t);
	size_t (*teams)(void*);
	void (*addTeam)(void*, size_t);
};
struct CrustaceanSteeringHelm {
	void* context;
	CrustaceanServer distributor;
	CrustaceanTeamAnswer primary;
	double logInterval;
	void (*release)(void*);
	CrustaceanOperation* (*settled)(void*);
	void (*forgetOrigin)(void*);
	CrustaceanOperation* (*failure)(void*);
	CrustaceanOperation* (*trackingFailure)(void*);
	CrustaceanOperation* (*ready)(void*);
	CrustaceanTeamAnswer (*isDue)(void*, CrustaceanSteeringWatch);
	void (*begin)(void*, CrustaceanSteeringWatch);
	void (*reportTeams)(void*);
	CrustaceanOperation* (*removedServer)(void*);
	void (*removeServer)(void*);
	CrustaceanOperation* (*removedTwin)(void*);
	void (*removeTwin)(void*);
	void (*announceRemoval)(void*);
	void (*recruitAgain)(void*);
	CrustaceanOperation* (*healthChanged)(void*);
	CrustaceanTeamAnswer (*lacksHealthyTeams)(void*);
	CrustaceanSteeringFreight (*freight)(void*);
	void (*ranks)(void*, CrustaceanCollector<CrustaceanSteeringRank>);
};

extern "C" {
uint64_t crustacean_steering_inspect_localities(CrustaceanSteeringInspector, CrustaceanCompletion);
uint64_t crustacean_steering_mend_replication(CrustaceanSteeringRampart, CrustaceanCompletion);
uint64_t crustacean_steering_settle(CrustaceanSteeringSettlement, CrustaceanCompletion);
uint64_t crustacean_steering_steer(CrustaceanSteeringHelm, CrustaceanCompletion);
void crustacean_steering_dismiss_abandoned(CrustaceanSteeringRampart);
}

struct CrustaceanSteeringInspectorContext {
	DDTeamCollection* collection;
	Future<std::vector<ProcessData>> workers;

	AddressExclusion address(size_t worker) const {
		const auto& address = workers.get()[worker].address;
		return AddressExclusion(address.ip, address.port);
	}
};
struct CrustaceanSteeringExposed {
	KeyRange range;
	bool moving;
	int32_t replicas;
};
struct CrustaceanSteeringRampartContext {
	DDTeamCollection* collection;
	std::vector<CrustaceanSteeringExposed> exposed;
};
struct CrustaceanSteeringSettlementContext {
	DDTeamCollection* collection;
	Reference<InitialDataDistribution> origin;
	const DDEnabledState* enabled;
	size_t teams;
	std::set<std::vector<UID>>::const_iterator team;
};
struct CrustaceanSteeringHelmContext {
	Reference<DDTeamCollection> collection;
	Reference<InitialDataDistribution> origin;
	TeamCollectionInterface interface;
	Reference<IAsyncListener<RequestStream<RecruitStorageRequest>>> recruitment;
	const DDEnabledState* enabled;
	PromiseStream<Void> removals;
	Future<Void> failure;
	UID removedServer, removedTwin;
};
