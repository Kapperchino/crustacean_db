#pragma once
#include "CrustaceanBytes.h"
#include "fdbclient/SpecialKeySpace.actor.h"

enum class CrustaceanSpecialBook : int32_t {
	ErrorMessage,
	Options,
	ExcludedServers,
	FailedServers,
	ExcludedLocalities,
	FailedLocalities,
	ExclusionInProgress,
	ProcessClass,
	ProcessClassSource,
	Lock,
	ConsistencyCheck,
	GlobalConfiguration,
	Tracing,
	Coordinators,
	AutomaticCoordinators,
	LeastCommitVersion,
	VersionEpoch,
	Profiling,
	Maintenance,
	DataDistribution,
	ActorLineage,
	ActorProfiler,
	ConflictingKeys,
	ReadConflicts,
	WriteConflicts,
	ShardMetrics,
	HealthMetrics,
	WorkerInterfaces,
	Status,
	ClusterFilePath,
	ConnectionString,
	ClusterId,
	Tenants,
};

struct CrustaceanSpecialEntry {
	CrustaceanSpecialBook book;
	SpecialKeySpace::MODULE module;
	SpecialKeySpace::IMPLTYPE type;
	KeyRange keys;
};

std::vector<CrustaceanSpecialEntry> crustaceanSpecialRegistry(int apiVersion);
