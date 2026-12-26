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

struct CrustaceanPopulation {
	using Events = WorkerEvents;
	using Metrics = std::map<std::string, TraceEventFields>;

	std::vector<WorkerDetails> workers;
	Optional<DatabaseConfiguration> configuration;
	Optional<Key> healthyZone;
	Events processes, machines, networks, failures, openErrors, starts;
	std::vector<ProcessIssues> issues;
	std::vector<std::pair<CommitProxyInterface, Metrics>> commitProxies;
	std::vector<std::pair<GrvProxyInterface, Metrics>> grvProxies;
	std::vector<std::pair<TLogInterface, Metrics>> logs;
	std::vector<std::pair<StorageServerMetaInfo, Metrics>> storage;
	CrustaceanClients clients;
	TraceEventFields recovery, available, generations, ratekeeper, batchRatekeeper;
	ErrorOr<Version> readVersion;
	std::vector<TraceEventFields> grvTraffic, commitTraffic, granuleWorkers;
	TraceEventFields manifest;
	std::vector<Optional<int>> replicated;

	static CrustaceanPopulation sound();
	static CrustaceanPopulation damaged();
};

void crustaceanRehearse(const CrustaceanStatusTally&);
void crustaceanConform(const JsonBuilderObject& cluster);
#endif
