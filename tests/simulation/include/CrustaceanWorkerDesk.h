#pragma once
#include "fdbclient/ConfigTransactionInterface.h"
#include "fdbserver/ConfigBroadcastInterface.h"
#include "fdbserver/LocalConfiguration.h"
#include "fdbserver/WorkerInterface.actor.h"
#include <set>
#include <string>

struct CrustaceanWorkerSubjects {
	template <class T>
	using Watched = Reference<AsyncVar<Optional<T>> const>;

	Watched<ClusterControllerFullInterface> controller;
	WorkerInterface worker;
	Reference<AsyncVar<ClusterControllerPriorityInfo>> priority;
	ProcessClass initialClass;
	Watched<DataDistributorInterface> distributor;
	Watched<RatekeeperInterface> ratekeeper;
	Watched<std::pair<int64_t, BlobManagerInterface>> blobManager;
	Watched<BlobMigratorInterface> blobMigrator;
	Watched<EncryptKeyProxyInterface> encryptKeyProxy;
	Watched<ConsistencyScanInterface> consistencyScan;
	Reference<AsyncVar<bool> const> degraded;
	Reference<IClusterConnectionRecord> clusterFile;
	Reference<AsyncVar<std::set<std::string>> const> issues;
	Reference<LocalConfiguration> localConfig;
	ConfigBroadcastInterface configBroadcast;
	Reference<AsyncVar<ServerDBInfo>> database;
	Promise<Void> recoveredDiskFiles;
	Reference<AsyncVar<Optional<UID>>> clusterId;
};

Future<Void> crustaceanWorkerRegister(const CrustaceanWorkerSubjects&);
