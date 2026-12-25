#pragma once
#include "fdbclient/IKeyValueStore.h"
#include "fdbserver/WorkerInterface.actor.h"
#include "flow/ActorCollection.h"
#include <memory>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>

struct CrustaceanWorkerCleaner {
	KeyValueStoreType storeType;
	LocalityData locality;
	std::string filename;
	Future<Void> future;
};

using CrustaceanWorkerTenants = std::set<std::pair<UID, KeyValueStoreType>>;
using CrustaceanWorkerCleaners = std::unordered_map<UID, CrustaceanWorkerCleaner>;

struct CrustaceanWorkerLease {
	CrustaceanWorkerTenants* runningStorages;
	CrustaceanWorkerCleaners* storageCleaners;
	KeyValueStoreType storeType;
	std::string filename;
	UID id;
	LocalityData locality;
	bool isTss;
	Reference<AsyncVar<ServerDBInfo> const> db;
	std::string folder;
	ActorCollection* filesClosed;
	int64_t memoryLimit;
	IKeyValueStore* store;
	bool validateDataFiles;
	Promise<Void>* rebootKVStore;
};

enum class CrustaceanWorkerRecruitment : int32_t { Start, Repeat, Refuse };

struct CrustaceanWorkerStorageRequest {
	UID id, server, worker;
	uint32_t engine;
};

struct CrustaceanWorkerConsidered {
	std::unique_ptr<void, void (*)(void*)> notice;
	CrustaceanWorkerRecruitment recruitment;
	CrustaceanWorkerStorageRequest request;
};

Future<Void> crustaceanWorkerKeepStorage(CrustaceanWorkerLease lease, Future<Void> work);
Future<Void> crustaceanWorkerDeleteStore(KeyValueStoreType storeType,
                                         const std::string& filename,
                                         UID storeID,
                                         int64_t memoryLimit,
                                         Reference<AsyncVar<ServerDBInfo> const> db);
Future<Void> crustaceanWorkerClean(Reference<AsyncVar<ServerDBInfo>> db,
                                   CrustaceanWorkerCleaners* cleaners,
                                   UID storeID,
                                   const CrustaceanWorkerCleaner& cleaner,
                                   int64_t memoryLimit);
CrustaceanWorkerConsidered crustaceanWorkerConsiderStorage(const InitializeStorageRequest& request,
                                                           UID worker,
                                                           const CrustaceanWorkerTenants& running,
                                                           bool repeated);
bool crustaceanWorkerStartsApart(KeyValueStoreType storeType);
void crustaceanWorkerDumpTokens(const StorageServerInterface& recruited);

extern "C" void crustacean_worker_storage_started(const CrustaceanWorkerStorageRequest&);
extern "C" void crustacean_worker_storage_opened(const CrustaceanWorkerStorageRequest&);
