#pragma once
#include "CrustaceanFlow.h"
#include "fdbclient/FDBTypes.h"
#include "fdbserver/IDiskQueue.h"
#include <string>
#include <vector>

enum class CrustaceanWorkerComponent : int32_t { Storage, TestingStorage, Log, BlobWorker };
enum class CrustaceanWorkerLogServer : int32_t { Before61, Before63, Current };
enum class CrustaceanWorkerSelection : int32_t { Complete, All };

struct CrustaceanWorkerLogOptions {
	uint32_t version, spill;
};

struct CrustaceanWorkerStore {
	CrustaceanWorkerComponent component;
	KeyValueStoreType::StoreType engine;
	UID id;
	std::string file, queue;
	TLogVersion logVersion;
	TLogSpillType spill;
};

std::vector<CrustaceanWorkerStore> crustaceanWorkerStores(const std::string& folder);
std::vector<UID> crustaceanWorkerStoreIds(const std::string& folder, CrustaceanWorkerSelection);
std::string crustaceanWorkerStoreFile(CrustaceanWorkerComponent, KeyValueStoreType, UID id);
std::string crustaceanWorkerLogFile(CrustaceanWorkerLogOptions, KeyValueStoreType, UID id);
std::string crustaceanWorkerLogQueue(CrustaceanWorkerLogOptions, UID id);
DiskQueueVersion crustaceanWorkerQueueVersion(CrustaceanWorkerLogOptions);
CrustaceanWorkerLogServer crustaceanWorkerLogServer(CrustaceanWorkerLogOptions);
