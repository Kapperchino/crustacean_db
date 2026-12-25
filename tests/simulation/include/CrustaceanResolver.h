#pragma once
#include "CrustaceanCalls.h"
#include "fdbclient/SystemData.h"
#include "fdbrpc/Stats.h"
#include "fdbserver/ApplyMetadataMutation.h"
#include "fdbserver/LogSystem.h"
#include "fdbserver/LogSystemDiskQueueAdapter.h"
#include "fdbserver/ResolverBug.h"
#include "fdbserver/ResolverInterface.h"
#include "fdbserver/ServerDBInfo.h"
#include "flow/Histogram.h"

struct CrustaceanResolving;
struct CrustaceanResolver;

struct CrustaceanResolvingOptions {
	uint64_t id[2];
	size_t proxies, resolvers;
	int64_t window, stateLimit;
	double rest;
	CrustaceanKey keysEnd;
	int64_t sampleUnit;
	size_t longestSplitKey;
	int64_t costPerKey;
	double sampleMemory, sampleInterval;
};
struct CrustaceanProgress {
	int64_t version, needed, stateBytes;
};
extern "C" {
CrustaceanResolving* crustacean_resolving_create(CrustaceanResolver*, CrustaceanResolvingOptions);
void crustacean_resolving_destroy(CrustaceanResolving*);
void crustacean_resolving_chain_logs(CrustaceanResolving*, size_t logs);
CrustaceanProgress crustacean_resolving_progress(CrustaceanResolving*);
uint64_t crustacean_resolving_serve(CrustaceanResolving*,
                                    CrustaceanOperation* batches,
                                    CrustaceanOperation* loads,
                                    CrustaceanOperation* splits,
                                    CrustaceanCompletion);
}

struct CrustaceanResolver : NonCopyable, ReferenceCounted<CrustaceanResolver> {
	const UID dbgid;
	Reference<AsyncVar<ServerDBInfo> const> const db;
	const EncryptionAtRestMode encryptMode;

	LogSystemDiskQueueAdapter* logAdapter = nullptr;
	Reference<ILogSystem> logSystem;
	IKeyValueStore* txnStateStore = nullptr;
	int localTLogCount = -1;
	std::map<UID, Reference<StorageInfo>> storageCache;
	KeyRangeMap<ServerCacheInfo> keyInfo;
	std::unordered_map<UID, StorageServerInterface> tssMapping;
	bool forceRecovery = false;
	std::shared_ptr<ResolverBug> bugs;

	CounterCollection cc;
	std::vector<std::unique_ptr<Counter>> counters;
	std::vector<Reference<Histogram>> timings;
	Reference<Histogram> queueDepth;
	CrustaceanResolving* const resolving;
	Future<Void> logger;

	CrustaceanResolver(UID dbgid,
	                   int commitProxyCount,
	                   int resolverCount,
	                   EncryptionAtRestMode encryptMode,
	                   Reference<AsyncVar<ServerDBInfo> const> db);
	~CrustaceanResolver();

	void chainLogs(int logs) const { crustacean_resolving_chain_logs(resolving, logs); }
	Future<Void> serve(const ResolverInterface& resolver);
};
