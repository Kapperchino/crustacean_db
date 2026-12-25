#pragma once
#include "CrustaceanAllowance.h"
#include "CrustaceanCalls.h"
#include "fdbclient/GrvProxyInterface.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/VersionVector.h"
#include "fdbrpc/Stats.h"
#include "fdbserver/LatencyBandsMap.h"
#include "fdbserver/LogSystem.h"
#include "fdbserver/MasterInterface.h"
#include "fdbserver/RatekeeperInterface.h"
#include "fdbserver/ServerDBInfo.h"
#include "flow/Histogram.h"

struct CrustaceanGrvCore;
struct CrustaceanGrvWork;
struct CrustaceanGrvProxy;

struct CrustaceanGrvOptions {
	uint64_t id[2];
	int64_t queueLimit;
	size_t mostRequests;
	double recheck, shortestInterval, longestInterval, latencyFraction, smoothing;
	double lease, shortestConfirmation;
	size_t mostConfirmations;
	int32_t alwaysRisky, throttlesTags;
	double toleratedStrain, detailInterval, recentSeconds;
	size_t recentBuckets;
	int32_t busynessScale;
	double longestThrottling;
	CrustaceanRateRelease release;
};
struct CrustaceanGrvGauges {
	int64_t immediate, normal, batch;
	double processedNormal, processedBatch;
	double normalLimit, batchLimit;
};
extern "C" {
CrustaceanGrvCore* crustacean_grv_create(CrustaceanGrvProxy*, CrustaceanGrvOptions);
void crustacean_grv_destroy(CrustaceanGrvCore*);
CrustaceanGrvGauges crustacean_grv_gauges(const CrustaceanGrvCore*);
uint64_t crustacean_grv_serve(const CrustaceanGrvCore*, CrustaceanOperation* requests, CrustaceanCompletion);
uint64_t crustacean_grv_work(CrustaceanGrvWork*, CrustaceanCompletion);
uint64_t crustacean_grv_keep_lease(const CrustaceanGrvCore*, CrustaceanCompletion);
}

struct CrustaceanGrvStats {
	CounterCollection cc;
	Counter txnRequestIn, txnRequestOut, txnRequestErrors;
	Counter txnStartIn, txnStartOut, txnStartBatch;
	Counter txnSystemPriorityStartIn, txnSystemPriorityStartOut;
	Counter txnBatchPriorityStartIn, txnBatchPriorityStartOut;
	Counter txnDefaultPriorityStartIn, txnDefaultPriorityStartOut;
	Counter txnThrottled;
	Counter updatesFromRatekeeper, leaseTimeouts;
	double transactionRateAllowed = 0, batchTransactionRateAllowed = 0;
	LatencySample defaultTxnGRVTimeInQueue;
	LatencySample batchTxnGRVTimeInQueue;
	LatencyBands grvLatencyBands;
	LatencySample grvLatencySample;
	LatencySample grvBatchLatencySample;
	Future<Void> logger;
	Reference<Histogram> grvConfirmEpochLiveDist;
	Reference<Histogram> grvGetCommittedVersionRpcDist;

	CrustaceanGrvStats(UID id, CrustaceanGrvProxy* proxy);
};

using CrustaceanClientThrottles = PrioritizedTransactionTagMap<ClientTagThrottleLimits>;

struct CrustaceanGrvProxy : NonCopyable {
	GrvProxyInterface proxy;
	const UID dbgid;
	CrustaceanGrvCore* core = nullptr;
	CrustaceanGrvStats stats;
	MasterInterface master;
	PublicRequestStream<GetReadVersionRequest> getConsistentReadVersion;
	Reference<ILogSystem> logSystem;
	Database cx;
	Reference<AsyncVar<ServerDBInfo> const> db;
	Optional<LatencyBandConfig> latencyBandConfig;
	std::unique_ptr<LatencySample> versionVectorSizeOnGRVReply;
	std::unique_ptr<LatencyBandsMap> throttlingLatencies;
	VersionVector ssVersionVectorCache;
	TransactionTagMap<uint64_t> transactionTagCounter;
	std::shared_ptr<const CrustaceanClientThrottles> clientThrottledTags =
	    std::make_shared<const CrustaceanClientThrottles>();
	GetRateInfoReply rate;
	PromiseStream<Future<Void>> crew;
	int64_t midShardSize;
	GetHealthMetricsReply* healthMetrics = nullptr;
	GetHealthMetricsReply* detailedHealthMetrics = nullptr;

	CrustaceanGrvProxy(UID dbgid,
	                   MasterInterface master,
	                   PublicRequestStream<GetReadVersionRequest> getConsistentReadVersion,
	                   Reference<AsyncVar<ServerDBInfo> const> db);
	~CrustaceanGrvProxy();

	void updateLatencyBandConfig(Optional<LatencyBandConfig> newLatencyBandConfig);
	Future<Void> serve(GrvProxyInterface proxy,
	                   PromiseStream<Future<Void>> crew,
	                   GetHealthMetricsReply* health,
	                   GetHealthMetricsReply* detailedHealth);
	Future<Void> keepLease() const;
};
