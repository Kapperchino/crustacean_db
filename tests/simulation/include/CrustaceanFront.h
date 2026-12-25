#pragma once
#include "CrustaceanCatalog.h"
#include "CrustaceanFlow.h"
#include "fdbclient/CommitProxyInterface.h"
#include "fdbserver/ProxyCommitData.actor.h"

struct CrustaceanFront;
struct CrustaceanProxy;

struct CrustaceanBatchRules {
	size_t transactions;
	int64_t desiredBytes, longestTransaction;
	double intervalFromIdle, triggerDelay, longestInterval;
	int64_t memory, warning;
	int32_t enforcesQuotas;
};

using CommitBatches = PromiseStream<std::pair<std::vector<CommitTransactionRequest>, int>>;

extern "C" {
CrustaceanProxy* crustacean_proxy_open(CrustaceanFront*, CrustaceanKey whitelist);
void crustacean_proxy_close(CrustaceanProxy*);
int64_t crustacean_proxy_last_pop(const CrustaceanProxy*);
int32_t crustacean_proxy_record_pop(const CrustaceanProxy*, int64_t committed, int64_t popped, size_t capacity);
uint64_t crustacean_proxy_batch_commits(const CrustaceanProxy*, CrustaceanBatchRules, CrustaceanCompletion);
uint64_t crustacean_proxy_serve_tenant_ids(const CrustaceanProxy*, CrustaceanCompletion);
uint64_t crustacean_proxy_serve_locations(const CrustaceanProxy*, CrustaceanCompletion);
uint64_t crustacean_proxy_serve_granules(const CrustaceanProxy*, CrustaceanCompletion);
uint64_t crustacean_proxy_serve_rejoins(const CrustaceanProxy*, CrustaceanCompletion);
uint64_t crustacean_proxy_relay_metrics(const CrustaceanProxy*, CrustaceanCompletion);
uint64_t crustacean_proxy_follow_remote_logs(const CrustaceanProxy*, CrustaceanCompletion);
uint64_t crustacean_proxy_report_costs(const CrustaceanProxy*, CrustaceanCompletion);
uint64_t crustacean_proxy_learn_quotas(const CrustaceanProxy*, CrustaceanCompletion);
uint64_t crustacean_proxy_log_burstiness(const CrustaceanProxy*, CrustaceanCompletion);
uint64_t crustacean_proxy_expire_idempotency_ids(const CrustaceanProxy*, CrustaceanCompletion);
}

struct CrustaceanProxyClose {
	void operator()(CrustaceanProxy* proxy) const { crustacean_proxy_close(proxy); }
};

struct CrustaceanFront : NonCopyable {
	CrustaceanFront(ProxyCommitData& data,
	                const CrustaceanRegistry& registry,
	                CommitProxyInterface interface,
	                PromiseStream<Future<Void>> addActor,
	                StringRef whitelist)
	  : data(data), registry(registry), interface(interface), addActor(addActor),
	    recovery{ data, Reference<ILogSystem>(), data.provisional, 0 }, proxy(crustacean_proxy_open(this, toCrustacean(whitelist))) {}

	Future<Void> run(uint64_t (*start)(const CrustaceanProxy*, CrustaceanCompletion)) const {
		return CrustaceanActor<Void>::run(
		    [&](CrustaceanCompletion completion) { return start(proxy.get(), completion); });
	}
	Future<Void> batchCommits(CommitBatches out, int desiredBytes, int64_t memory);
	Future<Void> receiveState(TxnStateRequest request) const;
	Future<Void> takeSnapshot(ProxySnapRequest request) const;
	Future<Void> checkExclusion(ExclusionSafetyCheckRequest request) const;

	ProxyCommitData& data;
	const CrustaceanRegistry& registry;
	const CommitProxyInterface interface;
	PromiseStream<Future<Void>> addActor;
	CommitBatches batches;
	CrustaceanAttendant recovery;
	const std::unique_ptr<CrustaceanProxy, CrustaceanProxyClose> proxy;
};
