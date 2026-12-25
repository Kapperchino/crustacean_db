#include "CrustaceanInduction.h"
#include "fdbclient/SystemData.h"
#include "fdbserver/MasterInterface.h"
#include "flow/genericactors.actor.h"

class CrustaceanEnvoy;

struct CrustaceanInduction {
	CrustaceanEnvoy* envoy;
	size_t rows;
	int64_t outstanding;
};

extern "C" {
uint64_t crustacean_induct(CrustaceanInduction, CrustaceanCompletion);
}

class CrustaceanEnvoy : NonCopyable {
public:
	explicit CrustaceanEnvoy(Reference<ClusterRecoveryData> recovery) : recovery(recovery) {
		for (const auto& proxy : recovery->commitProxies) {
			audience.push_back(proxy.txnState.getEndpoint());
		}
		if (SERVER_KNOBS->PROXY_USE_RESOLVER_PRIVATE_MUTATIONS) {
			for (const auto& resolver : recovery->resolvers) {
				audience.push_back(resolver.txnState.getEndpoint());
			}
		}
	}

	RangeResult* read(const CrustaceanKey& after, size_t rows) const {
		const KeyRange range(KeyRangeRef(after.first ? keyAfter(toRef(after)) : Key(allKeys.begin), allKeys.end));
		return new RangeResult(
		    recovery->txnStateStore->readRange(range, rows, SERVER_KNOBS->DESIRED_TOTAL_BYTES).get());
	}

	Future<Void> send(const RangeResult& passage, Sequence sequence, bool last) const {
		TxnStateRequest request;
		request.arena = passage.arena();
		request.data = passage;
		request.sequence = sequence;
		request.last = last;
		request.broadcastInfo = audience;
		return broadcastTxnRequest(request, SERVER_KNOBS->TXN_STATE_SEND_AMOUNT, false);
	}

	void mark(int32_t milestone) const {
		static constexpr const char* steps[] = { "SentTxnStateStoreToCommitProxies", "InitializedAllResolvers" };
		TraceEvent("RecoveryInternal", recovery->dbgid)
		    .detail("StatusCode", RecoveryStatus::recovery_transaction)
		    .detail("Status", RecoveryStatus::names[RecoveryStatus::recovery_transaction])
		    .detail("RecoveryTxnVersion", recovery->recoveryTransactionVersion)
		    .detail("LastEpochEnd", recovery->lastEpochEnd)
		    .detail("Step", steps[milestone]);
	}

	Future<Void> prime(size_t resolver) const {
		ResolveTransactionBatchRequest request;
		request.prevVersion = -1;
		request.version = recovery->lastEpochEnd;
		request.lastReceivedVersion = -1;
		return success(brokenPromiseToNever(recovery->resolvers[resolver].resolve.getReply(request)));
	}

	const Reference<ClusterRecoveryData> recovery;

private:
	std::vector<Endpoint> audience;
};

Future<Void> crustaceanInduct(Reference<ClusterRecoveryData> recovery) {
	const CrustaceanInduction induction{ new CrustaceanEnvoy(recovery),
		                                 size_t(SERVER_KNOBS->DESIRED_TOTAL_BYTES),
		                                 SERVER_KNOBS->MAX_TXS_SEND_MEMORY };
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_induct(induction, completion); });
}

extern "C" {
void crustacean_envoy_drop(CrustaceanEnvoy* envoy) {
	delete envoy;
}
int64_t crustacean_envoy_version(CrustaceanEnvoy* envoy) {
	return envoy->recovery->recoveryTransactionVersion;
}
CrustaceanOutcome crustacean_envoy_read(CrustaceanEnvoy* envoy, CrustaceanKey after, size_t rows) {
	return attempted([&] { return envoy->read(after, rows); });
}
CrustaceanOperation* crustacean_envoy_send(CrustaceanEnvoy* envoy,
                                           const RangeResult* passage,
                                           int64_t sequence,
                                           int32_t last) {
	return toOperation(guarded([&] { return envoy->send(*passage, sequence, last); }));
}
void crustacean_envoy_mark(CrustaceanEnvoy* envoy, int32_t milestone) {
	envoy->mark(milestone);
}
size_t crustacean_envoy_resolvers(CrustaceanEnvoy* envoy) {
	return envoy->recovery->resolvers.size();
}
CrustaceanOperation* crustacean_envoy_prime(CrustaceanEnvoy* envoy, size_t resolver) {
	return toOperation(guarded([&] { return envoy->prime(resolver); }));
}
CrustaceanKey crustacean_passage_last_key(const RangeResult* passage) {
	return passage->empty() ? CrustaceanKey{ nullptr, 0 } : toCrustacean(passage->back().key);
}
int64_t crustacean_passage_weight(const RangeResult* passage) {
	return int64_t(SERVER_KNOBS->TXN_STATE_SEND_AMOUNT) * passage->arena().getSize();
}
void crustacean_passage_drop(RangeResult* passage) {
	delete passage;
}
}
