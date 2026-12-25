#pragma once
#include "CrustaceanAttempt.h"
#include "fdbserver/ClusterController.actor.h"
#include "fdbserver/ClusterRecovery.actor.h"

using CrustaceanTransactions = std::vector<Standalone<CommitTransactionRef>>;

class CrustaceanMusterYard : public ReferenceCounted<CrustaceanMusterYard> {
public:
	CrustaceanMusterYard(Reference<ClusterRecoveryData> recovery,
	               Reference<ILogSystem> oldLogSystem,
	               std::vector<StorageServerInterface>* seedServers)
	  : recovery(recovery), oldLogSystem(oldLogSystem), seedServers(seedServers) {}

	void refuse(RecoveryStatus::RecoveryStatus) const;
	void grant() const;
	Future<Void> place(int32_t routerTags);
	void settle(const Optional<Key>& remote);
	Future<int64_t> seed(size_t candidate, Tag);
	void populate(std::map<Optional<Value>, int8_t> localities);
	size_t strength(int32_t crew) const;
	Future<Void> initialise(int32_t crew, size_t member);
	void install(int32_t crew);
	Optional<Key> dataCenter(int32_t region) const;
	void acquaint(int32_t region);
	void recruitRemote(int32_t routers);
	Future<Void> beginEpoch();
	Future<Void> inform() const;

	const Reference<ClusterRecoveryData> recovery;
	RecruitFromConfigurationReply recruits;
	CrustaceanTransactions changes;

private:
	Future<Void> initialiseCommitProxy(size_t member);
	Future<Void> initialiseGrvProxy(size_t member);
	Future<Void> initialiseResolver(size_t member);

	const Reference<ILogSystem> oldLogSystem;
	std::vector<StorageServerInterface>* const seedServers;
	std::vector<Optional<CommitProxyInterface>> commitProxies;
	std::vector<Optional<GrvProxyInterface>> grvProxies;
	std::vector<Optional<ResolverInterface>> resolvers;
	Future<RecruitRemoteFromConfigurationReply> remoteWorkers = Never();
};

struct CrustaceanDomicile {
	CrustaceanKey dataCenter;
	int8_t locality;
};

struct CrustaceanMuster {
	CrustaceanMusterYard* yard;
	double seedingDelay;
};
