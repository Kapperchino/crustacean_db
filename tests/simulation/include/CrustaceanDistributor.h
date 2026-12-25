#pragma once
#include "CrustaceanScrub.h"
#include "fdbserver/DDTeamCollection.h"
#include "fdbserver/DataDistribution.actor.h"
#include "fdbserver/ServerDBInfo.h"
#include "fdbserver/TenantCache.h"

struct DataDistributor : NonCopyable, ReferenceCounted<DataDistributor> {
	Reference<AsyncVar<ServerDBInfo> const> dbInfo;
	Reference<DDSharedContext> context;
	UID ddId;
	PromiseStream<Future<Void>> addActor;

	Reference<IDDTxnProcessor> txnProcessor;
	MoveKeysLock lock;
	DatabaseConfiguration configuration;
	std::vector<Optional<Key>> primaryDcId;
	std::vector<Optional<Key>> remoteDcIds;
	Reference<InitialDataDistribution> initData;

	std::vector<Reference<EventCacheHolder>> cachedEvents;

	DDTeamCollection* teamCollection = nullptr;
	Reference<ShardsAffectedByTeamFailure> shardsAffectedByTeamFailure;
	PromiseStream<RelocateShard> relocationProducer, relocationConsumer;
	Reference<PhysicalShardCollection> physicalShardCollection;
	Promise<Void> initialized;
	std::unique_ptr<CrustaceanAudits> audits;
	Optional<Reference<TenantCache>> ddTenantCache;

	DataDistributor(Reference<AsyncVar<ServerDBInfo> const> const& db, UID id, Reference<DDSharedContext> context);

	static Future<Void> resumeFromShards(Reference<DataDistributor> self, bool traceShard);
};

Future<Void> dataDistribution(Reference<DataDistributor> self,
                              PromiseStream<GetMetricsListRequest> getShardMetricsList);
Future<Void> remoteRecovered(Reference<AsyncVar<ServerDBInfo> const> const& db);
Future<Void> monitorPhysicalShardStatus(Reference<PhysicalShardCollection> const& self);
