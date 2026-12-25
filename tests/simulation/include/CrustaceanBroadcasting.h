#pragma once
#include "CrustaceanConfiguration.h"
#include "fdbclient/JsonBuilder.h"
#include "fdbserver/CoordinationInterface.h"

struct CrustaceanBroadcaster;

struct CrustaceanConfigNewsroom {
	Future<Optional<Value>> previousCoordinators;
	CounterCollection counters{ "ConfigBroadcaster" };
	Counter compactRequest{ "CompactRequest", counters };
	Counter successfulChangeRequest{ "SuccessfulChangeRequest", counters };
	Counter failedChangeRequest{ "FailedChangeRequest", counters };
	Counter snapshotRequest{ "SnapshotRequest", counters };
};

class CrustaceanConfigBroadcaster : NonCopyable {
public:
	explicit CrustaceanConfigBroadcaster(const ConfigFollowerInterface&);
	CrustaceanConfigBroadcaster(const ServerCoordinators&, ConfigDBType, Future<Optional<Value>> previousCoordinators);
	~CrustaceanConfigBroadcaster();
	Future<Void> registerNode(const ConfigBroadcastInterface&,
	                          Version lastSeen,
	                          const ConfigClassSet&,
	                          Future<Void> watcher,
	                          bool isCoordinator);
	void applyChanges(const VectorRef<VersionedConfigMutationRef>&,
	                  Version mostRecent,
	                  const VectorRef<VersionedConfigCommitAnnotationRef>&);
	void compact(Version);
	Future<Void> getError() const;
	Future<Void> getClientFailure(UID) const;
	UID getID() const { return id; }
	JsonBuilderObject getStatus() const;

private:
	explicit CrustaceanConfigBroadcaster(Future<Optional<Value>> previousCoordinators);

	UID id;
	CrustaceanConfigNewsroom newsroom;
	Future<Void> logger;
	CrustaceanBroadcaster* broadcaster = nullptr;
};
