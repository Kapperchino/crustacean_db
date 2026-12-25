#pragma once
#include "CrustaceanFlow.h"
#include "fdbclient/ClusterConnectionMemoryRecord.h"
#include "fdbserver/CoordinationInterface.h"
#include "fdbserver/OnDemandStore.h"

struct CrustaceanMovableState;

class CrustaceanCoordinatedState : NonCopyable {
public:
	explicit CrustaceanCoordinatedState(const ServerCoordinators&);
	~CrustaceanCoordinatedState();
	Future<Value> read();
	Future<Void> onConflict();
	Future<Void> setExclusive(ValueRef);
	Future<Void> move(const ClusterConnectionString&);

private:
	const CrustaceanMovableState* state;
};

Future<Void> crustaceanCampaign(const ServerCoordinators&,
                                ValueRef proposedLeader,
                                Reference<AsyncVar<Value>> outLeader,
                                bool hasConnected,
                                Reference<AsyncVar<ClusterControllerPriorityInfo>>);
Future<Void> crustaceanRename(OnDemandStore*, KeyRef oldClusterKey, KeyRef newClusterKey);
