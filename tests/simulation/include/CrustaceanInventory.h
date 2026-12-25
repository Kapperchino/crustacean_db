#pragma once
#include "CrustaceanShards.h"
#include "fdbserver/DDTxnProcessor.h"
#include "fdbserver/DataDistribution.actor.h"

struct CrustaceanSplit {
	CrustaceanMoveIds primary, remote;
};
struct CrustaceanHome {
	CrustaceanKey begin;
	CrustaceanSplit sources, destinations;
	int32_t moving;
	CrustaceanId sourceMove, destinationMove;
};

class DDTxnProcessorImpl {
public:
	static Future<ServerWorkerInfos> getServerListAndProcessClasses(Database);
	static Future<IDDTxnProcessor::SourceServers> getSourceServersForRange(Database, KeyRangeRef);
	static Future<std::vector<IDDTxnProcessor::DDRangeLocations>> getSourceServerInterfacesForRange(Database,
	                                                                                                KeyRangeRef);
	static Future<Void> updateReplicaKeys(Database,
	                                      const std::vector<Optional<Key>>& primaryDcId,
	                                      const std::vector<Optional<Key>>& remoteDcIds,
	                                      const DatabaseConfiguration&);
	static Future<int> tryUpdateReplicasKeyForDc(Database, const Optional<Key>& dcId, int storageTeamSize);
	static Future<Reference<InitialDataDistribution>> getInitialDataDistribution(
	    Database,
	    const UID& distributorId,
	    const MoveKeysLock&,
	    const std::vector<Optional<Key>>& remoteDcIds,
	    const DDEnabledState*,
	    SkipDDModeCheck);
	static Future<Void> waitForDataDistributionEnabled(Database, const DDEnabledState*);
	static Future<bool> isDataDistributionEnabled(Database, const DDEnabledState*);
	static Future<Void> pollMoveKeysLock(Database, const MoveKeysLock&, const DDEnabledState*);
	static Future<Optional<Value>> readRebalanceDDIgnoreKey(Database);
	static Future<Void> waitDDTeamInfoPrintSignal(Database);
};
