#pragma once

#include "fdbclient/ConsistencyScanInterface.actor.h"
#include "fdbclient/EncryptKeyProxyInterface.h"
#include "fdbclient/GrvProxyInterface.h"
#include "fdbserver/BackupInterface.h"
#include "fdbserver/BlobManagerInterface.h"
#include "fdbserver/BlobMigratorInterface.h"
#include "fdbserver/DataDistributorInterface.h"
#include "fdbserver/LogSystemConfig.h"
#include "fdbserver/MasterInterface.h"
#include "fdbserver/RatekeeperInterface.h"
#include "fdbserver/ResolverInterface.h"
#include "fdbserver/ServerDBInfo.actor.h"
#include "fdbserver/TLogInterface.h"
#include "fdbserver/WorkerInterface.actor.h"

#include "../harness.h"

namespace sample {

TLogInterface tlog(int index);
BackupInterface backupWorker(int index);
Reference<IReplicationPolicy> policy(int index);
TLogSet logSet(int size);
OldTLogConf oldLogs(int size);
LogSystemConfig logSystem(int size);
ResolverInterface resolver(int index);
CommitProxyInterface commitProxy(int index);
GrvProxyInterface grvProxy(int index);
MasterInterface master(int index);
DataDistributorInterface distributor(int index);
RatekeeperInterface ratekeeper(int index);
BlobManagerInterface blobManager(int index);
BlobMigratorInterface blobMigrator(int index);
ConsistencyScanInterface consistencyScan(int index);
EncryptKeyProxyInterface encryptKeyProxy(int index);
WorkerInterface worker(int index);
ClusterControllerFullInterface controller();
DatabaseConfiguration configuration(int size);
AddressExclusion exclusion(int index);

}
