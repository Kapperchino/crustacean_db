#pragma once
#include "CrustaceanTaskBucket.h"
#include "fdbclient/BackupContainer.h"
#include "fdbclient/TenantEntryCache.actor.h"

bool crustaceanBackupMisbehaves(uint32_t site);

using CrustaceanTenants = Reference<TenantEntryCache<Void>>;

enum class CrustaceanFileEncryption : int32_t { Off, ClusterAware, DomainAware };

struct CrustaceanFileKnobs {
	int64_t versionsPerSecond, pollVersionsPerSecond;
	double leastWaitSeconds;
	int64_t blockVersions, rowLimit, lockBytes, rowBytes, shardTasks, logBlocks, rangeFileBlockBytes,
	    logFileBlockBytes, dispatchedTasks, dispatchSeconds, pollSeconds;
	uint32_t highestPriority;
};
struct CrustaceanRangeFileName {
	int64_t snapshotBegin, filesBefore, version, blockBytes;
};
struct CrustaceanSnapshotManifest {
	CrustaceanReignItems<CrustaceanKey> files;
	CrustaceanReignItems<CrustaceanSpan> ranges;
	int64_t bytes;
	int32_t includesKeyMap;
};

EncryptionAtRestMode toEncryptionMode(CrustaceanFileEncryption);
