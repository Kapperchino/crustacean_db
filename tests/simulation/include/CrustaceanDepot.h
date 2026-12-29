#pragma once
#include "fdbclient/BackupContainerFileSystem.h"
#include "fdbclient/BlobGranuleCommon.h"
#include "fdbclient/FDBTypes.h"
#include "flow/CompressionUtils.h"
#include "CrustaceanBlobRecord.h"
#include "CrustaceanCipher.h"
#include "CrustaceanFlow.h"
#include "fdbserver/ServerDBInfo.actor.h"

using CrustaceanDepotStore = Reference<BackupContainerFileSystem>;

struct CrustaceanBlobSeal {
	CrustaceanSeal seal;
	CrustaceanKey base;
};
struct CrustaceanBlobSeals {
	CrustaceanBlobSeal text, header;
	CrustaceanKey vector;
};

struct CrustaceanBlobKeys : NonCopyable {
	explicit CrustaceanBlobKeys(const CrustaceanBlobSeals& seals);

	Arena arena;
	BlobGranuleCipherKeysCtx context;
};

struct CrustaceanBlobKey : NonCopyable, ReferenceCounted<CrustaceanBlobKey> {
	explicit CrustaceanBlobKey(const Reference<BlobCipherKey>& key);

	Arena arena;
	BlobGranuleCipherKey key;
};

CrustaceanOperation* crustaceanLatestKey(const Reference<AsyncVar<ServerDBInfo> const>& db, int64_t domain);
CrustaceanOperation* crustaceanLatestHeaderKey(const Reference<AsyncVar<ServerDBInfo> const>& db);
CrustaceanOperation* crustaceanKnownKey(const Reference<AsyncVar<ServerDBInfo> const>& db, CrustaceanSeal sought);
CrustaceanOperation* crustaceanTenantLocations(const Reference<AsyncVar<ServerDBInfo> const>& db,
                                               const int64_t* domains,
                                               size_t count);
