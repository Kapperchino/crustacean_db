#pragma once
#include "fdbclient/BackupAgent.actor.h"
#include "fdbclient/BackupContainer.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/StorageServerInterface.h"
#include "fdbserver/BlobGranuleServerCommon.actor.h"
#include "fdbserver/BlobMigratorInterface.h"
#include "CrustaceanBlobRecord.h"
#include "CrustaceanDatabase.h"
#include "CrustaceanFlow.h"
#include "CrustaceanMailroom.h"

struct CrustaceanManifestKnobs {
	int32_t pageRows;
	int64_t fileBytes, chunkBytes, kept;
	CrustaceanKey location;
};
CrustaceanManifestKnobs crustaceanManifestKnobs();

struct CrustaceanMigratorRhythm {
	double check;
	int32_t retries;
	int64_t mostSplits;
	int32_t rows, bytes;
};

struct CrustaceanBlobMigrator : NonCopyable {
	CrustaceanBlobMigrator(const BlobMigratorInterface& interf, const Reference<AsyncVar<ServerDBInfo> const>& db);

	const BlobMigratorInterface interf;
	const Database database;
	FileBackupAgent agent;
	Reference<IBackupContainer> logs;
};

struct CrustaceanMigratorCall : NonCopyable {
	using Request = std::variant<GetShardStateRequest,
	                             WaitMetricsRequest,
	                             SplitMetricsRequest,
	                             GetStorageMetricsRequest,
	                             ReplyPromise<KeyValueStoreType>,
	                             SplitRangeRequest,
	                             StorageQueuingMetricsRequest,
	                             ReadHotSubRangeRequest,
	                             GetKeyValuesStreamRequest,
	                             GetKeyRequest,
	                             GetKeyValuesRequest,
	                             GetValueRequest,
	                             GetCheckpointRequest,
	                             FetchCheckpointRequest,
	                             UpdateCommitCostRequest,
	                             FetchCheckpointKeyValuesRequest,
	                             HaltBlobMigratorRequest>;

	template <class T>
	explicit CrustaceanMigratorCall(T&& request) : request(std::forward<T>(request)) {}

	Request request;
};
struct CrustaceanMigratorCallView {
	uint32_t kind;
	CrustaceanSpan range;
	int64_t bytes;
	uint64_t requester[2];
};
struct CrustaceanMigratorAnswer {
	int64_t amount;
	CrustaceanBlobItems<CrustaceanKey> keys;
	int32_t more;
};
struct CrustaceanMigratorPortion {
	CrustaceanSpan range;
	int64_t since;
};
struct CrustaceanMigratorLogs {
	int64_t first, end;
	int32_t firstGiven, endGiven;
};

extern "C" {
uint64_t crustacean_granule_restore_progress(DatabaseContext*, CrustaceanSpan range, int32_t rows, CrustaceanCompletion);
uint64_t crustacean_granule_restore_target(DatabaseContext*,
                                           CrustaceanSpan range,
                                           int32_t rows,
                                           int64_t otherwise,
                                           CrustaceanCompletion);
uint64_t crustacean_granule_restore_advance(DatabaseContext*,
                                            CrustaceanSpan range,
                                            int32_t rows,
                                            CrustaceanKey status,
                                            int32_t expected,
                                            CrustaceanCompletion);
int32_t crustacean_granule_manifest_holds_rows(CrustaceanKey path);
uint64_t crustacean_granule_log_folder(CrustaceanKey base, CrustaceanCompletion);
uint64_t crustacean_blob_migrator_serve(CrustaceanBlobMigrator*,
                                        DatabaseContext*,
                                        CrustaceanBlobId,
                                        const CrustaceanMigratorRhythm*,
                                        const CrustaceanManifestKnobs*,
                                        CrustaceanKey logs,
                                        CrustaceanCompletion);
}
