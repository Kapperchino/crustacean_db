#pragma once
#include "CrustaceanMarks.h"
#include "CrustaceanTaskBucket.h"
#include "fdbclient/BackupContainer.h"
#include "fdbclient/TenantEntryCache.actor.h"

using BackupContainerReference = Reference<IBackupContainer>;
using BackupFileReference = Reference<IBackupFile>;
using CrustaceanTenants = Reference<TenantEntryCache<Void>>;

enum class CrustaceanFileEncryption : int32_t { Off, ClusterAware, DomainAware };

struct CrustaceanFileKnobs {
	int64_t versionsPerSecond, pollVersionsPerSecond;
	double leastWaitSeconds;
	int64_t blockVersions, rowLimit, lockBytes, rowBytes, shardTasks, logBlocks, rangeFileBlockBytes,
	    logFileBlockBytes, dispatchedTasks, dispatchSeconds, pollSeconds, restoreTasks, restoreBatch,
	    restoreWriteBytes, restoreRanges;
	double spinSeconds;
	uint32_t highestPriority;
};
struct CrustaceanRangeFileName {
	int64_t snapshotBegin, filesBefore, version, blockBytes;
};
struct CrustaceanRestorableFile {
	int64_t version;
	CrustaceanKey name;
	int32_t isRange;
	int64_t bytes, blockBytes, end;
};
struct CrustaceanRestoreGoal {
	int64_t version, begin;
	CrustaceanReignItems<CrustaceanSpan> ranges;
	int32_t logsOnly;
};
struct CrustaceanSnapshotManifest {
	CrustaceanReignItems<CrustaceanKey> files;
	CrustaceanReignItems<CrustaceanSpan> ranges;
	int64_t bytes;
	int32_t includesKeyMap;
};

EncryptionAtRestMode toEncryptionMode(CrustaceanFileEncryption);

struct CrustaceanBackupPlace {
	CrustaceanKey url;
	CrustaceanReignItems<CrustaceanKey> proxy, keyFile;
};
struct CrustaceanBackupSubmission {
	CrustaceanKey tag;
	CrustaceanBackupPlace place;
	int64_t firstIntervalSeconds, intervalSeconds;
	CrustaceanReignItems<CrustaceanSpan> ranges;
	int32_t stopsWhenDone, usesWorkers, isIncrementalOnly, isEncrypted;
};
struct CrustaceanRestoreSubmission {
	uint64_t job[2];
	CrustaceanKey tag;
	CrustaceanBackupPlace place;
	CrustaceanReignItems<CrustaceanSpan> ranges;
	int64_t version, begin;
	CrustaceanKey added, removed;
	int32_t locks, unlocks, isLogsOnly, isInconsistent;
};

class CrustaceanBackupTexts {
	std::string url;
	Optional<std::string> proxy, keyFile;
	std::vector<CrustaceanKey> proxies, keyFiles;
	std::vector<CrustaceanSpan> spans;
	Standalone<VectorRef<KeyRangeRef>> ranges;

public:
	CrustaceanBackupTexts(std::string url,
	                      Optional<std::string> proxy,
	                      Optional<std::string> keyFile,
	                      Standalone<VectorRef<KeyRangeRef>> ranges)
	  : url(url), proxy(proxy), keyFile(keyFile), ranges(ranges) {
		if (this->proxy.present()) {
			proxies.push_back(toCrustacean(StringRef(this->proxy.get())));
		}
		if (this->keyFile.present()) {
			keyFiles.push_back(toCrustacean(StringRef(this->keyFile.get())));
		}
		for (const KeyRangeRef& range : this->ranges) {
			spans.push_back({ toCrustacean(range.begin), toCrustacean(range.end) });
		}
	}
	CrustaceanBackupTexts(const CrustaceanBackupTexts&) = delete;
	CrustaceanBackupPlace place() const {
		return { toCrustacean(StringRef(url)), proxies, keyFiles };
	}
	CrustaceanReignItems<CrustaceanSpan> all() const { return spans; }
};

struct CrustaceanRestoreRequest {
	CrustaceanRestoreSubmission submission;
	CrustaceanReignItems<int64_t> begins;
	DatabaseContext* calendar;
	int32_t waits, speaks;
};
struct CrustaceanAtomicRestore {
	CrustaceanKey tag;
	CrustaceanReignItems<CrustaceanSpan> ranges;
	CrustaceanKey added, removed;
	int32_t usesWorkers;
};
struct CrustaceanParallelRestore {
	uint64_t job[2];
	CrustaceanKey tag;
	CrustaceanReignItems<CrustaceanSpan> ranges;
	CrustaceanBackupPlace place;
	int64_t version;
	int32_t locks;
	CrustaceanKey added, removed;
};
struct CrustaceanRestoreJob {
	uint64_t part[2];
};
struct CrustaceanRestoreOrder {
	int32_t index;
	CrustaceanKey tag;
	CrustaceanBackupPlace place;
	int64_t version;
	CrustaceanSpan range;
	CrustaceanKey added, removed;
};

extern "C" {
uint64_t crustacean_file_restore(CrustaceanTaskBucket, DatabaseContext*, CrustaceanRestoreRequest, CrustaceanCompletion);
uint64_t crustacean_file_restore_atomically(CrustaceanTaskBucket,
                                            DatabaseContext*,
                                            CrustaceanAtomicRestore,
                                            CrustaceanCompletion);
uint64_t crustacean_file_submit_parallel_restore(CrustaceanTaskBucket,
                                                 DatabaseContext*,
                                                 CrustaceanParallelRestore,
                                                 CrustaceanCompletion);
uint64_t crustacean_file_finish_parallel_restore(CrustaceanTaskBucket,
                                                 DatabaseContext*,
                                                 CrustaceanRestoreJob,
                                                 int32_t unlocks,
                                                 CrustaceanCompletion);
uint64_t crustacean_file_wait_for_restore(CrustaceanTaskBucket,
                                          DatabaseContext*,
                                          CrustaceanKey tag,
                                          int32_t speaks,
                                          CrustaceanCompletion);
uint64_t crustacean_file_abort_restore(CrustaceanBackupTransaction*, CrustaceanKey tag, CrustaceanCompletion);
uint64_t crustacean_file_abort_restore_for_good(DatabaseContext*, CrustaceanKey tag, CrustaceanCompletion);
uint64_t crustacean_file_describe_restores(CrustaceanTaskBucket,
                                           CrustaceanBackupTransaction*,
                                           CrustaceanKey tag,
                                           CrustaceanCompletion);
uint64_t crustacean_file_describe_backup(CrustaceanTaskBucket,
                                         DatabaseContext*,
                                         CrustaceanKey tag,
                                         int32_t showsErrors,
                                         CrustaceanCompletion);
uint64_t crustacean_file_document_backup(CrustaceanTaskBucket,
                                         DatabaseContext*,
                                         CrustaceanKey tag,
                                         CrustaceanCompletion);
uint64_t crustacean_file_last_restorable(CrustaceanBackupTransaction*,
                                         CrustaceanKey tag,
                                         int32_t snapshot,
                                         CrustaceanCompletion);
uint64_t crustacean_file_submit(CrustaceanTaskBucket,
                                CrustaceanBackupTransaction*,
                                CrustaceanBackupSubmission,
                                CrustaceanCompletion);
uint64_t crustacean_file_submit_restore(CrustaceanTaskBucket,
                                        CrustaceanBackupTransaction*,
                                        CrustaceanRestoreSubmission,
                                        CrustaceanCompletion);
uint64_t crustacean_file_discontinue(CrustaceanTaskBucket,
                                     CrustaceanBackupTransaction*,
                                     CrustaceanKey,
                                     CrustaceanCompletion);
uint64_t crustacean_file_abort(CrustaceanTaskBucket, CrustaceanBackupTransaction*, CrustaceanKey, CrustaceanCompletion);
uint64_t crustacean_file_change_agency(CrustaceanTaskBucket, DatabaseContext*, int32_t, CrustaceanCompletion);
uint64_t crustacean_file_wait(DatabaseContext*, CrustaceanKey, int32_t, int32_t, CrustaceanCompletion);
}
