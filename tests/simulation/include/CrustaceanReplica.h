#pragma once
#include "CrustaceanTaskBucket.h"
#include "fdbclient/BackupAgent.actor.h"

struct CrustaceanReplicaKnobs {
	double rangeSeconds, copySeconds, spinSeconds, errorSeconds;
	int64_t lockBytes, shardTasks, batchBytes, crowdedRanges, overcrowdedRanges, blockVersions, hashedVersions,
	    copiedBlockVersions, copiedBlocks, extraBlocks, prefetchedBlocks, readAheadBytes, copyTasks, delayVersions,
	    versionsPerSecond, rowLimit;
	uint32_t highestPriority;
};
struct CrustaceanReplicaSubmission {
	CrustaceanKey tag;
	CrustaceanReignItems<CrustaceanSpan> ranges;
	CrustaceanKey added, removed;
	int32_t stopsWhenDone, locks, preparation;
};
struct CrustaceanReplicaAbort {
	CrustaceanKey tag;
	int32_t isPartial, isCopyOnly, needsDestination;
};
struct CrustaceanReplicaSwitchover {
	CrustaceanKey tag;
	CrustaceanReignItems<CrustaceanSpan> ranges;
	CrustaceanKey added, removed;
	int32_t comparesSites;
};
struct CrustaceanReplicaJob {
	uint64_t part[2];
};
enum class CrustaceanReplicaAwaited : int32_t { Differential, Stopped, Started };

extern "C" {
uint64_t crustacean_replica_submit(CrustaceanTaskBucket,
                                   CrustaceanBackupTransaction*,
                                   CrustaceanReplicaSubmission,
                                   CrustaceanCompletion);
uint64_t crustacean_replica_unlock(CrustaceanTaskBucket,
                                   CrustaceanBackupTransaction*,
                                   CrustaceanKey tag,
                                   CrustaceanCompletion);
uint64_t crustacean_replica_discontinue(CrustaceanTaskBucket,
                                        CrustaceanBackupTransaction*,
                                        CrustaceanKey tag,
                                        CrustaceanCompletion);
uint64_t crustacean_replica_abort(CrustaceanTaskBucket, DatabaseContext*, CrustaceanReplicaAbort, CrustaceanCompletion);
uint64_t crustacean_replica_switch_over(CrustaceanTaskBucket,
                                        CrustaceanTaskBucket reversed,
                                        CrustaceanReplicaSwitchover,
                                        CrustaceanCompletion);
uint64_t crustacean_replica_describe(CrustaceanTaskBucket,
                                     DatabaseContext*,
                                     int32_t errors,
                                     CrustaceanKey tag,
                                     CrustaceanCompletion);
uint64_t crustacean_replica_job(CrustaceanBackupTransaction*,
                                CrustaceanKey tag,
                                int32_t snapshot,
                                CrustaceanCompletion);
uint64_t crustacean_replica_destination(CrustaceanBackupTransaction*,
                                        CrustaceanReplicaJob,
                                        int32_t snapshot,
                                        CrustaceanCompletion);
uint64_t crustacean_replica_state(CrustaceanBackupTransaction*,
                                  CrustaceanReplicaJob,
                                  int32_t snapshot,
                                  CrustaceanCompletion);
uint64_t crustacean_replica_wait(DatabaseContext*,
                                 CrustaceanKey tag,
                                 CrustaceanReplicaAwaited,
                                 CrustaceanCompletion);
uint64_t crustacean_replica_wait_for_upgrade(CrustaceanTaskBucket,
                                             DatabaseContext*,
                                             CrustaceanKey tag,
                                             CrustaceanCompletion);
}

class CrustaceanReplicaSpans {
	std::vector<CrustaceanSpan> spans;
	Standalone<VectorRef<KeyRangeRef>> ranges;

public:
	explicit CrustaceanReplicaSpans(const Standalone<VectorRef<KeyRangeRef>>& ranges) : ranges(ranges) {
		for (const KeyRangeRef& range : this->ranges) {
			spans.push_back({ toCrustacean(range.begin), toCrustacean(range.end) });
		}
	}
	CrustaceanReplicaSpans(const CrustaceanReplicaSpans&) = delete;
	CrustaceanReignItems<CrustaceanSpan> all() const { return spans; }
};

CrustaceanTaskBucket describeReplica(DatabaseBackupAgent*);
Future<UID> toJob(const Future<Value>&);
Future<BackupAgentBase::EnumState> toBackupState(const Future<int64_t>&);
Future<std::string> toText(const Future<Value>&);

inline CrustaceanReplicaJob toCrustaceanJob(UID job) {
	return { { job.first(), job.second() } };
}
