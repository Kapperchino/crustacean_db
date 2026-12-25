#pragma once
#include "CrustaceanBackup.h"
#include "CrustaceanDatabase.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/RestoreWorkerInterface.actor.h"

using CrustaceanRoster = std::map<UID, RestoreWorkerInterface>;

struct CrustaceanReply {
	void* context;
	void (*answer)(void*, double);
	void (*abandon)(void*);
};

template <class Answer, class Convert>
CrustaceanReply toReply(const ReplyPromise<Answer>& reply, Convert convert) {
	struct Pending {
		ReplyPromise<Answer> reply;
		Convert convert;
	};
	return { new Pending{ reply, convert },
		     [](void* context, double value) {
		         std::unique_ptr<Pending> pending(static_cast<Pending*>(context));
		         pending->reply.send(pending->convert(value));
		     },
		     [](void* context) { delete static_cast<Pending*>(context); } };
}

inline CrustaceanReply toCommonReply(const ReplyPromise<RestoreCommonReply>& reply, UID id) {
	return toReply(reply, [id](double repeated) { return RestoreCommonReply(id, repeated != 0); });
}

struct CrustaceanRestoreAsset {
	CrustaceanBackupUid id;
	int64_t begin, end;
	CrustaceanSpan range;
	CrustaceanKey name, added, removed;
	int64_t offset, length;
	int32_t file, partition, batch;
};

inline CrustaceanRestoreAsset toCrustacean(const RestoreAsset& asset) {
	return { toCrustacean(asset.uid),
		     asset.beginVersion,
		     asset.endVersion,
		     { toCrustacean(asset.range.begin), toCrustacean(asset.range.end) },
		     toCrustacean(StringRef(asset.filename)),
		     toCrustacean(asset.addPrefix),
		     toCrustacean(asset.removePrefix),
		     asset.offset,
		     asset.len,
		     asset.fileIndex,
		     asset.partitionId,
		     asset.batchIndex };
}

struct CrustaceanDated {
	int64_t version;
	uint32_t sub;
	int32_t kind;
	CrustaceanKey first, second;
};

struct CrustaceanSample {
	CrustaceanKey key;
	int64_t bytes;
};

struct CrustaceanRoute {
	CrustaceanKey begin;
	CrustaceanBackupUid applier;
};

struct CrustaceanRangeVersion {
	CrustaceanSpan range;
	int64_t version;
};

inline UID toUid(CrustaceanBackupUid id) {
	return UID(id.part[0], id.part[1]);
}

struct CrustaceanRoleKnobs {
	double softMemoryMegabytes = SERVER_KNOBS->FASTRESTORE_MEMORY_THRESHOLD_MB_SOFT;
	double memoryWaitSeconds = SERVER_KNOBS->FASTRESTORE_WAIT_FOR_MEMORY_LATENCY;
	double usageSeconds = SERVER_KNOBS->FASTRESTORE_UPDATE_PROCESS_STATS_INTERVAL;
	double loggingSeconds = SERVER_KNOBS->FASTRESTORE_ROLE_LOGGING_DELAY;
	double targetCpuPercent = SERVER_KNOBS->FASTRESTORE_SCHED_TARGET_CPU_PERCENT;
	double maximumCpuPercent = SERVER_KNOBS->FASTRESTORE_SCHED_MAX_CPU_PERCENT;
	int64_t parallelBatches = SERVER_KNOBS->FASTRESTORE_VB_PARALLELISM;
};

enum class CrustaceanChore : int32_t { RefreshUsage, ReportUsage, ReportProgress };
