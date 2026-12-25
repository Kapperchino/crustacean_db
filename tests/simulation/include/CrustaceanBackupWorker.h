#pragma once
#include "CrustaceanBackup.h"
#include "fdbclient/BackupAgent.actor.h"
#include "fdbclient/BackupContainer.h"
#include "fdbrpc/Stats.h"
#include "fdbserver/BackupInterface.h"
#include "fdbserver/LogSystem.h"
#include "fdbserver/ServerDBInfo.actor.h"
#include "fdbserver/WorkerInterface.actor.h"

struct CrustaceanGauges {
	int64_t saved, knownCommitted, queued, bufferedBytes, availableBytes;
};

struct CrustaceanGauged {
	const void* context = nullptr;
	CrustaceanGauges (*read)(const void*) = nullptr;
	void (*drop)(const void*) = nullptr;
};

class CrustaceanBackupCluster : NonCopyable {
public:
	CrustaceanBackupCluster(BackupInterface const& interf,
	                        UID const& id,
	                        Reference<AsyncVar<ServerDBInfo> const> const& db,
	                        Future<Version> (*knownCommitted)(Database const&));
	~CrustaceanBackupCluster();

	const BackupInterface interf;
	const UID id;
	const Reference<AsyncVar<ServerDBInfo> const> db;
	Future<Version> (*const knownCommitted)(Database const&);
	const Database database;
	CrustaceanGauged gauged;

private:
	int64_t gauge(int64_t CrustaceanGauges::*field) const {
		return gauged.context ? gauged.read(gauged.context).*field : 0;
	}

	CounterCollection counters;
	Future<Void> logger;
};

struct CrustaceanBackupAssignment {
	CrustaceanBackupUid id;
	CrustaceanBackupTag tag;
	int32_t totalTags;
	int64_t start, end;
	uint64_t recruited, epoch;
};
struct CrustaceanBackupKnobs {
	int64_t lockBytes;
	int32_t rowLimit, blockBytes;
	double uploadSeconds, idlePopSeconds, loggingSeconds;
};
extern "C" {
uint64_t crustacean_backup_serve(CrustaceanBackupCluster*,
                                 DatabaseContext*,
                                 CrustaceanBackupAssignment,
                                 CrustaceanBackupKnobs,
                                 CrustaceanCompletion);
}
