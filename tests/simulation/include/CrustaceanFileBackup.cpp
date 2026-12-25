#include "CrustaceanFileBackup.h"
#include "fdbclient/BackupAgent.actor.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/ManagementAPI.actor.h"
#include "fdbrpc/simulator.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

using BackupContainerReference = Reference<IBackupContainer>;
extern "C" int32_t crustacean_misbehaves(CrustaceanKey component, uint32_t number, double probability);

bool crustaceanBackupMisbehaves(uint32_t site) {
	return crustacean_misbehaves(toCrustacean("BackupAgentBase"_sr), site, 0) != 0;
}

using BackupFileReference = Reference<IBackupFile>;

static uint64_t encode(const BackupFileReference& file) {
	return reinterpret_cast<uint64_t>(new BackupFileReference(file));
}
static uint64_t encode(const CrustaceanTenants& tenants) {
	return reinterpret_cast<uint64_t>(new CrustaceanTenants(tenants));
}

static Database toDatabase(DatabaseContext* database) {
	return Database(Reference<DatabaseContext>::addRef(database));
}

static CrustaceanFileEncryption toCrustacean(const EncryptionAtRestMode& mode) {
	switch (mode.mode) {
	case EncryptionAtRestMode::DOMAIN_AWARE:
		return CrustaceanFileEncryption::DomainAware;
	case EncryptionAtRestMode::CLUSTER_AWARE:
		return CrustaceanFileEncryption::ClusterAware;
	default:
		return CrustaceanFileEncryption::Off;
	}
}

EncryptionAtRestMode toEncryptionMode(CrustaceanFileEncryption encryption) {
	switch (encryption) {
	case CrustaceanFileEncryption::DomainAware:
		return EncryptionAtRestMode::DOMAIN_AWARE;
	case CrustaceanFileEncryption::ClusterAware:
		return EncryptionAtRestMode::CLUSTER_AWARE;
	case CrustaceanFileEncryption::Off:
		return EncryptionAtRestMode::DISABLED;
	}
	UNREACHABLE();
}

extern "C" {
int32_t crustacean_file_ports() {
	return crustaceanPortsFileTasks();
}
CrustaceanFileKnobs crustacean_file_knobs() {
	return { CLIENT_KNOBS->CORE_VERSIONSPERSECOND,
		     CLIENT_KNOBS->VERSIONS_PER_SECOND,
		     CLIENT_KNOBS->BACKUP_RANGE_MINWAIT,
		     CLIENT_KNOBS->LOG_RANGE_BLOCK_SIZE,
		     CLIENT_KNOBS->TOO_MANY,
		     CLIENT_KNOBS->BACKUP_LOCK_BYTES,
		     CLIENT_KNOBS->VALUE_SIZE_LIMIT + CLIENT_KNOBS->SYSTEM_KEY_SIZE_LIMIT,
		     CLIENT_KNOBS->BACKUP_SHARD_TASK_LIMIT,
		     CLIENT_KNOBS->BACKUP_MAX_LOG_RANGES,
		     CLIENT_KNOBS->BACKUP_RANGEFILE_BLOCK_SIZE,
		     CLIENT_KNOBS->BACKUP_LOGFILE_BLOCK_SIZE,
		     CLIENT_KNOBS->BACKUP_DISPATCH_ADDTASK_SIZE,
		     CLIENT_KNOBS->BACKUP_SNAPSHOT_DISPATCH_INTERVAL_SEC,
		     CLIENT_KNOBS->BACKUP_POLL_PROGRESS_SECONDS,
		     uint32_t(CLIENT_KNOBS->TASKBUCKET_MAX_PRIORITY) };
}
int32_t crustacean_file_read_limit() {
	return g_network->isSimulated() && !g_simulator->speedUpSimulation ? CLIENT_KNOBS->BACKUP_SIMULATED_LIMIT_BYTES
	                                                                   : CLIENT_KNOBS->BACKUP_GET_RANGE_LIMIT_BYTES;
}
void crustacean_file_meet_agent() {
	FileBackupAgent agent;
}
Standalone<StringRef>* crustacean_file_explain(CrustaceanOutcome outcome) {
	return new Standalone<StringRef>(StringRef(std::string(toError(outcome).what())));
}
DatabaseContext* crustacean_file_database_of(CrustaceanBackupTransaction* transaction) {
	return toReadYourWrites(transaction)->getDatabase().getPtr();
}
CrustaceanOperation* crustacean_file_configuration(DatabaseContext* database) {
	return toOperation(guarded([&] {
		return map(getDatabaseConfiguration(toDatabase(database)), [](const DatabaseConfiguration& configuration) {
			return int64_t(toCrustacean(configuration.encryptionAtRestMode)) * 2 +
			       int64_t(configuration.backupWorkerEnabled != 0);
		});
	}));
}
CrustaceanOperation* crustacean_file_enable_workers(DatabaseContext* database) {
	return toOperation(guarded([&] {
		return success(
		    ManagementAPI::changeConfig(toDatabase(database).getReference(), "backup_worker_enabled:=1", true));
	}));
}
CrustaceanOperation* crustacean_file_tenants(DatabaseContext* database) {
	return toOperation(guarded([&] {
		auto tenants =
		    makeReference<TenantEntryCache<Void>>(toDatabase(database), TenantEntryCacheRefreshMode::WATCH);
		return tag(tenants->init(), tenants);
	}));
}
CrustaceanTenants* crustacean_file_tenants_clone(const CrustaceanTenants* tenants) {
	return new CrustaceanTenants(*tenants);
}
void crustacean_file_tenants_drop(CrustaceanTenants* tenants) {
	delete tenants;
}

CrustaceanOutcome crustacean_file_archive_open(CrustaceanKey described) {
	return attempted([&] {
		return new BackupContainerReference(
		    TupleCodec<BackupContainerReference>::unpack(Standalone<StringRef>(toRef(described))));
	});
}
CrustaceanOperation* crustacean_file_archive_create_log(const BackupContainerReference* container,
                                                        int64_t begin,
                                                        int64_t end,
                                                        int64_t blockBytes) {
	return toOperation(guarded([&] { return (*container)->writeLogFile(begin, end, blockBytes); }));
}
CrustaceanOperation* crustacean_file_archive_create_range(const BackupContainerReference* container,
                                                          CrustaceanRangeFileName name) {
	return toOperation(guarded([&] {
		return (*container)->writeRangeFile(name.snapshotBegin, name.filesBefore, name.version, name.blockBytes);
	}));
}
CrustaceanOperation* crustacean_file_archive_conclude(const BackupContainerReference* container,
                                                      CrustaceanSnapshotManifest manifest) {
	std::vector<std::string> files;
	std::vector<std::pair<Key, Key>> ranges;
	for (size_t index = 0; index < manifest.files.count; index++) {
		files.push_back(toRef(manifest.files.first[index]).toString());
	}
	for (size_t index = 0; index < manifest.ranges.count; index++) {
		const CrustaceanSpan& range = manifest.ranges.first[index];
		ranges.emplace_back(Key(toRef(range.begin)), Key(toRef(range.end)));
	}
	return toOperation(guarded([&] {
		return (*container)->writeKeyspaceSnapshotFile(
		    files, ranges, manifest.bytes, IncludeKeyRangeMap(manifest.includesKeyMap != 0));
	}));
}
}
