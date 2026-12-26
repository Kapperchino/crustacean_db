#include "CrustaceanFileBackup.h"
#include "fdbclient/BackupAgent.actor.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/ManagementAPI.actor.h"
#include "fdbclient/RestoreInterface.h"
#include "fdbrpc/simulator.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

using BackupContainerReference = Reference<IBackupContainer>;

using BackupFileReference = Reference<IBackupFile>;

extern Optional<std::string> fileBackupAgentProxy;

static uint64_t encode(const BackupFileReference& file) {
	return reinterpret_cast<uint64_t>(new BackupFileReference(file));
}
static uint64_t encode(const CrustaceanTenants& tenants) {
	return reinterpret_cast<uint64_t>(new CrustaceanTenants(tenants));
}

static uint64_t encode(const Optional<RestorableFileSet>& found) {
	return found.present() ? reinterpret_cast<uint64_t>(new RestorableFileSet(found.get())) : 0;
}

static uint64_t encode(const BackupDescription& account) {
	return reinterpret_cast<uint64_t>(new BackupDescription(account));
}
static Optional<std::string> toOptionalText(CrustaceanReignItems<CrustaceanKey> texts) {
	return texts.count ? Optional<std::string>(toRef(texts.first[0]).toString()) : Optional<std::string>();
}

void simulateBlobFailure();

static void requireWhole(int read, int64_t bytes) {
	if (read != bytes) {
		throw restore_bad_read();
	}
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

extern "C" {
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
		     CLIENT_KNOBS->RESTORE_DISPATCH_ADDTASK_SIZE,
		     CLIENT_KNOBS->RESTORE_DISPATCH_BATCH_SIZE,
		     CLIENT_KNOBS->RESTORE_WRITE_TX_SIZE,
		     CLIENT_KNOBS->RESTORE_RANGES_READ_BATCH,
		     FLOW_KNOBS->PREVENT_FAST_SPIN_DELAY,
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
			return int64_t(toCrustacean(configuration.encryptionAtRestMode)) * 4 +
			       int64_t(configuration.tenantMode == TenantMode::REQUIRED) * 2 +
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
CrustaceanTenants* crustacean_file_tenants_open(DatabaseContext* database) {
	return new CrustaceanTenants(
	    makeReference<TenantEntryCache<Void>>(toDatabase(database), TenantEntryCacheRefreshMode::WATCH));
}
CrustaceanOperation* crustacean_file_tenants_prepare(const CrustaceanTenants* tenants) {
	return toOperation(guarded([&] { return (*tenants)->init(); }));
}
CrustaceanOperation* crustacean_file_tenants_check(const CrustaceanTenants* tenants, CrustaceanKey key) {
	return toOperation(guarded([&]() -> Future<Void> {
		return isSystemKey(toRef(key))
		           ? Future<Void>(Void())
		           : map((*tenants)->getById(TenantAPI::extractTenantIdFromKeyRef(toRef(key))),
		                 [](const Optional<TenantEntryCachePayload<Void>>& tenant) {
			                 ASSERT(tenant.present());
			                 return Void();
		                 });
	}));
}
CrustaceanTenants* crustacean_file_tenants_clone(const CrustaceanTenants* tenants) {
	return new CrustaceanTenants(*tenants);
}
void crustacean_file_tenants_drop(CrustaceanTenants* tenants) {
	delete tenants;
}

CrustaceanOperation* crustacean_file_archive_read(const BackupContainerReference* container, CrustaceanKey name) {
	return toOperation(guarded([&] { return (*container)->readFile(toRef(name).toString()); }));
}
CrustaceanOperation* crustacean_file_archive_restorable(const BackupContainerReference* container,
                                                        CrustaceanRestoreGoal goal) {
	return toOperation(guarded([&] {
		Standalone<VectorRef<KeyRangeRef>> ranges;
		for (size_t index = 0; index < goal.ranges.count; index++) {
			const CrustaceanSpan& range = goal.ranges.first[index];
			ranges.push_back_deep(ranges.arena(), KeyRangeRef(toRef(range.begin), toRef(range.end)));
		}
		return holdWhile(ranges, (*container)->getRestoreSet(goal.version, ranges, goal.logsOnly != 0, goal.begin));
	}));
}
void crustacean_file_archive_place(const BackupContainerReference* container,
                                   CrustaceanCollector<CrustaceanKey> texts) {
	texts(toCrustacean(StringRef((*container)->getURL())));
	if ((*container)->getProxy().present()) {
		texts(toCrustacean(StringRef((*container)->getProxy().get())));
	}
}
CrustaceanOutcome crustacean_file_archive_open_place(CrustaceanBackupPlace place) {
	return attempted([&] {
		return new BackupContainerReference(IBackupContainer::openContainer(
		    toRef(place.url).toString(), toOptionalText(place.proxy), toOptionalText(place.keyFile)));
	});
}
CrustaceanOperation* crustacean_file_archive_describe(const BackupContainerReference* container, int32_t isDeep) {
	return toOperation(guarded([&] { return (*container)->describeBackup(isDeep != 0); }));
}
CrustaceanOperation* crustacean_file_account_date(BackupDescription* account, DatabaseContext* database) {
	return toOperation(guarded([&] { return account->resolveVersionTimes(toDatabase(database)); }));
}
Standalone<StringRef>* crustacean_file_account_text(const BackupDescription* account) {
	return new Standalone<StringRef>(StringRef(account->toString()));
}
int64_t crustacean_file_account_last_restorable(const BackupDescription* account) {
	return account->maxRestorableVersion.orDefault(invalidVersion);
}
int64_t crustacean_file_account_logs_end(const BackupDescription* account) {
	return account->contiguousLogEnd.orDefault(invalidVersion);
}
void crustacean_file_account_drop(BackupDescription* account) {
	delete account;
}
Standalone<StringRef>* crustacean_file_order_text(CrustaceanRestoreOrder order) {
	Key added(toRef(order.added));
	RestoreRequest request(order.index,
	                       toRef(order.tag),
	                       toRef(order.place.url),
	                       toOptionalText(order.place.proxy),
	                       order.version,
	                       KeyRange(KeyRangeRef(toRef(order.range.begin), toRef(order.range.end))),
	                       deterministicRandom()->randomUniqueID(),
	                       added,
	                       toRef(order.removed));
	return new Standalone<StringRef>(restoreRequestValue(request));
}
CrustaceanOutcome crustacean_file_archive_through_proxy(const BackupContainerReference* container) {
	return attempted([&] {
		return new BackupContainerReference(
		    IBackupContainer::openContainer((*container)->getURL(), fileBackupAgentProxy, {}));
	});
}
Standalone<StringRef>* crustacean_file_source_name(IAsyncFile* file) {
	return new Standalone<StringRef>(StringRef(file->getFilename()));
}
CrustaceanOperation* crustacean_file_read_ranges(IAsyncFile* file, int64_t offset, int64_t bytes) {
	return toOperation(guarded([&] {
		Standalone<StringRef> block = makeString(bytes);
		return map(uncancellable(holdWhile(block, file->read(mutateString(block), bytes, offset))), [=](int read) {
			requireWhole(read, bytes);
			simulateBlobFailure();
			return block;
		});
	}));
}
CrustaceanOperation* crustacean_file_read_logs(IAsyncFile* file, int64_t offset, int64_t bytes) {
	return toOperation(guarded([&] {
		Standalone<StringRef> block = makeString(bytes);
		return map(holdWhile(block, file->read(mutateString(block), bytes, offset)), [=](int read) {
			requireWhole(read, bytes);
			return block;
		});
	}));
}
CrustaceanOperation* crustacean_file_tenants_know(const CrustaceanTenants* tenants, int64_t tenant) {
	return toOperation(guarded([&] {
		return map((*tenants)->getById(tenant), [](const Optional<TenantEntryCachePayload<Void>>& found) {
			return int64_t(found.present());
		});
	}));
}
int64_t crustacean_file_restorable_begin(const RestorableFileSet* found) {
	return found->snapshot.beginVersion;
}
void crustacean_file_restorable_files(const RestorableFileSet* found,
                                      CrustaceanCollector<CrustaceanRestorableFile> files) {
	for (const RangeFile& file : found->ranges) {
		files({ file.version, toCrustacean(StringRef(file.fileName)), 1, file.fileSize, file.blockSize, invalidVersion });
	}
	for (const LogFile& file : found->logs) {
		files({ file.beginVersion,
		             toCrustacean(StringRef(file.fileName)),
		             0,
		             file.fileSize,
		             file.blockSize,
		             file.endVersion });
	}
}
void crustacean_file_restorable_drop(RestorableFileSet* found) {
	delete found;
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
