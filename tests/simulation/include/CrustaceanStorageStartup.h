#pragma once
#include "CrustaceanFlow.h"

class CrustaceanStorageTransaction : NonCopyable {
public:
	explicit CrustaceanStorageTransaction(StorageServer* data)
	  : data(data), transaction(makeReference<ReadYourWritesTransaction>(data->cx)) {}

	StorageServer* const data;
	const Reference<ReadYourWritesTransaction> transaction;
};

class CrustaceanTenantLoader final : public CrustaceanStorageTransaction {
public:
	using CrustaceanStorageTransaction::CrustaceanStorageTransaction;

	Version version;
	KeyBackedRangeResult<std::pair<int64_t, TenantMapEntry>> entries;
};

extern "C" {
void crustacean_storage_tenant_loader_drop(CrustaceanTenantLoader* self) {
	delete self;
}
CrustaceanOperation* crustacean_storage_tenant_loader_read_version(CrustaceanTenantLoader* self) {
	return awaited(guarded([&]() -> Future<Void> {
		self->transaction->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
		self->transaction->setOption(FDBTransactionOptions::PRIORITY_SYSTEM_IMMEDIATE);
		self->transaction->setOption(FDBTransactionOptions::LOCK_AWARE);
		return store(self->version, self->transaction->getReadVersion());
	}));
}
CrustaceanOperation* crustacean_storage_tenant_loader_read_tenants(CrustaceanTenantLoader* self) {
	return awaited(guarded([&]() -> Future<Void> {
		return store(self->entries,
		             TenantMetadata::tenantMap().getRange(
		                 self->transaction, {}, {}, CLIENT_KNOBS->MAX_TENANTS_PER_CLUSTER + 1));
	}));
}
CrustaceanOutcome crustacean_storage_tenant_loader_adopt(CrustaceanTenantLoader* self) {
	return attempted([&] {
		auto const& results = self->entries.results;
		ASSERT(results.size() <= CLIENT_KNOBS->MAX_TENANTS_PER_CLUSTER && !self->entries.more);
		TraceEvent("InitTenantMap", self->data->thisServerID)
		    .detail("Version", self->version)
		    .detail("NumTenants", results.size());
		for (auto const& [_, entry] : results) {
			self->data->insertTenant(entry, self->version, false);
		}
	});
}
CrustaceanOperation* crustacean_storage_tenant_loader_recover(CrustaceanTenantLoader* self, CrustaceanOutcome fault) {
	return awaited(self->transaction->onError(toError(fault)));
}
uint64_t crustacean_storage_tenant_loader_run(CrustaceanTenantLoader*, CrustaceanCompletion);
}

Future<Void> initTenantMap(StorageServer* data) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_tenant_loader_run(new CrustaceanTenantLoader(data), completion);
	});
}

class CrustaceanOutcast : NonCopyable {
public:
	CrustaceanOutcast(Reference<IClusterConnectionRecord> connRecord, UID id)
	  : id(id), transaction(makeReference<ReadYourWritesTransaction>(
	                Database::createDatabase(connRecord, ApiVersion::LATEST_VERSION))) {}

	const UID id;
	const Reference<ReadYourWritesTransaction> transaction;
};

extern "C" {
void crustacean_storage_outcast_drop(CrustaceanOutcast* self) {
	delete self;
}
CrustaceanOperation* crustacean_storage_outcast_membership(CrustaceanOutcast* self) {
	return awaited(guarded([&]() -> Future<bool> {
		self->transaction->setOption(FDBTransactionOptions::PRIORITY_SYSTEM_IMMEDIATE);
		self->transaction->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
		return canRemoveStorageServer(self->transaction, self->id);
	}));
}
double crustacean_storage_outcast_retry_delay(CrustaceanOutcast*) {
	CODE_PROBE(true,
	           "it's possible that the caller had a transaction in flight that assigned keys to the "
	           "server. Wait for it to reverse its mistake.");
	return SERVER_KNOBS->REMOVE_RETRY_DELAY;
}
void crustacean_storage_outcast_retry(CrustaceanOutcast* self, int32_t attempt) {
	self->transaction->reset();
	TraceEvent("RemoveStorageServerRetrying")
	    .detail("Count", attempt)
	    .detail("ServerID", self->id)
	    .detail("CanRemove", false);
}
CrustaceanOperation* crustacean_storage_outcast_recover(CrustaceanOutcast* self, CrustaceanOutcome fault) {
	return awaited(self->transaction->onError(toError(fault)));
}
void crustacean_storage_outcast_report_failure(CrustaceanOutcast*, CrustaceanOutcome fault) {
	TraceEvent("RemoveStorageServerRetrying").error(toError(fault));
}
uint64_t crustacean_storage_outcast_run(CrustaceanOutcast*, const uint64_t server[2], CrustaceanCompletion);
}

Future<Void> memoryStoreRecover(IKeyValueStore* store,
                                Reference<IClusterConnectionRecord> const& connRecord,
                                UID const& id) {
	const uint64_t server[2] = { id.first(), id.second() };
	return store->getType() != KeyValueStoreType::MEMORY || connRecord.getPtr() == nullptr
	           ? Future<Void>(Never())
	           : CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		             return crustacean_storage_outcast_run(new CrustaceanOutcast(connRecord, id), server, completion);
	             });
}

class CrustaceanLogFolder : NonCopyable {
public:
	explicit CrustaceanLogFolder(std::string folder) : prefix(folder) {
		std::replace(prefix.begin(), prefix.end(), '/', '_');
		prefix.erase(0, prefix.rfind('_', 0) == 0 ? 1 : 0);
	}

	std::string prefix;
};

extern "C" {
void crustacean_storage_log_folder_drop(CrustaceanLogFolder* self) {
	delete self;
}
double crustacean_storage_log_folder_interval(CrustaceanLogFolder*) {
	return SERVER_KNOBS->STORAGE_ROCKSDB_LOG_CLEAN_UP_DELAY;
}
CrustaceanOutcome crustacean_storage_log_folder_clean(CrustaceanLogFolder* self) {
	return attempted([&] {
		TraceEvent("CleanUpRocksDBLogs").detail("LogPrefix", self->prefix);
		for (auto const& file : platform::listFiles(SERVER_KNOBS->LOG_DIRECTORY)) {
			const std::string path = joinPath(SERVER_KNOBS->LOG_DIRECTORY, file);
			if (file.find(self->prefix) != std::string::npos &&
			    now() - fileModifiedTime(path) > SERVER_KNOBS->STORAGE_ROCKSDB_LOG_TTL) {
				deleteFile(path);
				TraceEvent("DeleteRocksDBLog").detail("FileName", file);
			}
		}
	});
}
void crustacean_storage_log_folder_report_failure(CrustaceanLogFolder*, CrustaceanOutcome fault) {
	TraceEvent(SevError, "RocksDBLogCleanerError").errorUnsuppressed(toError(fault));
}
uint64_t crustacean_storage_log_folder_run(CrustaceanLogFolder*, const uint64_t server[2], CrustaceanCompletion);
}

Future<Void> rocksdbLogCleaner(StorageServer* data, std::string const& folder) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_log_folder_run(new CrustaceanLogFolder(folder), server, completion);
	});
}

class CrustaceanRegistrar : NonCopyable {
public:
	CrustaceanRegistrar(StorageServer* data, StorageServerInterface const& interface, Optional<Future<Void>> admission)
	  : data(data), interface(interface), admission(admission) {}

	StorageServer* const data;
	StorageServerInterface interface;
	const Optional<Future<Void>> admission;
	EncryptionAtRestMode encryption;
	std::unique_ptr<Transaction> transaction;
	Future<Void> proxiesChanged;
	Reference<CommitProxyInfo> proxies;
	GetStorageServerRejoinInfoReply info;
	Reference<ReadYourWritesTransaction> testing;
	KeyBackedMap<UID, UID> partners{ tssMappingKeys.begin };
	Optional<Value> pairTag;
};

extern "C" {
void crustacean_storage_registrar_drop(CrustaceanRegistrar* self) {
	delete self;
}
CrustaceanOperation* crustacean_storage_registrar_admission(CrustaceanRegistrar* self) {
	return self->admission.present() ? awaited(self->admission.get()) : nullptr;
}
void crustacean_storage_registrar_accept_requests(CrustaceanRegistrar* self) {
	self->interface.startAcceptingRequests();
}
void crustacean_storage_registrar_refuse_requests(CrustaceanRegistrar* self) {
	self->interface.stopAcceptingRequests();
}
uint32_t crustacean_storage_registrar_is_testing(CrustaceanRegistrar* self) {
	return self->data->isTss();
}
CrustaceanOutcome crustacean_storage_registrar_prepare(CrustaceanRegistrar* self) {
	return attempted([&] {
		if (self->data->isTss()) {
			self->testing = makeReference<ReadYourWritesTransaction>(self->data->cx);
		} else {
			self->transaction = std::make_unique<Transaction>();
		}
		ASSERT(self->interface.isTss() == self->data->isTss());
	});
}
CrustaceanOperation* crustacean_storage_registrar_learn_encryption(CrustaceanRegistrar* self) {
	return awaited(store(self->encryption, self->data->storage.encryptionMode()));
}
void crustacean_storage_registrar_open(CrustaceanRegistrar* self) {
	*self->transaction = Transaction(self->data->cx);
}
void crustacean_storage_registrar_follow_proxies(CrustaceanRegistrar* self) {
	self->proxiesChanged = self->data->db->onChange();
	self->proxies = makeReference<CommitProxyInfo>(self->data->db->get().client.commitProxies);
}
CrustaceanOperation* crustacean_storage_registrar_proxies_changed(CrustaceanRegistrar* self) {
	return awaited(self->proxiesChanged);
}
CrustaceanOperation* crustacean_storage_registrar_ask(CrustaceanRegistrar* self) {
	return awaited(guarded([&]() -> Future<Void> {
		return self->proxies->size()
		           ? store(self->info,
		                   basicLoadBalance(self->proxies,
		                                    &CommitProxyInterface::getStorageServerRejoinInfo,
		                                    GetStorageServerRejoinInfoRequest(self->interface.id(),
		                                                                      self->interface.locality.dcId())))
		           : Future<Void>(Never());
	}));
}
CrustaceanOutcome crustacean_storage_registrar_check_encryption(CrustaceanRegistrar* self) {
	return attempted([&] {
		if (self->info.encryptMode != self->encryption) {
			TraceEvent(SevWarnAlways, "SSEncryptModeMismatch", self->data->thisServerID)
			    .detail("StorageEncryptionMode", self->encryption)
			    .detail("ClusterEncryptionMode", self->info.encryptMode);
			throw encrypt_mode_mismatch();
		}
	});
}
CrustaceanOutcome crustacean_storage_registrar_propose(CrustaceanRegistrar* self) {
	return attempted([&] {
		Transaction& tr = *self->transaction;
		StorageServerInterface const& ssi = self->interface;
		GetStorageServerRejoinInfoReply const& rep = self->info;
		tr.reset();
		tr.setOption(FDBTransactionOptions::PRIORITY_SYSTEM_IMMEDIATE);
		tr.setOption(FDBTransactionOptions::LOCK_AWARE);
		tr.setVersion(rep.version);
		tr.addReadConflictRange(singleKeyRange(serverListKeyFor(ssi.id())));
		tr.addReadConflictRange(singleKeyRange(serverTagKeyFor(ssi.id())));
		tr.addReadConflictRange(serverTagHistoryRangeFor(ssi.id()));
		tr.addReadConflictRange(singleKeyRange(tagLocalityListKeyFor(ssi.locality.dcId())));
		tr.set(serverListKeyFor(ssi.id()), serverListValue(ssi));
		if (rep.newLocality) {
			tr.addReadConflictRange(tagLocalityListKeys);
			tr.set(tagLocalityListKeyFor(ssi.locality.dcId()), tagLocalityListValue(rep.newTag.get().locality));
		}
		if (rep.newTag.present()) {
			const KeyRange conflictRange = singleKeyRange(serverTagConflictKeyFor(rep.newTag.get()));
			tr.addReadConflictRange(conflictRange);
			tr.addWriteConflictRange(conflictRange);
			tr.setOption(FDBTransactionOptions::FIRST_IN_BATCH);
			tr.set(serverTagKeyFor(ssi.id()), serverTagValue(rep.newTag.get()));
			tr.atomicOp(
			    serverTagHistoryKeyFor(ssi.id()), serverTagValue(rep.tag), MutationRef::SetVersionstampedKey);
		}
		if (rep.history.size() && rep.history.back().first < self->data->version.get()) {
			tr.clear(serverTagHistoryRangeBefore(ssi.id(), self->data->version.get()));
		}
	});
}
CrustaceanOperation* crustacean_storage_registrar_commit(CrustaceanRegistrar* self) {
	return awaited(self->testing.isValid() ? self->testing->commit() : self->transaction->commit());
}
uint32_t crustacean_storage_registrar_adopt(CrustaceanRegistrar* self) {
	StorageServer* data = self->data;
	GetStorageServerRejoinInfoReply const& rep = self->info;
	data->history = rep.history;
	if (rep.newTag.present()) {
		data->tag = rep.newTag.get();
		data->history.insert(data->history.begin(),
		                     std::make_pair(self->transaction->getCommittedVersion(), rep.tag));
	} else {
		data->tag = rep.tag;
	}
	data->allHistory = data->history;
	TraceEvent("SSTag", data->thisServerID).detail("MyTag", data->tag.toString());
	for (auto it : data->history) {
		TraceEvent("SSHistory", data->thisServerID).detail("Ver", it.first).detail("Tag", it.second.toString());
	}
	return data->history.size() > 0;
}
void crustacean_storage_registrar_report_restart(CrustaceanRegistrar* self) {
	TraceEvent("SSHistoryReboot", self->data->thisServerID).log();
}
CrustaceanOperation* crustacean_storage_registrar_read_pair_tag(CrustaceanRegistrar* self) {
	return awaited(guarded([&]() -> Future<Void> {
		self->testing->reset();
		self->testing->setOption(FDBTransactionOptions::ACCESS_SYSTEM_KEYS);
		self->testing->setOption(FDBTransactionOptions::PRIORITY_SYSTEM_IMMEDIATE);
		self->testing->setOption(FDBTransactionOptions::LOCK_AWARE);
		return store(self->pairTag, self->testing->get(serverTagKeyFor(self->data->tssPairID.get())));
	}));
}
CrustaceanOutcome crustacean_storage_registrar_propose_testing(CrustaceanRegistrar* self) {
	return attempted([&] {
		StorageServer* data = self->data;
		if (!self->pairTag.present()) {
			CODE_PROBE(true, "Race where tss was down, pair was removed, tss starts back up");
			TraceEvent("StorageServerWorkerRemoved", data->thisServerID).detail("Reason", "TssPairMissing");
			throw worker_removed();
		}
		const Key listKey = serverListKeyFor(self->interface.id());
		self->testing->addReadConflictRange(singleKeyRange(listKey));
		self->testing->set(listKey, serverListValue(self->interface));
		if (!data->isTSSInQuarantine()) {
			self->partners.set(self->testing, data->tssPairID.get(), self->interface.id());
		}
	});
}
void crustacean_storage_registrar_adopt_pair_tag(CrustaceanRegistrar* self) {
	self->data->tag = decodeServerTagValue(self->pairTag.get());
}
CrustaceanOperation* crustacean_storage_registrar_recover(CrustaceanRegistrar* self, CrustaceanOutcome fault) {
	const Error error = toError(fault);
	return awaited(self->testing.isValid() ? self->testing->onError(error) : self->transaction->onError(error));
}
uint64_t crustacean_storage_registrar_run(CrustaceanRegistrar*, const uint64_t server[2], CrustaceanCompletion);
}

Future<Void> storageInterfaceRegistration(StorageServer* data,
                                          StorageServerInterface const& interface,
                                          Optional<Future<Void>> const& admission) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_registrar_run(
		    new CrustaceanRegistrar(data, interface, admission), server, completion);
	});
}

enum class CrustaceanStartupStep : uint32_t {
	StorageOpened,
	StorageCommitted,
	EncryptionKnown,
	ServerAdded,
	TenantsKnown,
	ServerDurable,
	Recruited
};

class CrustaceanStorageLife : NonCopyable {
public:
	CrustaceanStorageLife(IKeyValueStore* persistentData,
	                      StorageServerInterface const& interface,
	                      Reference<AsyncVar<ServerDBInfo> const> const& db)
	  : persistentData(persistentData), interface(interface), self(persistentData, db, interface) {}
	virtual ~CrustaceanStorageLife() = default;

	virtual void abandon() = 0;

	void adoptFolder(std::string const& folder) {
		self.folder = folder;
		self.checkpointFolder = joinPath(folder, serverCheckpointFolder);
		self.fetchedCheckpointFolder = joinPath(folder, fetchedCheckpointFolder);
	}
	void adoptServerKeys() {
		self.sk = serverKeysPrefixFor(self.tssPairID.present() ? self.tssPairID.get() : self.thisServerID)
		              .withPrefix(systemKeys.begin);
	}

	IKeyValueStore* const persistentData;
	StorageServerInterface interface;
	StorageServer self;
	CrustaceanCoreRequests requests;
	Future<Void> serving;
};

class CrustaceanNewStorage final : public CrustaceanStorageLife {
public:
	CrustaceanNewStorage(IKeyValueStore* persistentData,
	                     StorageServerInterface const& interface,
	                     Tag seedTag,
	                     Version startVersion,
	                     Version tssSeedVersion,
	                     ReplyPromise<InitializeStorageReply> recruitReply,
	                     Reference<AsyncVar<ServerDBInfo> const> const& db,
	                     std::string const& folder)
	  : CrustaceanStorageLife(persistentData, interface, db), seedTag(seedTag), tssSeedVersion(tssSeedVersion),
	    recruitReply(recruitReply) {
		self.shardAware = persistentData->shardAware();
		self.initialClusterVersion = startVersion;
		if (interface.isTss()) {
			self.setTssPair(interface.tssPairID.get());
		}
		report("4.StartInit");
		adoptServerKeys();
		adoptFolder(folder);
		self.actors.add(rocksdbLogCleaner(&self, folder));
	}

	void report(const char* step) {
		TraceEvent("StorageServerInitProgress", interface.id())
		    .detail("EngineType", self.storage.getKeyValueStoreType().toString())
		    .detail("Step", step);
	}
	void abandon() override {
		if (!recruitReply.isSet()) {
			recruitReply.sendError(recruitment_failed());
		}
		self.ssLock->halt();
		self.moveInShards.clear();
	}

	const Tag seedTag;
	const Version tssSeedVersion;
	ReplyPromise<InitializeStorageReply> recruitReply;
	std::pair<Version, Tag> membership;
};

class CrustaceanKnownStorage final : public CrustaceanStorageLife {
public:
	CrustaceanKnownStorage(IKeyValueStore* persistentData,
	                       StorageServerInterface const& interface,
	                       Reference<AsyncVar<ServerDBInfo> const> const& db,
	                       std::string const& folder,
	                       Promise<Void> recovered,
	                       Reference<IClusterConnectionRecord> connRecord)
	  : CrustaceanStorageLife(persistentData, interface, db), recovered(recovered), connRecord(connRecord) {
		adoptFolder(folder);
		if (!directoryExists(self.checkpointFolder)) {
			TraceEvent(SevWarnAlways, "SSRebootCheckpointDirNotExists", self.thisServerID);
			platform::createDirectory(self.checkpointFolder);
		}
		if (!directoryExists(self.fetchedCheckpointFolder)) {
			TraceEvent(SevWarnAlways, "SSRebootFetchedCheckpointDirNotExists", self.thisServerID);
			platform::createDirectory(self.fetchedCheckpointFolder);
		}
		self.actors.add(rocksdbLogCleaner(&self, folder));
	}

	void announceRecovery() {
		if (recovered.canBeSet()) {
			recovered.send(Void());
		}
	}
	void abandon() override {
		self.ssLock->halt();
		if (self.byteSampleRecovery.isValid()) {
			self.byteSampleRecovery.cancel();
		}
		announceRecovery();
	}

	Promise<Void> recovered;
	const Reference<IClusterConnectionRecord> connRecord;
	Future<Void> announced;
};

static CrustaceanNewStorage& asNew(CrustaceanStorageLife* life) {
	return static_cast<CrustaceanNewStorage&>(*life);
}
static CrustaceanKnownStorage& asKnown(CrustaceanStorageLife* life) {
	return static_cast<CrustaceanKnownStorage&>(*life);
}

extern "C" {
void crustacean_storage_life_drop(CrustaceanStorageLife* life) {
	delete life;
}
CrustaceanOperation* crustacean_storage_life_open_storage(CrustaceanStorageLife* life) {
	return awaited(guarded([&] { return life->self.storage.init(); }));
}
CrustaceanOperation* crustacean_storage_life_commit_storage(CrustaceanStorageLife* life) {
	return awaited(guarded([&] { return life->self.storage.commit(); }));
}
void crustacean_storage_life_count_commit(CrustaceanStorageLife* life) {
	++life->self.counters.kvCommits;
}
CrustaceanOperation* crustacean_storage_life_learn_encryption(CrustaceanStorageLife* life) {
	return awaited(guarded([&] {
		return map(life->self.storage.encryptionMode(), [life](EncryptionAtRestMode const& mode) {
			life->self.encryptionMode = mode;
			return Void();
		});
	}));
}
void crustacean_storage_life_register(CrustaceanStorageLife* life) {
	life->self.interfaceRegistered = storageInterfaceRegistration(
	    &life->self, life->interface, life->self.registerInterfaceAcceptingRequests.getFuture());
}
CrustaceanOperation* crustacean_storage_life_serve(CrustaceanStorageLife* life) {
	life->serving = storageServerCore(&life->self, life->interface, life->requests);
	return awaited(life->serving);
}
void crustacean_storage_life_abandon(CrustaceanStorageLife* life) {
	life->abandon();
}
void crustacean_storage_life_shut_down(CrustaceanStorageLife* life) {
	life->self.shuttingDown = true;
	life->self.addShard(ShardInfo::newNotAssigned(allKeys));
}
void crustacean_storage_life_dispose_storage(CrustaceanStorageLife* life, CrustaceanOutcome fault) {
	TraceEvent("KVSRemoved", life->self.thisServerID).detail("Reason", toError(fault).name());
	life->persistentData->dispose();
}
void crustacean_storage_life_close_storage(CrustaceanStorageLife* life) {
	life->persistentData->close();
}
void crustacean_storage_life_report_end(CrustaceanStorageLife* life, CrustaceanOutcome fault) {
	TraceEvent("StorageServerTerminated", life->self.thisServerID).errorUnsuppressed(toError(fault));
}
void crustacean_storage_life_stop_serving(CrustaceanStorageLife* life) {
	life->serving.cancel();
	life->self.actors = ActorCollection(false);
}
void crustacean_storage_life_release_requests(CrustaceanStorageLife* life) {
	life->requests = CrustaceanCoreRequests();
}

void crustacean_storage_life_report(CrustaceanStorageLife* life, CrustaceanStartupStep step) {
	switch (step) {
	case CrustaceanStartupStep::StorageOpened:
		return asNew(life).report("5.StorageInited");
	case CrustaceanStartupStep::StorageCommitted:
		return asNew(life).report("6.StorageCommitted");
	case CrustaceanStartupStep::EncryptionKnown:
		return asNew(life).report("7.EncryptionMode");
	case CrustaceanStartupStep::ServerAdded:
		return asNew(life).report("8.StorageServerAdded");
	case CrustaceanStartupStep::TenantsKnown:
		return asNew(life).report("9.TenantMapInited");
	case CrustaceanStartupStep::ServerDurable:
		return asNew(life).report("10.NewStorageServerDurable");
	case CrustaceanStartupStep::Recruited:
		return asNew(life).report("11.RecruitReplied");
	}
}
CrustaceanOutcome crustacean_storage_life_create_folders(CrustaceanNewStorage* life) {
	return attempted([&] {
		platform::createDirectory(life->self.checkpointFolder);
		platform::createDirectory(life->self.fetchedCheckpointFolder);
	});
}
uint32_t crustacean_storage_life_is_recruited(CrustaceanStorageLife* life) {
	return asNew(life).seedTag == invalidTag;
}
void crustacean_storage_life_accept_requests(CrustaceanNewStorage* life) {
	life->interface.startAcceptingRequests();
	life->self.registerInterfaceAcceptingRequests.send(Void());
}
CrustaceanOperation* crustacean_storage_life_join(CrustaceanStorageLife* life) {
	return awaited(store(asNew(life).membership, addStorageServer(asNew(life).self.cx, asNew(life).interface)));
}
void crustacean_storage_life_adopt_membership(CrustaceanNewStorage* life) {
	life->self.tag = life->membership.second;
	life->self.setInitialVersion(life->interface.isTss() ? life->tssSeedVersion : life->membership.first - 1);
}
CrustaceanOperation* crustacean_storage_life_load_tenants(CrustaceanStorageLife* life) {
	return awaited(initTenantMap(&asNew(life).self));
}
void crustacean_storage_life_adopt_seed(CrustaceanNewStorage* life) {
	life->self.tag = life->seedTag;
}
void crustacean_storage_life_make_durable(CrustaceanStorageLife* life) {
	asNew(life).self.storage.makeNewStorageServerDurable(asNew(life).self.shardAware);
}
void crustacean_storage_life_answer_recruiter(CrustaceanNewStorage* life) {
	StorageServerInterface const& ssi = life->interface;
	TraceEvent("StorageServerInit", ssi.id())
	    .detail("EngineType", life->self.storage.getKeyValueStoreType().toString())
	    .detail("Version", life->self.version.get())
	    .detail("SeedTag", life->seedTag.toString())
	    .detail("TssPair", ssi.isTss() ? ssi.tssPairID.get().toString() : "");
	InitializeStorageReply reply;
	reply.interf = ssi;
	reply.addedVersion = life->self.version.get();
	life->recruitReply.send(reply);
	life->self.byteSampleRecovery = Void();
}
uint64_t crustacean_storage_life_run_new(CrustaceanStorageLife*, const uint64_t server[2], CrustaceanCompletion);

void crustacean_storage_life_report_restart(CrustaceanStorageLife* life) {
	TraceEvent("StorageServerRebootStart", asKnown(life).self.thisServerID).log();
}
CrustaceanOperation* crustacean_storage_life_never_belonged(CrustaceanKnownStorage* life) {
	return awaited(memoryStoreRecover(life->persistentData, life->connRecord, life->self.thisServerID));
}
void crustacean_storage_life_report_disposal(CrustaceanStorageLife* life) {
	TraceEvent("DisposeStorageServer", asKnown(life).self.thisServerID).log();
}
CrustaceanOperation* crustacean_storage_life_recollect(CrustaceanKnownStorage* life) {
	return awaited(life->self.storage.restoreDurableState());
}
void crustacean_storage_life_announce_recovery(CrustaceanStorageLife* life) {
	asKnown(life).announceRecovery();
}
CrustaceanOutcome crustacean_storage_life_adopt_identity(CrustaceanKnownStorage* life, double elapsed) {
	return attempted([&] {
		StorageServer& self = life->self;
		TraceEvent("SSTimeRestoreDurableState", self.thisServerID).detail("TimeTaken", elapsed);
		ASSERT(life->interface.isTss() == self.isTss());
		if (life->interface.isTss()) {
			life->interface.tssPairID = self.tssPairID.get();
		}
		ASSERT(self.thisServerID == life->interface.id());
		life->adoptServerKeys();
		TraceEvent("StorageServerReboot", self.thisServerID).detail("Version", self.version.get());
	});
}
void crustacean_storage_life_announce(CrustaceanStorageLife* life) {
	asKnown(life).announced = storageInterfaceRegistration(&asKnown(life).self, asKnown(life).interface, {});
}
CrustaceanOperation* crustacean_storage_life_announced(CrustaceanKnownStorage* life) {
	return awaited(life->announced);
}
void crustacean_storage_life_report_serving(CrustaceanStorageLife* life, double elapsed) {
	TraceEvent("StorageServerStartingCore", asKnown(life).self.thisServerID).detail("TimeTaken", elapsed);
}
uint64_t crustacean_storage_life_run_known(CrustaceanStorageLife*, const uint64_t server[2], CrustaceanCompletion);
}

Future<Void> storageServer(IKeyValueStore* const& persistentData,
                           StorageServerInterface const& interface,
                           Tag const& seedTag,
                           Version const& startVersion,
                           Version const& tssSeedVersion,
                           ReplyPromise<InitializeStorageReply> const& recruitReply,
                           Reference<AsyncVar<ServerDBInfo> const> const& db,
                           std::string const& folder) {
	const uint64_t server[2] = { interface.id().first(), interface.id().second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_life_run_new(new CrustaceanNewStorage(persistentData,
		                                                                interface,
		                                                                seedTag,
		                                                                startVersion,
		                                                                tssSeedVersion,
		                                                                recruitReply,
		                                                                db,
		                                                                folder),
		                                       server,
		                                       completion);
	});
}

Future<Void> storageServer(IKeyValueStore* const& persistentData,
                           StorageServerInterface const& interface,
                           Reference<AsyncVar<ServerDBInfo> const> const& db,
                           std::string const& folder,
                           Promise<Void> const& recovered,
                           Reference<IClusterConnectionRecord> const& connRecord) {
	const uint64_t server[2] = { interface.id().first(), interface.id().second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_life_run_known(
		    new CrustaceanKnownStorage(persistentData, interface, db, folder, recovered, connRecord),
		    server,
		    completion);
	});
}
