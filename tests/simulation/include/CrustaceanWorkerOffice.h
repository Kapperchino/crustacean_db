#pragma once
#include "CrustaceanChore.h"

struct CrustaceanWorkerOffice;

enum class CrustaceanWorkerCall : uint32_t {
	DatabaseInfo,
	Reboot,
	FailureInjection,
	Profiler,
	Master,
	DataDistributor,
	Ratekeeper,
	ConsistencyScan,
	BlobManager,
	BlobMigrator,
	Backup,
	EncryptKeyProxy,
	LogServer,
	Storage,
	BlobWorker,
	CommitProxy,
	GrvProxy,
	Resolver,
	LogRouter,
	CoordinationPing,
	LoggingRate,
	EventLog,
	TraceBatch,
	StoresOnDisk,
	Monitoring,
	Snapshot,
	Failure,
	Errors
};
enum class CrustaceanWorkerSingleton : uint32_t {
	DataDistributor,
	Ratekeeper,
	ConsistencyScan,
	BlobManager,
	BlobMigrator,
	EncryptKeyProxy
};
enum class CrustaceanWorkerRecruit : uint32_t { Master, CommitProxy, GrvProxy, Resolver, LogRouter };
struct CrustaceanWorkerIncumbent {
	CrustaceanOutcome outcome;
	int32_t standing;
};
struct CrustaceanWorkerSurvey {
	CrustaceanOutcome outcome;
	size_t stores;
};
struct CrustaceanProfileVisitor {
	void* context;
	void (*visit)(void* context, CrustaceanKey path);
};

extern "C" uint64_t crustacean_worker_office_hold(CrustaceanWorkerOffice*,
                                                  const uint64_t worker[2],
                                                  CrustaceanCompletion);

template <class Interface, class Request>
struct CrustaceanWorkerSeat {
	const Reference<AsyncVar<Optional<Interface>>> holder{ new AsyncVar<Optional<Interface>>() };
	Optional<Request> request;
	Optional<Interface> proposed;
};

static Future<Void> workerHandleErrors(FutureStream<ErrorInfo> errors) {
	return crustaceanCounter(errors, [](const ErrorInfo& ended) {
		const CrustaceanWorkerVerdict verdict = crustaceanWorkerVerdict(ended.role, ended.error);
		endRole(ended.role, ended.id, "Error", verdict.expected, verdict.error);
		if (verdict.stopsWorker) {
			throw verdict.error;
		}
	});
}

struct CrustaceanWorkerOffice : NonCopyable {
	struct Terms {
		Reference<IClusterConnectionRecord> record;
		Reference<AsyncVar<Optional<ClusterControllerFullInterface>> const> controller;
		LocalityData locality;
		Reference<AsyncVar<ClusterControllerPriorityInfo>> priority;
		ProcessClass initialClass;
		std::string folder;
		int64_t memoryLimit;
		std::string metricsConnFile, metricsPrefix;
		int64_t memoryProfileThreshold;
		std::string coordFolder, whitelistBinPaths;
		Reference<AsyncVar<ServerDBInfo>> dbInfo;
		ConfigBroadcastInterface configBroadcastInterface;
		Reference<ConfigNode> configNode;
		Reference<LocalConfiguration> localConfig;
		Reference<AsyncVar<Optional<UID>>> clusterId;
		bool isUrgentConsistencyCheck;
	};
	typedef std::pair<int64_t, BlobManagerInterface> BlobManagerTerm;

	explicit CrustaceanWorkerOffice(const Terms& from) : terms(from) {
		interf.initEndpoints();
		if (FLOW_KNOBS->ENABLE_CHAOS_FEATURES) {
			TraceEvent(SevInfo, "ChaosFeaturesEnabled");
			chaosMetrics = chaosMetricsLogger();
		}
		terms.folder = abspath(terms.folder);
	}

	void employ(const Role& role, const UID& id, const Future<Void>& process) {
		errorForwarders.add(forwardError(errors, role, id, process));
	}
	void logMetricsTo(const Database& database) {
		metricsLogger = runMetrics(database, KeyRef(terms.metricsPrefix));
		database->globalConfig->trigger(samplingFrequency, samplingProfilerUpdateFrequency);
	}

	Terms terms;
	PromiseStream<ErrorInfo> errors;
	CrustaceanWorkerSeat<DataDistributorInterface, InitializeDataDistributorRequest> dataDistributor;
	CrustaceanWorkerSeat<RatekeeperInterface, InitializeRatekeeperRequest> ratekeeper;
	const Reference<AsyncVar<Optional<BlobManagerTerm>>> blobManager{ new AsyncVar<Optional<BlobManagerTerm>>() };
	CrustaceanWorkerSeat<BlobMigratorInterface, InitializeBlobMigratorRequest> blobMigrator;
	UID latestBlobManager;
	CrustaceanWorkerSeat<EncryptKeyProxyInterface, InitializeEncryptKeyProxyRequest> encryptKeyProxy;
	CrustaceanWorkerSeat<ConsistencyScanInterface, InitializeConsistencyScanRequest> consistencyScan;
	Future<Void> handleErrors = workerHandleErrors(errors.getFuture());
	ActorCollection errorForwarders{ false };
	Future<Void> monitoring = Void();
	Promise<Void> restoredStoresReboot, recruitedStoresReboot;
	ActorCollection filesClosed{ true };
	Promise<Void> stopping;
	WorkerCache<InitializeStorageReply> storageCache;
	Future<Void> metricsLogger, chaosMetrics;
	const Reference<AsyncVar<bool>> degraded = FlowTransport::transport().getDegraded();
	std::map<SharedLogsKey, std::vector<SharedLogsValue>> sharedLogs;
	const Reference<AsyncVar<UID>> activeSharedLog{ new AsyncVar<UID>() };
	WorkerCache<InitializeBackupReply> backupCache;
	Future<Void> blobWorker = Void();
	WorkerSnapshots snapshots{ abspath(terms.folder), abspath(terms.coordFolder) };
	WorkerInterface interf{ terms.locality };
	std::set<std::pair<UID, KeyValueStoreType>> runningStorages;
	std::unordered_map<UID, StorageDiskCleaner> storageCleaners;
	const Reference<AsyncVar<std::set<std::string>>> issues{ new AsyncVar<std::set<std::string>>() };
	Future<Void> updateClusterId;
	const Reference<AsyncVar<bool>> primaryHealthCheck = makeReference<AsyncVar<bool>>(false);
	std::vector<Future<Void>> recoveries;
	std::vector<DiskStore> stores;
	bool validatesFiles = false;

	Optional<UpdateServerDBInfoRequest> info;
	Optional<RebootRequest> reboot;
	Reference<IAsyncFile> marker;
	Optional<SetFailureInjection> injection;
	Optional<ProfilerRequest> profiler;
	std::string profileOutput;
	Optional<RecruitMasterRequest> master;
	Optional<InitializeBlobManagerRequest> blobManagerRequest;
	Optional<BlobManagerInterface> proposedBlobManager;
	Optional<InitializeBackupRequest> backup;
	Optional<InitializeTLogRequest> log;
	Optional<InitializeStorageRequest> storage;
	std::unique_ptr<CrustaceanWorkerConsidered> considered;
	Optional<InitializeBlobWorkerRequest> blobWorkerRequest;
	Optional<InitializeCommitProxyRequest> commitProxy;
	Optional<InitializeGrvProxyRequest> grvProxy;
	Optional<InitializeResolverRequest> resolver;
	Optional<InitializeLogRouterRequest> logRouter;
	Optional<CoordinationPingMessage> ping;
	Optional<SetMetricsLogRateRequest> loggingRate;
	Optional<EventLogRequest> eventLog;
	Optional<TraceBatchDumpRequest> traceBatch;
	Optional<DiskStoreRequest> storesOnDisk;
	Optional<WorkerSnapRequest> snapshot, latestSnapshot;
};

template <class Request>
static Request workerTaken(Optional<Request>& slot) {
	return std::exchange(slot, Optional<Request>()).get();
}
template <class Request>
static CrustaceanOperation* workerNext(const RequestStream<Request>& stream, Optional<Request>& slot) {
	return new CrustaceanIncoming<Request>(stream.getFuture(), slot);
}

struct CrustaceanWorkerLineage {
	explicit CrustaceanWorkerLineage(ProcessClass::ClusterRole role) {
		getCurrentLineage()->modify(&RoleLineage::role) = role;
	}

	LocalLineage lineage;
};

template <class Seat>
static void proposeSeat(const CrustaceanWorkerOffice& office, Seat& seat) {
	std::decay_t<decltype(seat.proposed.get())> recruited(office.terms.locality, seat.request.get().reqId);
	recruited.initEndpoints();
	seat.proposed = recruited;
}
template <class Seat>
static int32_t standingOf(const Seat& seat) {
	return seat.holder->get().present() ? 1 : 0;
}
template <class Seat, class Start>
static void installSeat(CrustaceanWorkerOffice& office,
                        Seat& seat,
                        const Role& role,
                        ProcessClass::ClusterRole clusterRole,
                        Start start) {
	const CrustaceanWorkerLineage lineage(clusterRole);
	const auto recruited = seat.proposed.get();
	const decltype(seat.proposed) nobody;
	startRole(role, recruited.id(), office.interf.id());
	office.employ(role, recruited.id(), setWhenDoneOrError(start(recruited), seat.holder, nobody));
	seat.holder->set(seat.proposed);
}
template <class Seat>
static void answerSeat(Seat& seat, const char* event, const char* label) {
	const auto request = workerTaken(seat.request);
	const auto recruited = workerTaken(seat.proposed);
	TraceEvent(event, request.reqId).detail(label, recruited.id());
	request.reply.send(recruited);
}

extern "C" {
void crustacean_worker_office_drop(CrustaceanWorkerOffice* office) {
	delete office;
}
int32_t crustacean_worker_office_metrics_target(CrustaceanWorkerOffice* office) {
	return office->terms.metricsPrefix.empty() ? 0 : office->terms.metricsConnFile.empty() ? 1 : 2;
}
void crustacean_worker_office_log_to_trace_files(CrustaceanWorkerOffice* office) {
	office->metricsLogger = runMetrics();
}
void crustacean_worker_office_log_to_own_cluster(CrustaceanWorkerOffice* office) {
	const LockAware lockAware = office->terms.metricsPrefix[0] == '\xff' ? LockAware::True : LockAware::False;
	office->logMetricsTo(openDBOnServer(office->terms.dbInfo, TaskPriority::DefaultEndpoint, lockAware));
}
CrustaceanOutcome crustacean_worker_office_log_to_other_cluster(CrustaceanWorkerOffice* office) {
	return attempted([&] {
		office->logMetricsTo(Database::createDatabase(
		    office->terms.metricsConnFile, ApiVersion::LATEST_VERSION, IsInternal::True, office->terms.locality));
	});
}
void crustacean_worker_office_report_bad_cluster_file(CrustaceanWorkerOffice* office, CrustaceanOutcome fault) {
	TraceEvent(SevWarnAlways, "TDMetricsBadClusterFile")
	    .error(toError(fault))
	    .detail("ConnFile", office->terms.metricsConnFile);
}
void crustacean_worker_office_begin(CrustaceanWorkerOffice* office) {
	const CrustaceanWorkerOffice::Terms& terms = office->terms;
	const WorkerInterface recruited = office->interf;
	ActorCollection& actors = office->errorForwarders;
	actors.add(resetAfter(office->degraded,
	                      SERVER_KNOBS->DEGRADED_RESET_INTERVAL,
	                      false,
	                      SERVER_KNOBS->DEGRADED_WARNING_LIMIT,
	                      SERVER_KNOBS->DEGRADED_WARNING_RESET_DELAY,
	                      "DegradedReset"));
	actors.add(loadedPonger(recruited.debugPing.getFuture()));
	actors.add(waitFailureServer(recruited.waitFailure.getFuture()));
	actors.add(monitorTraceLogIssues(office->issues));
	actors.add(testerServerCore(recruited.testerInterface,
	                            terms.record,
	                            terms.dbInfo,
	                            terms.locality,
	                            terms.isUrgentConsistencyCheck ? "ConsistencyCheckUrgent" : Optional<std::string>()));
	actors.add(monitorHighMemory(terms.memoryProfileThreshold));
	office->filesClosed.add(office->stopping.getFuture());
	initializeSystemMonitorMachineState(SystemMonitorMachineState(terms.folder,
	                                                              terms.locality.dcId(),
	                                                              terms.locality.zoneId(),
	                                                              terms.locality.machineId(),
	                                                              terms.locality.dataHallId(),
	                                                              g_network->getLocalAddress().ip,
	                                                              FDB_VT_VERSION));
	DUMPTOKEN(recruited.clientInterface.reboot);
	DUMPTOKEN(recruited.clientInterface.profiler);
	DUMPTOKEN(recruited.tLog);
	DUMPTOKEN(recruited.master);
	DUMPTOKEN(recruited.commitProxy);
	DUMPTOKEN(recruited.grvProxy);
	DUMPTOKEN(recruited.resolver);
	DUMPTOKEN(recruited.storage);
	DUMPTOKEN(recruited.debugPing);
	DUMPTOKEN(recruited.coordinationPing);
	DUMPTOKEN(recruited.waitFailure);
	DUMPTOKEN(recruited.setMetricsRate);
	DUMPTOKEN(recruited.eventLogRequest);
	DUMPTOKEN(recruited.traceBatchDumpRequest);
	DUMPTOKEN(recruited.updateServerDBInfo);
}

CrustaceanWorkerSurvey crustacean_worker_office_survey_stores(CrustaceanWorkerOffice* office) {
	const CrustaceanOutcome outcome = attempted([&] {
		office->stores = getDiskStores(office->terms.folder);
		office->validatesFiles = deleteFile(joinPath(office->terms.folder, validationFilename));
	});
	return { outcome, office->stores.size() };
}
int32_t crustacean_worker_office_component(CrustaceanWorkerOffice* office, size_t store) {
	const DiskStore::COMPONENT component = office->stores[store].storedComponent;
	return component == DiskStore::Storage      ? 1
	       : component == DiskStore::TLogData   ? 2
	       : component == DiskStore::BlobWorker ? 3
	                                            : 0;
}
double crustacean_worker_office_storage_start_delay(CrustaceanWorkerOffice*) {
	return SERVER_KNOBS->WORKER_START_STORAGE_DELAY;
}
CrustaceanOutcome crustacean_worker_office_restore_storage(CrustaceanWorkerOffice* office, size_t index) {
	return attempted([&] {
		const CrustaceanWorkerLineage lineage(ProcessClass::ClusterRole::Storage);
		const CrustaceanWorkerOffice::Terms& terms = office->terms;
		const DiskStore& stored = office->stores[index];
		const bool startsApart = SERVER_KNOBS->REMOTE_KV_STORE &&
		                         (!g_network->isSimulated() ||
		                          (stored.storeType != KeyValueStoreType::SSD_ROCKSDB_V1 &&
		                           stored.storeType != KeyValueStoreType::SSD_SHARDED_ROCKSDB &&
		                           deterministicRandom()->coinflip()));
		IKeyValueStore* store = openKVStore(stored.storeType,
		                                    stored.filename,
		                                    stored.storeID,
		                                    terms.memoryLimit,
		                                    false,
		                                    office->validatesFiles,
		                                    startsApart,
		                                    terms.dbInfo);
		const Future<Void> closed = store->onClosed() || office->restoredStoresReboot.getFuture();
		office->filesClosed.add(closed);
		const bool isTss = stored.filename.find(testingStoragePrefix.toString()) != std::string::npos;
		const Role role = isTss ? Role::TESTING_STORAGE_SERVER : Role::STORAGE_SERVER;
		StorageServerInterface recruited;
		recruited.uniqueID = stored.storeID;
		recruited.locality = terms.locality;
		recruited.tssPairID = isTss ? Optional<UID>(UID()) : Optional<UID>();
		recruited.initEndpoints();
		startRole(role,
		          recruited.id(),
		          office->interf.id(),
		          { { "StorageEngine", stored.storeType.toString() }, { "IsTSS", isTss ? "Yes" : "No" } },
		          "Restored");
		DUMPTOKEN(recruited.getValue);
		DUMPTOKEN(recruited.getKey);
		DUMPTOKEN(recruited.getKeyValues);
		DUMPTOKEN(recruited.getMappedKeyValues);
		DUMPTOKEN(recruited.getShardState);
		DUMPTOKEN(recruited.waitMetrics);
		DUMPTOKEN(recruited.splitMetrics);
		DUMPTOKEN(recruited.getReadHotRanges);
		DUMPTOKEN(recruited.getRangeSplitPoints);
		DUMPTOKEN(recruited.getStorageMetrics);
		DUMPTOKEN(recruited.waitFailure);
		DUMPTOKEN(recruited.getQueuingMetrics);
		DUMPTOKEN(recruited.getKeyValueStoreType);
		DUMPTOKEN(recruited.watchValue);
		DUMPTOKEN(recruited.getKeyValuesStream);
		DUMPTOKEN(recruited.changeFeedStream);
		DUMPTOKEN(recruited.changeFeedPop);
		DUMPTOKEN(recruited.changeFeedVersionUpdate);
		const Promise<Void> recovery;
		Future<Void> server = storageServer(store, recruited, terms.dbInfo, terms.folder, recovery, terms.record);
		office->recoveries.push_back(recovery.getFuture());
		server = handleIOErrors(server, store, stored.storeID, closed);
		server = storageServerRollbackRebooter(&office->runningStorages,
		                                       &office->storageCleaners,
		                                       server,
		                                       stored.storeType,
		                                       stored.filename,
		                                       recruited.id(),
		                                       recruited.locality,
		                                       isTss,
		                                       terms.dbInfo,
		                                       terms.folder,
		                                       &office->filesClosed,
		                                       terms.memoryLimit,
		                                       store,
		                                       office->validatesFiles,
		                                       &office->restoredStoresReboot);
		office->employ(role, recruited.id(), server);
	});
}
CrustaceanOutcome crustacean_worker_office_restore_log(CrustaceanWorkerOffice* office, size_t index) {
	return attempted([&] {
		const CrustaceanWorkerLineage lineage(ProcessClass::ClusterRole::TLog);
		const CrustaceanWorkerOffice::Terms& terms = office->terms;
		const DiskStore& stored = office->stores[index];
		ASSERT_WE_THINK(abspath(parentDirectory(stored.filename)) == terms.folder);
		IKeyValueStore* store = openKVStore(stored.storeType,
		                                    stored.filename,
		                                    stored.storeID,
		                                    terms.memoryLimit,
		                                    office->validatesFiles,
		                                    false,
		                                    false,
		                                    terms.dbInfo,
		                                    EncryptionAtRestMode());
		IDiskQueue* queue = openDiskQueue(restoredLogQueueName(terms.folder, stored),
		                                  tlogQueueExtension.toString(),
		                                  stored.storeID,
		                                  stored.tLogOptions.getDiskQueueVersion(),
		                                  stored.tLogOptions.spillType == TLogSpillType::VALUE
		                                      ? 10 * SERVER_KNOBS->TARGET_BYTES_PER_TLOG
		                                      : -1);
		office->filesClosed.add(store->onClosed());
		office->filesClosed.add(queue->onClosed());
		startRole(Role::SHARED_TRANSACTION_LOG,
		          stored.storeID,
		          office->interf.id(),
		          { { "StorageEngine", stored.storeType.toString() } },
		          "Restored");
		const Promise<Void> oldLog, recovery;
		std::vector<SharedLogsValue>& logs =
		    office->sharedLogs[SharedLogsKey(stored.tLogOptions, stored.storeType)];
		logs.push_back(SharedLogsValue());
		Future<Void> server = tLogFnForOptions(stored.tLogOptions)(store,
		                                                           queue,
		                                                           terms.dbInfo,
		                                                           terms.locality,
		                                                           logs.back().requests,
		                                                           stored.storeID,
		                                                           office->interf.id(),
		                                                           true,
		                                                           oldLog,
		                                                           recovery,
		                                                           terms.folder,
		                                                           office->degraded,
		                                                           office->activeSharedLog,
		                                                           office->primaryHealthCheck);
		office->recoveries.push_back(recovery.getFuture());
		office->activeSharedLog->set(stored.storeID);
		server = handleIOErrors(server, store, stored.storeID);
		server = handleIOErrors(server, queue, stored.storeID);
		logs.back().actor = oldLog.getFuture() || server;
		logs.back().uid = stored.storeID;
		office->employ(Role::SHARED_TRANSACTION_LOG, stored.storeID, server);
	});
}
}

static void dumpBlobWorkerTokens(const BlobWorkerInterface& recruited) {
	DUMPTOKEN(recruited.waitFailure);
	DUMPTOKEN(recruited.blobGranuleFileRequest);
	DUMPTOKEN(recruited.assignBlobRangeRequest);
	DUMPTOKEN(recruited.revokeBlobRangeRequest);
	DUMPTOKEN(recruited.granuleAssignmentsRequest);
	DUMPTOKEN(recruited.granuleStatusStreamRequest);
	DUMPTOKEN(recruited.haltBlobWorker);
	DUMPTOKEN(recruited.minBlobVersionRequest);
}

extern "C" {
CrustaceanOutcome crustacean_worker_office_restore_blob_worker(CrustaceanWorkerOffice* office, size_t index) {
	return attempted([&] {
		const CrustaceanWorkerLineage lineage(ProcessClass::ClusterRole::BlobWorker);
		const DiskStore& stored = office->stores[index];
		BlobWorkerInterface recruited(office->terms.locality, deterministicRandom()->randomUniqueID());
		recruited.initEndpoints();
		startRole(Role::BLOB_WORKER,
		          recruited.id(),
		          office->interf.id(),
		          { { "StorageEngine", stored.storeType.toString() } },
		          "Restored");
		dumpBlobWorkerTokens(recruited);
		IKeyValueStore* store = openKVStore(stored.storeType,
		                                    stored.filename,
		                                    recruited.id(),
		                                    office->terms.memoryLimit,
		                                    false,
		                                    false,
		                                    false,
		                                    office->terms.dbInfo,
		                                    Optional<EncryptionAtRestMode>(),
		                                    FLOW_KNOBS->BLOB_WORKER_PAGE_CACHE);
		office->filesClosed.add(store->onClosed());
		const Promise<Void> recovery;
		const Future<Void> worker = blobWorker(recruited, recovery, office->terms.dbInfo, store);
		office->recoveries.push_back(recovery.getFuture());
		office->blobWorker = handleIOErrors(worker, store, recruited.id());
		office->employ(Role::BLOB_WORKER, recruited.id(), office->blobWorker);
	});
}
void crustacean_worker_office_discard_store(CrustaceanWorkerOffice* office, size_t index) {
	const DiskStore& stored = office->stores[index];
	office->recoveries.push_back(deleteStorageFile(
	    stored.storeType, stored.filename, stored.storeID, office->terms.memoryLimit, office->terms.dbInfo));
}
int32_t crustacean_worker_office_restores_blob_worker(CrustaceanWorkerOffice* office) {
	return office->blobWorker.isReady() && SERVER_KNOBS->BLOB_WORKER_DISK_ENABLED;
}
int32_t crustacean_worker_office_has_cache(CrustaceanWorkerOffice* office) {
	return office->terms.initialClass.classType() == ProcessClass::StorageCacheClass;
}
void crustacean_worker_office_start_cache(CrustaceanWorkerOffice* office) {
	StorageServerInterface recruited;
	recruited.locality = office->terms.locality;
	recruited.initEndpoints();
	startRole(Role::STORAGE_CACHE, recruited.id(), office->interf.id());
	DUMPTOKEN(recruited.getValue);
	DUMPTOKEN(recruited.getKey);
	DUMPTOKEN(recruited.getKeyValues);
	DUMPTOKEN(recruited.getMappedKeyValues);
	DUMPTOKEN(recruited.getShardState);
	DUMPTOKEN(recruited.waitMetrics);
	DUMPTOKEN(recruited.splitMetrics);
	DUMPTOKEN(recruited.getStorageMetrics);
	DUMPTOKEN(recruited.waitFailure);
	DUMPTOKEN(recruited.getQueuingMetrics);
	DUMPTOKEN(recruited.getKeyValueStoreType);
	DUMPTOKEN(recruited.watchValue);
	office->employ(Role::STORAGE_CACHE,
	               recruited.id(),
	               storageCacheRollbackRebooter(storageCacheServer(recruited, 0, office->terms.dbInfo),
	                                            recruited.id(),
	                                            recruited.locality,
	                                            office->terms.dbInfo));
}
CrustaceanOutcome crustacean_worker_office_open(CrustaceanWorkerOffice* office, uint32_t hasCache) {
	return attempted([&] {
		const CrustaceanWorkerOffice::Terms& terms = office->terms;
		const UID id = office->interf.id();
		ActorCollection& actors = office->errorForwarders;
		startRole(Role::WORKER,
		          id,
		          id,
		          { { "Locality", terms.locality.toString() },
		            { "DataFolder", terms.folder },
		            { "StoresPresent", format("%d", office->stores.size()) },
		            { "CachePresent", hasCache ? "true" : "false" } });
		actors.add(traceRole(Role::WORKER, id));
		const Promise<Void> recovered;
		actors.add(trigger(
		    [id, recovered]() {
			    TraceEvent("DiskFileRecoveriesComplete", id);
			    recovered.send(Void());
		    },
		    waitForAll(office->recoveries)));
		actors.add(registrationClient(terms.controller,
		                              office->interf,
		                              terms.priority,
		                              terms.initialClass,
		                              office->dataDistributor.holder,
		                              office->ratekeeper.holder,
		                              office->blobManager,
		                              office->blobMigrator.holder,
		                              office->encryptKeyProxy.holder,
		                              office->consistencyScan.holder,
		                              office->degraded,
		                              terms.record,
		                              office->issues,
		                              terms.configNode,
		                              terms.localConfig,
		                              terms.configBroadcastInterface,
		                              terms.dbInfo,
		                              recovered,
		                              terms.clusterId));
		if (terms.configNode.isValid()) {
			actors.add(brokenPromiseToNever(terms.localConfig->consume(terms.configBroadcastInterface)));
		}
		if (SERVER_KNOBS->ENABLE_WORKER_HEALTH_MONITOR) {
			actors.add(healthMonitor(
			    terms.controller, office->interf, terms.locality, terms.dbInfo, office->primaryHealthCheck));
		}
	});
}

CrustaceanOperation* crustacean_worker_office_listen(CrustaceanWorkerOffice* office, CrustaceanWorkerCall call) {
	const WorkerInterface& interf = office->interf;
	switch (call) {
	case CrustaceanWorkerCall::DatabaseInfo:
		return workerNext(interf.updateServerDBInfo, office->info);
	case CrustaceanWorkerCall::Reboot:
		return workerNext(interf.clientInterface.reboot, office->reboot);
	case CrustaceanWorkerCall::FailureInjection:
		return workerNext(interf.clientInterface.setFailureInjection, office->injection);
	case CrustaceanWorkerCall::Profiler:
		return workerNext(interf.clientInterface.profiler, office->profiler);
	case CrustaceanWorkerCall::Master:
		return workerNext(interf.master, office->master);
	case CrustaceanWorkerCall::DataDistributor:
		return workerNext(interf.dataDistributor, office->dataDistributor.request);
	case CrustaceanWorkerCall::Ratekeeper:
		return workerNext(interf.ratekeeper, office->ratekeeper.request);
	case CrustaceanWorkerCall::ConsistencyScan:
		return workerNext(interf.consistencyScan, office->consistencyScan.request);
	case CrustaceanWorkerCall::BlobManager:
		return workerNext(interf.blobManager, office->blobManagerRequest);
	case CrustaceanWorkerCall::BlobMigrator:
		return workerNext(interf.blobMigrator, office->blobMigrator.request);
	case CrustaceanWorkerCall::Backup:
		return workerNext(interf.backup, office->backup);
	case CrustaceanWorkerCall::EncryptKeyProxy:
		return workerNext(interf.encryptKeyProxy, office->encryptKeyProxy.request);
	case CrustaceanWorkerCall::LogServer:
		return workerNext(interf.tLog, office->log);
	case CrustaceanWorkerCall::Storage:
		return workerNext(interf.storage, office->storage);
	case CrustaceanWorkerCall::BlobWorker:
		return workerNext(interf.blobWorker, office->blobWorkerRequest);
	case CrustaceanWorkerCall::CommitProxy:
		return workerNext(interf.commitProxy, office->commitProxy);
	case CrustaceanWorkerCall::GrvProxy:
		return workerNext(interf.grvProxy, office->grvProxy);
	case CrustaceanWorkerCall::Resolver:
		return workerNext(interf.resolver, office->resolver);
	case CrustaceanWorkerCall::LogRouter:
		return workerNext(interf.logRouter, office->logRouter);
	case CrustaceanWorkerCall::CoordinationPing:
		return workerNext(interf.coordinationPing, office->ping);
	case CrustaceanWorkerCall::LoggingRate:
		return workerNext(interf.setMetricsRate, office->loggingRate);
	case CrustaceanWorkerCall::EventLog:
		return workerNext(interf.eventLogRequest, office->eventLog);
	case CrustaceanWorkerCall::TraceBatch:
		return workerNext(interf.traceBatchDumpRequest, office->traceBatch);
	case CrustaceanWorkerCall::StoresOnDisk:
		return workerNext(interf.diskStoreRequest, office->storesOnDisk);
	case CrustaceanWorkerCall::Monitoring:
		return awaited(office->monitoring);
	case CrustaceanWorkerCall::Snapshot:
		return workerNext(interf.workerSnapReq, office->snapshot);
	case CrustaceanWorkerCall::Failure:
		return awaited(office->errorForwarders.getResult());
	case CrustaceanWorkerCall::Errors:
		return awaited(office->handleErrors);
	}
	UNREACHABLE();
}
CrustaceanOutcome crustacean_worker_office_receive_info(CrustaceanWorkerOffice* office) {
	return attempted([&] {
		const CrustaceanWorkerOffice::Terms& terms = office->terms;
		const UpdateServerDBInfoRequest request = workerTaken(office->info);
		ServerDBInfo info = BinaryReader::fromStringRef<ServerDBInfo>(request.serializedDbInfo,
		                                                              AssumeVersion(g_network->protocolVersion()));
		info.myLocality = terms.locality;
		const Future<Void> relayed = receiveDBInfo(request, info, office->interf, terms.controller, terms.dbInfo);
		if (relayed.isValid()) {
			const UID cluster = info.client.clusterId;
			office->errorForwarders.add(relayed);
			if (!office->updateClusterId.isValid() && !terms.clusterId->get().present() && cluster.isValid()) {
				office->updateClusterId =
				    map(createClusterIdFile(terms.folder, cluster), [known = terms.clusterId, cluster](const Void&) {
					    known->set(cluster);
					    return Void();
				    });
			}
		}
	});
}
void crustacean_worker_office_suspend(CrustaceanWorkerOffice* office) {
	const double duration = office->reboot.get().waitForDuration;
	TraceEvent("RebootRequestSuspendingProcess").detail("Duration", office->reboot.get().waitForDuration);
	if (duration) {
		flushTraceFileVoid();
		setProfilingEnabled(0);
		g_network->stop();
		threadSleep(duration);
	}
}
int32_t crustacean_worker_office_checks_files(CrustaceanWorkerOffice* office) {
	return office->reboot.get().checkData;
}
CrustaceanOperation* crustacean_worker_office_open_marker(CrustaceanWorkerOffice* office) {
	return awaited(guarded([&]() -> Future<Void> {
		return store(office->marker,
		             IAsyncFileSystem::filesystem()->open(joinPath(office->terms.folder, validationFilename),
		                                                  IAsyncFile::OPEN_CREATE | IAsyncFile::OPEN_READWRITE,
		                                                  0600));
	}));
}
CrustaceanOperation* crustacean_worker_office_sync_marker(CrustaceanWorkerOffice* office) {
	const Reference<IAsyncFile> marker = std::exchange(office->marker, Reference<IAsyncFile>());
	return awaited(marker->sync());
}
int32_t crustacean_worker_office_deletes_data(CrustaceanWorkerOffice* office) {
	return office->reboot.get().deleteData;
}
void crustacean_worker_office_report_simulated_reboot(CrustaceanWorkerOffice* office) {
	TraceEvent("SimulatedReboot").detail("Deletion", office->reboot.get().deleteData);
}
CrustaceanOutcome crustacean_worker_office_leave_process(CrustaceanWorkerOffice* office) {
	return attempted([&] {
		TraceEvent("ProcessReboot").log();
		ASSERT(!office->reboot.get().deleteData);
		flushAndExit(0);
	});
}
int32_t crustacean_worker_office_allows_chaos(CrustaceanWorkerOffice*) {
	return FLOW_KNOBS->ENABLE_CHAOS_FEATURES;
}
int32_t crustacean_worker_office_injection(CrustaceanWorkerOffice* office) {
	const SetFailureInjection& request = office->injection.get();
	return request.diskFailure.present() ? 1 : request.flipBits.present() ? 2 : 0;
}
void crustacean_worker_office_slow_disks(CrustaceanWorkerOffice* office) {
	const auto& failure = office->injection.get().diskFailure.get();
	DiskFailureInjector::injector()->setDiskFailure(
	    failure.stallInterval, failure.stallPeriod, failure.throttlePeriod);
}
void crustacean_worker_office_flip_bits(CrustaceanWorkerOffice* office) {
	BitFlipper::flipper()->setBitFlipPercentage(office->injection.get().flipBits.get().percentBitFlips);
}
void crustacean_worker_office_answer_injection(CrustaceanWorkerOffice* office) {
	workerTaken(office->injection).reply.send(Void());
}
void crustacean_worker_office_refuse_injection(CrustaceanWorkerOffice* office) {
	workerTaken(office->injection).reply.sendError(client_invalid_operation());
}
CrustaceanOutcome crustacean_worker_office_profile_paths(CrustaceanWorkerOffice* office,
                                                         CrustaceanProfileVisitor visitor) {
	return attempted([&] {
		const std::string folder = abspath(SERVER_KNOBS->LOG_DIRECTORY);
		office->profileOutput = abspath(folder + "/" + office->profiler.get().outputFile.toString());
		visitor.visit(visitor.context, toCrustacean(StringRef(folder)));
		visitor.visit(visitor.context, toCrustacean(StringRef(office->profileOutput)));
	});
}
CrustaceanOutcome crustacean_worker_office_profile(CrustaceanWorkerOffice* office) {
	return attempted([&] {
		ProfilerRequest request = office->profiler.get();
		request.outputFile = office->profileOutput;
		uncancellable(runProfiler(request));
	});
}
void crustacean_worker_office_answer_profiler(CrustaceanWorkerOffice* office) {
	workerTaken(office->profiler).reply.send(Void());
}
void crustacean_worker_office_refuse_profiler(CrustaceanWorkerOffice* office, CrustaceanOutcome fault) {
	workerTaken(office->profiler).reply.sendError(toError(fault));
}
}

static void recruitMaster(CrustaceanWorkerOffice& office) {
	const CrustaceanWorkerLineage lineage(ProcessClass::ClusterRole::Master);
	const RecruitMasterRequest request = workerTaken(office.master);
	MasterInterface recruited;
	recruited.locality = office.terms.locality;
	recruited.initEndpoints();
	startRole(Role::MASTER, recruited.id(), office.interf.id());
	DUMPTOKEN(recruited.waitFailure);
	DUMPTOKEN(recruited.getCommitVersion);
	DUMPTOKEN(recruited.getLiveCommittedVersion);
	DUMPTOKEN(recruited.reportLiveCommittedVersion);
	DUMPTOKEN(recruited.updateRecoveryData);
	const Future<Void> process = masterServer(recruited,
	                                          office.terms.dbInfo,
	                                          office.terms.controller,
	                                          ServerCoordinators(office.terms.record),
	                                          request.lifetime,
	                                          request.forceRecovery);
	office.errorForwarders.add(
	    zombie(recruited, forwardError(office.errors, Role::MASTER, recruited.id(), process)));
	request.reply.send(recruited);
}
static void recruitCommitProxy(CrustaceanWorkerOffice& office) {
	const CrustaceanWorkerLineage lineage(ProcessClass::ClusterRole::CommitProxy);
	const InitializeCommitProxyRequest request = workerTaken(office.commitProxy);
	CommitProxyInterface recruited;
	recruited.processId = office.terms.locality.processId();
	recruited.provisional = false;
	recruited.initEndpoints();
	startRole(Role::COMMIT_PROXY,
	          recruited.id(),
	          office.interf.id(),
	          { { "ForMaster", request.master.id().shortString() } });
	DUMPTOKEN(recruited.commit);
	DUMPTOKEN(recruited.getConsistentReadVersion);
	DUMPTOKEN(recruited.getKeyServersLocations);
	DUMPTOKEN(recruited.getStorageServerRejoinInfo);
	DUMPTOKEN(recruited.waitFailure);
	DUMPTOKEN(recruited.txnState);
	DUMPTOKEN(recruited.getTenantId);
	office.errorForwarders.add(
	    zombie(recruited,
	           forwardError(office.errors,
	                        Role::COMMIT_PROXY,
	                        recruited.id(),
	                        commitProxyServer(recruited, request, office.terms.dbInfo, office.terms.whitelistBinPaths))));
	request.reply.send(recruited);
}
static void recruitGrvProxy(CrustaceanWorkerOffice& office) {
	const CrustaceanWorkerLineage lineage(ProcessClass::ClusterRole::GrvProxy);
	const InitializeGrvProxyRequest request = workerTaken(office.grvProxy);
	GrvProxyInterface recruited;
	recruited.processId = office.terms.locality.processId();
	recruited.provisional = false;
	recruited.initEndpoints();
	startRole(
	    Role::GRV_PROXY, recruited.id(), office.interf.id(), { { "ForMaster", request.master.id().shortString() } });
	DUMPTOKEN(recruited.getConsistentReadVersion);
	DUMPTOKEN(recruited.waitFailure);
	DUMPTOKEN(recruited.getHealthMetrics);
	office.errorForwarders.add(zombie(recruited,
	                                  forwardError(office.errors,
	                                               Role::GRV_PROXY,
	                                               recruited.id(),
	                                               grvProxyServer(recruited, request, office.terms.dbInfo))));
	request.reply.send(recruited);
}
static void recruitResolver(CrustaceanWorkerOffice& office) {
	const CrustaceanWorkerLineage lineage(ProcessClass::ClusterRole::Resolver);
	const InitializeResolverRequest request = workerTaken(office.resolver);
	ResolverInterface recruited;
	recruited.locality = office.terms.locality;
	recruited.initEndpoints();
	startRole(Role::RESOLVER, recruited.id(), office.interf.id());
	DUMPTOKEN(recruited.resolve);
	DUMPTOKEN(recruited.metrics);
	DUMPTOKEN(recruited.split);
	DUMPTOKEN(recruited.waitFailure);
	office.errorForwarders.add(zombie(recruited,
	                                  forwardError(office.errors,
	                                               Role::RESOLVER,
	                                               recruited.id(),
	                                               resolver(recruited, request, office.terms.dbInfo))));
	request.reply.send(recruited);
}
static void recruitLogRouter(CrustaceanWorkerOffice& office) {
	const CrustaceanWorkerLineage lineage(ProcessClass::ClusterRole::LogRouter);
	const InitializeLogRouterRequest request = workerTaken(office.logRouter);
	TLogInterface recruited(office.terms.locality);
	recruited.initEndpoints();
	startRole(Role::LOG_ROUTER, recruited.id(), office.interf.id());
	DUMPTOKEN(recruited.peekMessages);
	DUMPTOKEN(recruited.peekStreamMessages);
	DUMPTOKEN(recruited.popMessages);
	DUMPTOKEN(recruited.commit);
	DUMPTOKEN(recruited.lock);
	DUMPTOKEN(recruited.getQueuingMetrics);
	DUMPTOKEN(recruited.confirmRunning);
	DUMPTOKEN(recruited.waitFailure);
	DUMPTOKEN(recruited.recoveryFinished);
	DUMPTOKEN(recruited.disablePopRequest);
	DUMPTOKEN(recruited.enablePopRequest);
	DUMPTOKEN(recruited.snapRequest);
	office.errorForwarders.add(zombie(recruited,
	                                  forwardError(office.errors,
	                                               Role::LOG_ROUTER,
	                                               recruited.id(),
	                                               logRouter(recruited, request, office.terms.dbInfo))));
	request.reply.send(recruited);
}
static void installBlobManager(CrustaceanWorkerOffice& office) {
	const CrustaceanWorkerLineage lineage(ProcessClass::ClusterRole::BlobManager);
	const InitializeBlobManagerRequest& request = office.blobManagerRequest.get();
	const BlobManagerInterface recruited = office.proposedBlobManager.get();
	startRole(Role::BLOB_MANAGER, recruited.id(), office.interf.id());
	DUMPTOKEN(recruited.waitFailure);
	DUMPTOKEN(recruited.haltBlobManager);
	DUMPTOKEN(recruited.haltBlobGranules);
	DUMPTOKEN(recruited.blobManagerExclCheckReq);
	office.latestBlobManager = request.reqId;
	office.employ(Role::BLOB_MANAGER,
	              recruited.id(),
	              resetBlobManagerWhenDoneOrError(
	                  blobManager(recruited, office.terms.dbInfo, request.epoch), office.blobManager, request.epoch));
	office.blobManager->set(
	    Optional<CrustaceanWorkerOffice::BlobManagerTerm>(std::pair(request.epoch, recruited)));
}
static int32_t standingOfBlobManager(const CrustaceanWorkerOffice& office) {
	const InitializeBlobManagerRequest& request = office.blobManagerRequest.get();
	const auto& seated = office.blobManager->get();
	const bool isKnown = seated.present() && seated.get().first == request.epoch;
	const bool isRepeated = office.latestBlobManager == request.reqId;
	ASSERT(!isKnown || isRepeated);
	return isKnown ? 1 : isRepeated && !seated.present() ? 2 : 0;
}

extern "C" {
CrustaceanOutcome crustacean_worker_office_recruit(CrustaceanWorkerOffice* office, CrustaceanWorkerRecruit recruit) {
	return attempted([&] {
		switch (recruit) {
		case CrustaceanWorkerRecruit::Master:
			return recruitMaster(*office);
		case CrustaceanWorkerRecruit::CommitProxy:
			return recruitCommitProxy(*office);
		case CrustaceanWorkerRecruit::GrvProxy:
			return recruitGrvProxy(*office);
		case CrustaceanWorkerRecruit::Resolver:
			return recruitResolver(*office);
		case CrustaceanWorkerRecruit::LogRouter:
			return recruitLogRouter(*office);
		}
	});
}
void crustacean_worker_office_propose(CrustaceanWorkerOffice* office, CrustaceanWorkerSingleton singleton) {
	switch (singleton) {
	case CrustaceanWorkerSingleton::DataDistributor:
		return proposeSeat(*office, office->dataDistributor);
	case CrustaceanWorkerSingleton::Ratekeeper:
		return proposeSeat(*office, office->ratekeeper);
	case CrustaceanWorkerSingleton::ConsistencyScan:
		return proposeSeat(*office, office->consistencyScan);
	case CrustaceanWorkerSingleton::BlobMigrator:
		return proposeSeat(*office, office->blobMigrator);
	case CrustaceanWorkerSingleton::EncryptKeyProxy:
		return proposeSeat(*office, office->encryptKeyProxy);
	case CrustaceanWorkerSingleton::BlobManager: {
		const InitializeBlobManagerRequest& request = office->blobManagerRequest.get();
		BlobManagerInterface recruited(office->terms.locality, request.reqId, request.epoch);
		recruited.initEndpoints();
		office->proposedBlobManager = recruited;
	}
	}
}
CrustaceanWorkerIncumbent crustacean_worker_office_incumbent(CrustaceanWorkerOffice* office,
                                                             CrustaceanWorkerSingleton singleton) {
	CrustaceanWorkerIncumbent incumbent{ {}, 0 };
	incumbent.outcome = attempted([&] {
		incumbent.standing =
		    singleton == CrustaceanWorkerSingleton::DataDistributor   ? standingOf(office->dataDistributor)
		    : singleton == CrustaceanWorkerSingleton::Ratekeeper      ? standingOf(office->ratekeeper)
		    : singleton == CrustaceanWorkerSingleton::ConsistencyScan ? standingOf(office->consistencyScan)
		    : singleton == CrustaceanWorkerSingleton::BlobMigrator    ? standingOf(office->blobMigrator)
		    : singleton == CrustaceanWorkerSingleton::EncryptKeyProxy ? standingOf(office->encryptKeyProxy)
		                                                              : standingOfBlobManager(*office);
	});
	return incumbent;
}
CrustaceanOutcome crustacean_worker_office_install(CrustaceanWorkerOffice* office,
                                                   CrustaceanWorkerSingleton singleton) {
	return attempted([&] {
		const Reference<AsyncVar<ServerDBInfo>> db = office->terms.dbInfo;
		switch (singleton) {
		case CrustaceanWorkerSingleton::DataDistributor:
			return installSeat(*office,
			                   office->dataDistributor,
			                   Role::DATA_DISTRIBUTOR,
			                   ProcessClass::ClusterRole::DataDistributor,
			                   [&](const DataDistributorInterface& recruited) {
				                   DUMPTOKEN(recruited.waitFailure);
				                   return dataDistributor(recruited, db);
			                   });
		case CrustaceanWorkerSingleton::Ratekeeper:
			return installSeat(*office,
			                   office->ratekeeper,
			                   Role::RATEKEEPER,
			                   ProcessClass::ClusterRole::Ratekeeper,
			                   [&](const RatekeeperInterface& recruited) {
				                   DUMPTOKEN(recruited.waitFailure);
				                   DUMPTOKEN(recruited.getRateInfo);
				                   DUMPTOKEN(recruited.haltRatekeeper);
				                   DUMPTOKEN(recruited.reportCommitCostEstimation);
				                   return ratekeeper(recruited, db);
			                   });
		case CrustaceanWorkerSingleton::ConsistencyScan:
			return installSeat(*office,
			                   office->consistencyScan,
			                   Role::CONSISTENCYSCAN,
			                   ProcessClass::ClusterRole::ConsistencyScan,
			                   [&](const ConsistencyScanInterface& recruited) {
				                   DUMPTOKEN(recruited.waitFailure);
				                   DUMPTOKEN(recruited.haltConsistencyScan);
				                   return consistencyScan(recruited, db);
			                   });
		case CrustaceanWorkerSingleton::BlobMigrator:
			return installSeat(*office,
			                   office->blobMigrator,
			                   Role::BLOB_MIGRATOR,
			                   ProcessClass::ClusterRole::BlobMigrator,
			                   [&](const BlobMigratorInterface& recruited) {
				                   DUMPTOKEN(recruited.haltBlobMigrator);
				                   DUMPTOKEN(recruited.waitFailure);
				                   DUMPTOKEN(recruited.ssi.getValue);
				                   DUMPTOKEN(recruited.ssi.getKey);
				                   DUMPTOKEN(recruited.ssi.getKeyValues);
				                   DUMPTOKEN(recruited.ssi.getMappedKeyValues);
				                   DUMPTOKEN(recruited.ssi.getShardState);
				                   DUMPTOKEN(recruited.ssi.waitMetrics);
				                   DUMPTOKEN(recruited.ssi.splitMetrics);
				                   DUMPTOKEN(recruited.ssi.getReadHotRanges);
				                   DUMPTOKEN(recruited.ssi.getRangeSplitPoints);
				                   DUMPTOKEN(recruited.ssi.getStorageMetrics);
				                   DUMPTOKEN(recruited.ssi.getQueuingMetrics);
				                   DUMPTOKEN(recruited.ssi.getKeyValueStoreType);
				                   DUMPTOKEN(recruited.ssi.watchValue);
				                   DUMPTOKEN(recruited.ssi.getKeyValuesStream);
				                   DUMPTOKEN(recruited.ssi.changeFeedStream);
				                   DUMPTOKEN(recruited.ssi.changeFeedPop);
				                   DUMPTOKEN(recruited.ssi.changeFeedVersionUpdate);
				                   return blobMigrator(recruited, db);
			                   });
		case CrustaceanWorkerSingleton::EncryptKeyProxy:
			return installSeat(*office,
			                   office->encryptKeyProxy,
			                   Role::ENCRYPT_KEY_PROXY,
			                   ProcessClass::ClusterRole::EncryptKeyProxy,
			                   [&](const EncryptKeyProxyInterface& recruited) {
				                   DUMPTOKEN(recruited.waitFailure);
				                   DUMPTOKEN(recruited.haltEncryptKeyProxy);
				                   DUMPTOKEN(recruited.getBaseCipherKeysByIds);
				                   DUMPTOKEN(recruited.getLatestBaseCipherKeys);
				                   DUMPTOKEN(recruited.getLatestBlobMetadata);
				                   DUMPTOKEN(recruited.getHealthStatus);
				                   return encryptKeyProxyServer(
				                       recruited, db, office->encryptKeyProxy.request.get().encryptMode);
			                   });
		case CrustaceanWorkerSingleton::BlobManager:
			return installBlobManager(*office);
		}
	});
}
void crustacean_worker_office_defer(CrustaceanWorkerOffice* office, CrustaceanWorkerSingleton singleton) {
	switch (singleton) {
	case CrustaceanWorkerSingleton::DataDistributor:
		office->dataDistributor.proposed = office->dataDistributor.holder->get();
		break;
	case CrustaceanWorkerSingleton::Ratekeeper:
		office->ratekeeper.proposed = office->ratekeeper.holder->get();
		break;
	case CrustaceanWorkerSingleton::ConsistencyScan:
		office->consistencyScan.proposed = office->consistencyScan.holder->get();
		break;
	case CrustaceanWorkerSingleton::BlobMigrator:
		office->blobMigrator.proposed = office->blobMigrator.holder->get();
		break;
	case CrustaceanWorkerSingleton::EncryptKeyProxy:
		office->encryptKeyProxy.proposed = office->encryptKeyProxy.holder->get();
		break;
	case CrustaceanWorkerSingleton::BlobManager:
		office->proposedBlobManager = office->blobManager->get().get().second;
		break;
	}
}
void crustacean_worker_office_answer_proposal(CrustaceanWorkerOffice* office, CrustaceanWorkerSingleton singleton) {
	switch (singleton) {
	case CrustaceanWorkerSingleton::DataDistributor:
		return answerSeat(office->dataDistributor, "DataDistributorReceived", "DataDistributorId");
	case CrustaceanWorkerSingleton::Ratekeeper:
		return answerSeat(office->ratekeeper, "Ratekeeper_InitRequest", "RatekeeperId");
	case CrustaceanWorkerSingleton::ConsistencyScan:
		return answerSeat(office->consistencyScan, "ConsistencyScanReceived", "ConsistencyScanId");
	case CrustaceanWorkerSingleton::BlobMigrator:
		return answerSeat(office->blobMigrator, "BlobMigrator_InitRequest", "BlobMigratorId");
	case CrustaceanWorkerSingleton::EncryptKeyProxy:
		return answerSeat(office->encryptKeyProxy, "EncryptKeyProxyReceived", "EncryptKeyProxyId");
	case CrustaceanWorkerSingleton::BlobManager: {
		const InitializeBlobManagerRequest request = workerTaken(office->blobManagerRequest);
		const BlobManagerInterface recruited = workerTaken(office->proposedBlobManager);
		TraceEvent("BlobManagerReceived", request.reqId).detail("BlobManagerId", recruited.id());
		request.reply.send(recruited);
	}
	}
}
int32_t crustacean_worker_office_knows_backup(CrustaceanWorkerOffice* office) {
	return office->backupCache.exists(office->backup.get().reqId);
}
CrustaceanOutcome crustacean_worker_office_start_backup(CrustaceanWorkerOffice* office) {
	return attempted([&] {
		const CrustaceanWorkerLineage lineage(ProcessClass::ClusterRole::Backup);
		const InitializeBackupRequest request = workerTaken(office->backup);
		BackupInterface recruited(office->terms.locality);
		recruited.initEndpoints();
		startRole(Role::BACKUP, recruited.id(), office->interf.id());
		DUMPTOKEN(recruited.waitFailure);
		office->backupCache.set(request.reqId, request.reply.getFuture());
		const Future<Void> process = backupWorker(recruited, request, office->terms.dbInfo);
		office->employ(Role::BACKUP, recruited.id(), office->backupCache.removeOnReady(request.reqId, process));
		TraceEvent("BackupInitRequest", request.reqId).detail("BackupId", recruited.id());
		request.reply.send(InitializeBackupReply(recruited, request.backupEpoch));
	});
}
void crustacean_worker_office_repeat_backup(CrustaceanWorkerOffice* office) {
	const InitializeBackupRequest request = workerTaken(office->backup);
	forwardPromise(request.reply, office->backupCache.get(request.reqId));
}
void crustacean_worker_office_check_log_version(CrustaceanWorkerOffice* office) {
	const InitializeTLogRequest& request = office->log.get();
	if (request.logVersion < TLogVersion::MIN_RECRUITABLE) {
		TraceEvent(SevError, "InitializeTLogInvalidLogVersion")
		    .detail("Version", request.logVersion)
		    .detail("MinRecruitable", TLogVersion::MIN_RECRUITABLE);
		request.reply.sendError(internal_error());
	}
}
}

static std::vector<SharedLogsValue>& sharedLogsFor(CrustaceanWorkerOffice& office) {
	const InitializeTLogRequest& request = office.log.get();
	return office.sharedLogs[SharedLogsKey(TLogOptions(request.logVersion, request.spillType), request.storeType)];
}

extern "C" {
int32_t crustacean_worker_office_has_shared_log(CrustaceanWorkerOffice* office) {
	std::vector<SharedLogsValue>& logs = sharedLogsFor(*office);
	while (!logs.empty() && (!logs.back().actor.isValid() || logs.back().actor.isReady())) {
		logs.pop_back();
	}
	return !logs.empty();
}
CrustaceanOutcome crustacean_worker_office_start_log(CrustaceanWorkerOffice* office) {
	return attempted([&] {
		const CrustaceanWorkerLineage lineage(ProcessClass::ClusterRole::TLog);
		const CrustaceanWorkerOffice::Terms& terms = office->terms;
		const InitializeTLogRequest& request = office->log.get();
		const TLogOptions options(request.logVersion, request.spillType);
		const UID id = deterministicRandom()->randomUniqueID();
		startRole(Role::SHARED_TRANSACTION_LOG,
		          id,
		          office->interf.id(),
		          { { "ForMaster", request.recruitmentID.shortString() },
		            { "StorageEngine", request.storeType.toString() } });
		IKeyValueStore* store = openKVStore(request.storeType,
		                                    logFileName(terms.folder, options, request.storeType, id),
		                                    id,
		                                    terms.memoryLimit,
		                                    false,
		                                    false,
		                                    false,
		                                    terms.dbInfo,
		                                    EncryptionAtRestMode());
		IDiskQueue* queue = openDiskQueue(logQueueName(terms.folder, options, id),
		                                  tlogQueueExtension.toString(),
		                                  id,
		                                  options.getDiskQueueVersion());
		office->filesClosed.add(store->onClosed());
		office->filesClosed.add(queue->onClosed());
		std::vector<SharedLogsValue>& logs = sharedLogsFor(*office);
		logs.push_back(SharedLogsValue());
		Future<Void> server = tLogFnForOptions(options)(store,
		                                                queue,
		                                                terms.dbInfo,
		                                                terms.locality,
		                                                logs.back().requests,
		                                                id,
		                                                office->interf.id(),
		                                                false,
		                                                Promise<Void>(),
		                                                Promise<Void>(),
		                                                terms.folder,
		                                                office->degraded,
		                                                office->activeSharedLog,
		                                                office->primaryHealthCheck);
		server = handleIOErrors(server, store, id);
		server = handleIOErrors(server, queue, id);
		office->employ(Role::SHARED_TRANSACTION_LOG, id, server);
		logs.back().actor = server;
		logs.back().uid = id;
	});
}
void crustacean_worker_office_hand_to_log(CrustaceanWorkerOffice* office) {
	SharedLogsValue& log = sharedLogsFor(*office).back();
	log.requests.send(workerTaken(office->log));
	office->activeSharedLog->set(log.uid);
}
CrustaceanWorkerRecruitment crustacean_worker_office_consider_storage(CrustaceanWorkerOffice* office) {
	const InitializeStorageRequest& request = office->storage.get();
	office->considered = std::make_unique<CrustaceanWorkerConsidered>(crustaceanWorkerConsiderStorage(
	    request, office->interf.id(), office->runningStorages, office->storageCache.exists(request.reqId)));
	return office->considered->recruitment;
}
CrustaceanOutcome crustacean_worker_office_start_storage(CrustaceanWorkerOffice* office) {
	return attempted([&] {
		const CrustaceanWorkerLineage lineage(ProcessClass::ClusterRole::Storage);
		const CrustaceanWorkerOffice::Terms& terms = office->terms;
		const auto considered = std::exchange(office->considered, nullptr);
		const InitializeStorageRequest request = workerTaken(office->storage);
		ASSERT(request.initialClusterVersion >= 0);
		cleanupStorageDisks(terms.dbInfo, office->storageCleaners, terms.memoryLimit);
		const bool isTss = request.tssPairIDAndVersion.present();
		StorageServerInterface recruited(request.interfaceId);
		recruited.locality = terms.locality;
		recruited.tssPairID = isTss ? request.tssPairIDAndVersion.get().first : Optional<UID>();
		recruited.initEndpoints();
		const Role role = isTss ? Role::TESTING_STORAGE_SERVER : Role::STORAGE_SERVER;
		startRole(role,
		          recruited.id(),
		          office->interf.id(),
		          { { "StorageEngine", request.storeType.toString() }, { "IsTSS", std::to_string(isTss) } });
		crustacean_worker_storage_started(considered->request);
		crustaceanWorkerDumpTokens(recruited);
		const std::string filename = storageFileName(terms.folder, isTss, request.storeType, recruited.id());
		IKeyValueStore* store = openKVStore(request.storeType,
		                                    filename,
		                                    recruited.id(),
		                                    terms.memoryLimit,
		                                    false,
		                                    false,
		                                    crustaceanWorkerStartsApart(request.storeType),
		                                    terms.dbInfo,
		                                    request.encryptMode);
		crustacean_worker_storage_opened(considered->request);
		const Future<Void> closed = store->onClosed() || office->recruitedStoresReboot.getFuture();
		office->filesClosed.add(closed);
		office->storageCache.set(request.reqId, request.reply.getFuture());
		Future<Void> server = storageServer(store,
		                                    recruited,
		                                    request.seedTag,
		                                    request.initialClusterVersion,
		                                    isTss ? request.tssPairIDAndVersion.get().second : 0,
		                                    request.reply,
		                                    terms.dbInfo,
		                                    terms.folder);
		server = handleIOErrors(server, store, recruited.id(), closed);
		server = office->storageCache.removeOnReady(request.reqId, server);
		server = storageServerRollbackRebooter(&office->runningStorages,
		                                       &office->storageCleaners,
		                                       server,
		                                       request.storeType,
		                                       filename,
		                                       recruited.id(),
		                                       recruited.locality,
		                                       isTss,
		                                       terms.dbInfo,
		                                       terms.folder,
		                                       &office->filesClosed,
		                                       terms.memoryLimit,
		                                       store,
		                                       false,
		                                       &office->recruitedStoresReboot);
		office->employ(role, recruited.id(), server);
	});
}
void crustacean_worker_office_repeat_storage(CrustaceanWorkerOffice* office) {
	const auto considered = std::exchange(office->considered, nullptr);
	const InitializeStorageRequest request = workerTaken(office->storage);
	forwardPromise(request.reply, office->storageCache.get(request.reqId));
}
void crustacean_worker_office_refuse_storage(CrustaceanWorkerOffice* office) {
	const auto considered = std::exchange(office->considered, nullptr);
	office->errorForwarders.add(map(delay(0.5), [reply = workerTaken(office->storage).reply](const Void&) {
		reply.sendError(recruitment_failed());
		return Void();
	}));
}
int32_t crustacean_worker_office_lacks_blob_worker(CrustaceanWorkerOffice* office) {
	return office->blobWorker.isReady();
}
CrustaceanOutcome crustacean_worker_office_start_blob_worker(CrustaceanWorkerOffice* office) {
	return attempted([&] {
		const CrustaceanWorkerLineage lineage(ProcessClass::ClusterRole::BlobWorker);
		const CrustaceanWorkerOffice::Terms& terms = office->terms;
		const InitializeBlobWorkerRequest request = workerTaken(office->blobWorkerRequest);
		BlobWorkerInterface recruited(terms.locality, request.interfaceId);
		recruited.initEndpoints();
		startRole(Role::BLOB_WORKER, recruited.id(), office->interf.id());
		dumpBlobWorkerTokens(recruited);
		const bool keepsData = SERVER_KNOBS->BLOB_WORKER_DISK_ENABLED && request.storeType != KeyValueStoreType::END;
		IKeyValueStore* store = keepsData ? openKVStore(request.storeType,
		                                                blobWorkerFileName(terms.folder, request.storeType, recruited.id()),
		                                                recruited.id(),
		                                                terms.memoryLimit,
		                                                false,
		                                                false,
		                                                false,
		                                                terms.dbInfo,
		                                                request.encryptMode,
		                                                FLOW_KNOBS->BLOB_WORKER_PAGE_CACHE)
		                                  : nullptr;
		if (keepsData) {
			office->filesClosed.add(store->onClosed());
		}
		const Future<Void> worker = blobWorker(recruited, request.reply, terms.dbInfo, store);
		office->blobWorker = keepsData ? handleIOErrors(worker, store, recruited.id()) : worker;
		office->employ(Role::BLOB_WORKER, recruited.id(), office->blobWorker);
	});
}
void crustacean_worker_office_refuse_blob_worker(CrustaceanWorkerOffice* office) {
	workerTaken(office->blobWorkerRequest).reply.sendError(recruitment_failed());
}
void crustacean_worker_office_report_ping(CrustaceanWorkerOffice* office) {
	const CoordinationPingMessage message = workerTaken(office->ping);
	TraceEvent("CoordinationPing", office->interf.id())
	    .detail("CCID", message.clusterControllerId)
	    .detail("TimeStep", message.timeStep);
}
double crustacean_worker_office_change_logging_rate(CrustaceanWorkerOffice* office, double current) {
	const double rate = workerTaken(office->loggingRate).metricsLogsPerSecond;
	TraceEvent("LoggingRateChange", office->interf.id()).detail("OldDelay", current).detail("NewLogPS", rate);
	return rate;
}
void crustacean_worker_office_monitor_now(CrustaceanWorkerOffice* office) {
	office->monitoring = Void();
}
void crustacean_worker_office_monitor_in(CrustaceanWorkerOffice* office, double seconds) {
	office->monitoring = delay(seconds, TaskPriority::FlushTrace);
}
void crustacean_worker_office_monitor(CrustaceanWorkerOffice*) {
	systemMonitor();
}
double crustacean_worker_office_logging_interval(CrustaceanWorkerOffice*) {
	return SERVER_KNOBS->WORKER_LOGGING_INTERVAL;
}
void crustacean_worker_office_answer_event_log(CrustaceanWorkerOffice* office) {
	const EventLogRequest request = workerTaken(office->eventLog);
	request.reply.send(request.getLastError ? latestEventCache.getLatestError()
	                                        : latestEventCache.get(request.eventName.toString()));
}
void crustacean_worker_office_dump_trace_batch(CrustaceanWorkerOffice* office) {
	g_traceBatch.dump();
	workerTaken(office->traceBatch).reply.send(Void());
}
void crustacean_worker_office_answer_stores(CrustaceanWorkerOffice* office) {
	const DiskStoreRequest request = workerTaken(office->storesOnDisk);
	Standalone<VectorRef<UID>> ids;
	for (const UID& id : storesOnDisk(office->terms.folder, request.includePartialStores)) {
		ids.push_back(ids.arena(), id);
	}
	request.reply.send(ids);
}
void crustacean_worker_office_take_snapshot(CrustaceanWorkerOffice* office) {
	office->latestSnapshot = workerTaken(office->snapshot);
	const Future<Void> taken = office->snapshots.receive(office->latestSnapshot.get());
	if (taken.isValid()) {
		office->errorForwarders.add(taken);
	}
}

void crustacean_worker_office_cancel_recoveries(CrustaceanWorkerOffice* office) {
	for (Future<Void> recovery : office->recoveries) {
		recovery.cancel();
	}
}
void crustacean_worker_office_end_role(CrustaceanWorkerOffice* office, uint32_t isExpected, CrustaceanOutcome fault) {
	endRole(Role::WORKER, office->interf.id(), "WorkerError", isExpected, toError(fault));
}
void crustacean_worker_office_dismiss(CrustaceanWorkerOffice* office) {
	office->errorForwarders.clear(false);
	office->sharedLogs.clear();
	office->blobWorker.cancel();
}
void crustacean_worker_office_begin_shutdown(CrustaceanWorkerOffice* office) {
	office->stopping.send(Void());
}
CrustaceanOperation* crustacean_worker_office_files_closed(CrustaceanWorkerOffice* office) {
	return awaited(office->filesClosed.getResult());
}
void crustacean_worker_office_report_shutdown(CrustaceanWorkerOffice* office) {
	TraceEvent(SevInfo, "WorkerShutdownComplete", office->interf.id());
}
}

static Future<Void> workerServer(const CrustaceanWorkerOffice::Terms& terms) {
	auto* office = new CrustaceanWorkerOffice(terms);
	const UID id = office->interf.id();
	const uint64_t worker[2] = { id.first(), id.second() };
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_worker_office_hold(office, worker, completion); });
}
