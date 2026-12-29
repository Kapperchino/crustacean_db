#pragma once
#include "CrustaceanChore.h"
#include "CrustaceanWorkerDesk.h"
#include "CrustaceanWorkerHealth.h"
#include "CrustaceanWorkerIdentity.h"
#include "CrustaceanWorkerRelay.h"
#include "CrustaceanWorkerRoles.h"
#include "CrustaceanWorkerSnapshots.h"
#include "CrustaceanWorkerStorage.h"
#include "CrustaceanWorkerStores.h"

template class RequestStream<RecruitMasterRequest, false>;
template struct NetNotifiedQueue<RecruitMasterRequest, false>;

template class RequestStream<RegisterMasterRequest, false>;
template struct NetNotifiedQueue<RegisterMasterRequest, false>;

template class RequestStream<InitializeCommitProxyRequest, false>;
template struct NetNotifiedQueue<InitializeCommitProxyRequest, false>;

template class RequestStream<InitializeGrvProxyRequest, false>;
template struct NetNotifiedQueue<InitializeGrvProxyRequest, false>;

template class RequestStream<GetServerDBInfoRequest, false>;
template struct NetNotifiedQueue<GetServerDBInfoRequest, false>;
template class GetEncryptCipherKeys<ServerDBInfo>;

static RoleLineageCollector roleLineageCollector;

Future<std::vector<Endpoint>> broadcastDBInfoRequest(UpdateServerDBInfoRequest const& req,
                                                     int const& sendAmount,
                                                     Optional<Endpoint> const& sender,
                                                     bool const& sendReply) {
	auto relayed = crustaceanWorkerRelay(req, sendAmount, sender);
	return !sendReply ? relayed : map(relayed, [reply = req.reply](const std::vector<Endpoint>& notUpdated) {
		reply.send(notUpdated);
		return notUpdated;
	});
}

static Future<Void> extractClientInfo(Reference<AsyncVar<ServerDBInfo> const> db,
                                      Reference<AsyncVar<ClientDBInfo>> info) {
	struct Known {
		std::vector<UID> commitProxyIds, grvProxyIds;
		std::vector<CommitProxyInterface> commitProxies;
		std::vector<GrvProxyInterface> grvProxies;
	};
	const auto publish = [db, info, known = std::make_shared<Known>()]() {
		ClientDBInfo client = db->get().client;
		shrinkProxyList(
		    client, known->commitProxyIds, known->commitProxies, known->grvProxyIds, known->grvProxies);
		info->setUnconditional(client);
		return true;
	};
	publish();
	return crustaceanRounds([db]() { return db->onChange(); }, publish);
}

Database openDBOnServer(Reference<AsyncVar<ServerDBInfo> const> const& db,
                        TaskPriority taskID,
                        LockAware lockAware,
                        EnableLocalityLoadBalance enableLocalityLoadBalance) {
	auto info = makeReference<AsyncVar<ClientDBInfo>>();
	auto cx = DatabaseContext::create(info,
	                                  extractClientInfo(db, info),
	                                  enableLocalityLoadBalance ? db->get().myLocality : LocalityData(),
	                                  enableLocalityLoadBalance,
	                                  taskID,
	                                  lockAware);
	cx->globalConfig->init(db, std::addressof(db->get().client));
	cx->globalConfig->trigger(samplingFrequency, samplingProfilerUpdateFrequency);
	cx->globalConfig->trigger(samplingWindow, samplingProfilerUpdateWindow);
	return cx;
}

struct ErrorInfo {
	Error error;
	Role role;
	UID id;
};

Future<Void> handleIOErrors(Future<Void> actor, IClosable* store, UID id, Future<Void> onClosed = Void()) {
	return crustaceanWorkerSupervise(actor, actor.isReady() ? Never() : store->getError(), onClosed, id);
}

extern "C" int32_t crustacean_worker_disk_timed_out() {
	return bool(g_network->global(INetwork::enASIOTimedOut)) ||
	       (g_network->isSimulated() &&
	        bool(g_simulator->getCurrentProcess()->machine->machineProcess->global(INetwork::enASIOTimedOut)));
}

StringRef testingStoragePrefix = "testingstorage-"_sr;
StringRef tlogQueueExtension = "fdq"_sr;
std::string validationFilename = "_validate";

struct TLogOptions {
	TLogOptions() = default;
	TLogOptions(TLogVersion v, TLogSpillType s) : version(v), spillType(s) {}
	operator CrustaceanWorkerLogOptions() const { return { uint32_t(version), uint32_t(spillType) }; }
	DiskQueueVersion getDiskQueueVersion() const { return crustaceanWorkerQueueVersion(*this); }

	TLogVersion version = TLogVersion::DEFAULT;
	TLogSpillType spillType = TLogSpillType::UNSET;
};

TLogFn tLogFnForOptions(TLogOptions) {
	return tLog;
}

struct DiskStore {
	enum COMPONENT { TLogData, Storage, BlobWorker, UNSET };

	UID storeID = UID();
	std::string filename = "";
	std::string logQueue = "";
	COMPONENT storedComponent = UNSET;
	KeyValueStoreType storeType = KeyValueStoreType::END;
	TLogOptions tLogOptions;
};

DiskStore::COMPONENT storedComponent(CrustaceanWorkerComponent component) {
	switch (component) {
	case CrustaceanWorkerComponent::Storage:
	case CrustaceanWorkerComponent::TestingStorage:
		return DiskStore::Storage;
	case CrustaceanWorkerComponent::Log:
		return DiskStore::TLogData;
	case CrustaceanWorkerComponent::BlobWorker:
		return DiskStore::BlobWorker;
	}
	UNREACHABLE();
}

std::vector<DiskStore> getDiskStores(std::string folder) {
	std::vector<DiskStore> result;
	for (const auto& found : crustaceanWorkerStores(folder)) {
		result.push_back({ found.id,
		                   joinPath(folder, found.file),
		                   joinPath(folder, found.queue),
		                   storedComponent(found.component),
		                   found.engine,
		                   TLogOptions(found.logVersion, found.spill) });
	}
	return result;
}

std::string storageFileName(std::string folder, bool isTss, KeyValueStoreType type, UID id) {
	return joinPath(folder,
	                crustaceanWorkerStoreFile(isTss ? CrustaceanWorkerComponent::TestingStorage
	                                                : CrustaceanWorkerComponent::Storage,
	                                          type,
	                                          id));
}

std::string blobWorkerFileName(std::string folder, KeyValueStoreType type, UID id) {
	return joinPath(folder, crustaceanWorkerStoreFile(CrustaceanWorkerComponent::BlobWorker, type, id));
}

std::string logFileName(std::string folder, TLogOptions options, KeyValueStoreType type, UID id) {
	return joinPath(folder, crustaceanWorkerLogFile(options, type, id));
}

std::string logQueueName(std::string folder, TLogOptions options, UID id) {
	return joinPath(folder, crustaceanWorkerLogQueue(options, id));
}

std::string restoredLogQueueName(std::string folder, const DiskStore& store) {
	return store.logQueue;
}

std::vector<UID> storesOnDisk(std::string folder, bool includePartialStores) {
	return crustaceanWorkerStoreIds(
	    folder, includePartialStores ? CrustaceanWorkerSelection::All : CrustaceanWorkerSelection::Complete);
}

Future<Void> registrationClient(
    Reference<AsyncVar<Optional<ClusterControllerFullInterface>> const> ccInterface,
    WorkerInterface interf,
    Reference<AsyncVar<ClusterControllerPriorityInfo>> asyncPriorityInfo,
    ProcessClass initialClass,
    Reference<AsyncVar<Optional<DataDistributorInterface>> const> ddInterf,
    Reference<AsyncVar<Optional<RatekeeperInterface>> const> rkInterf,
    Reference<AsyncVar<Optional<std::pair<int64_t, BlobManagerInterface>>> const> bmInterf,
    Reference<AsyncVar<Optional<BlobMigratorInterface>> const> blobMigratorInterf,
    Reference<AsyncVar<Optional<EncryptKeyProxyInterface>> const> ekpInterf,
    Reference<AsyncVar<Optional<ConsistencyScanInterface>> const> csInterf,
    Reference<AsyncVar<bool> const> degraded,
    Reference<IClusterConnectionRecord> connRecord,
    Reference<AsyncVar<std::set<std::string>> const> issues,
    Reference<ConfigNode> configNode,
    Reference<LocalConfiguration> localConfig,
    ConfigBroadcastInterface configBroadcastInterface,
    Reference<AsyncVar<ServerDBInfo>> dbInfo,
    Promise<Void> recoveredDiskFiles,
    Reference<AsyncVar<Optional<UID>>> clusterId) {
	return crustaceanWorkerRegister({ ccInterface,
	                                  interf,
	                                  asyncPriorityInfo,
	                                  initialClass,
	                                  ddInterf,
	                                  rkInterf,
	                                  bmInterf,
	                                  blobMigratorInterf,
	                                  ekpInterf,
	                                  csInterf,
	                                  degraded,
	                                  connRecord,
	                                  issues,
	                                  localConfig,
	                                  configBroadcastInterface,
	                                  dbInfo,
	                                  recoveredDiskFiles,
	                                  clusterId });
}

Future<Void> receiveDBInfo(UpdateServerDBInfoRequest req,
                           const ServerDBInfo& localInfo,
                           const WorkerInterface& interf,
                           Reference<AsyncVar<Optional<ClusterControllerFullInterface>> const> ccInterface,
                           Reference<AsyncVar<ServerDBInfo>> dbInfo) {
	const auto receipt = crustaceanWorkerReceive(localInfo, dbInfo->get(), ccInterface->get());
	const Endpoint reader = interf.updateServerDBInfo.getEndpoint();
	switch (receipt) {
	case CrustaceanWorkerReceipt::Outdated:
		req.broadcastInfo.push_back(reader);
		req.reply.send(req.broadcastInfo);
		return Future<Void>();
	case CrustaceanWorkerReceipt::New:
		crustaceanWorkerAnnounce(localInfo);
		dbInfo->set(localInfo);
		break;
	case CrustaceanWorkerReceipt::FromAnotherController:
	case CrustaceanWorkerReceipt::Known:
		break;
	}
	const bool current = receipt != CrustaceanWorkerReceipt::FromAnotherController;
	return success(broadcastDBInfoRequest(
	    req, SERVER_KNOBS->DBINFO_SEND_AMOUNT, current ? Optional<Endpoint>() : reader, true));
}

bool addressInDbAndPrimaryDc(const NetworkAddress& address, Reference<AsyncVar<ServerDBInfo> const> dbInfo) {
	return crustaceanWorkerLivesIn(CrustaceanWorkerQuarter::Primary, address, dbInfo->get());
}

bool addressInDbAndPrimarySatelliteDc(const NetworkAddress& address, Reference<AsyncVar<ServerDBInfo> const> dbInfo) {
	return crustaceanWorkerLivesIn(CrustaceanWorkerQuarter::Satellite, address, dbInfo->get());
}

bool addressInDbAndRemoteDc(const NetworkAddress& address, Reference<AsyncVar<ServerDBInfo> const> dbInfo) {
	return crustaceanWorkerLivesIn(CrustaceanWorkerQuarter::Remote, address, dbInfo->get());
}

bool addressIsRemoteLogRouter(const NetworkAddress& address, Reference<AsyncVar<ServerDBInfo> const> dbInfo) {
	return crustaceanWorkerLivesIn(CrustaceanWorkerQuarter::RemoteRouters, address, dbInfo->get());
}

Future<Void> healthMonitor(Reference<AsyncVar<Optional<ClusterControllerFullInterface>> const> ccInterface,
                           WorkerInterface interf,
                           LocalityData locality,
                           Reference<AsyncVar<ServerDBInfo> const> dbInfo,
                           Reference<AsyncVar<bool>> enablePrimaryTxnSystemHealthCheck) {
	return crustaceanWorkerWatchPeers(ccInterface, interf.addresses(), dbInfo, enablePrimaryTxnSystemHealthCheck);
}

#if (defined(__linux__) || defined(__FreeBSD__)) && defined(USE_GPERFTOOLS)
std::set<std::thread::id> profiledThreads;

int filter_in_thread(void* arg) {
	return profiledThreads.count(std::this_thread::get_id()) > 0 ? 1 : 0;
}
#endif

void registerThreadForProfiling() {
#if (defined(__linux__) || defined(__FreeBSD__)) && defined(USE_GPERFTOOLS)
	profiledThreads.insert(std::this_thread::get_id());
	const int num_levels = 100;
	void* pc[num_levels];
	backtrace(pc, num_levels);
#endif
}

void updateCpuProfiler(ProfilerRequest req) {
	switch (req.type) {
	case ProfilerRequest::Type::GPROF:
#if (defined(__linux__) || defined(__FreeBSD__)) && defined(USE_GPERFTOOLS) && !defined(VALGRIND)
		switch (req.action) {
		case ProfilerRequest::Action::ENABLE: {
			const char* path = (const char*)req.outputFile.begin();
			ProfilerOptions* options = new ProfilerOptions();
			options->filter_in_thread = &filter_in_thread;
			options->filter_in_thread_arg = nullptr;
			ProfilerStartWithOptions(path, options);
			break;
		}
		case ProfilerRequest::Action::DISABLE:
			ProfilerStop();
			break;
		case ProfilerRequest::Action::RUN:
			ASSERT(false);
			break;
		}
#endif
		break;
	case ProfilerRequest::Type::FLOW:
		switch (req.action) {
		case ProfilerRequest::Action::ENABLE:
			startProfiling(g_network, {}, req.outputFile);
			break;
		case ProfilerRequest::Action::DISABLE:
			stopProfiling();
			break;
		case ProfilerRequest::Action::RUN:
			ASSERT(false);
			break;
		}
		break;
	default:
		ASSERT(false);
		break;
	}
}

void runHeapProfiler(const char* msg) {
#if defined(__linux__) && defined(USE_GPERFTOOLS) && !defined(VALGRIND)
	if (IsHeapProfilerRunning()) {
		HeapProfilerDump(msg);
	} else {
		TraceEvent("ProfilerError").detail("Message", "HeapProfiler not running");
	}
#else
	TraceEvent("ProfilerError").detail("Message", "HeapProfiler Unsupported");
#endif
}

bool checkHighMemory(int64_t threshold, bool* error) {
#if defined(__linux__) && defined(USE_GPERFTOOLS) && !defined(VALGRIND)
	*error = false;
	uint64_t page_size = sysconf(_SC_PAGESIZE);
	int fd = open("/proc/self/statm", O_RDONLY | O_CLOEXEC);
	if (fd < 0) {
		TraceEvent("OpenStatmFileFailure").log();
		*error = true;
		return false;
	}

	const int buf_sz = 256;
	char stat_buf[buf_sz];
	ssize_t stat_nread = read(fd, stat_buf, buf_sz);
	if (stat_nread < 0) {
		TraceEvent("ReadStatmFileFailure").log();
		*error = true;
		return false;
	}

	uint64_t vmsize, rss;
	sscanf(stat_buf, "%lu %lu", &vmsize, &rss);
	rss *= page_size;
	if (rss >= threshold) {
		return true;
	}
#else
	TraceEvent("CheckHighMemoryUnsupported").log();
	*error = true;
#endif
	return false;
}

using StorageDiskCleaner = CrustaceanWorkerCleaner;

Future<Void> storageServerRollbackRebooter(CrustaceanWorkerTenants* runningStorages,
                                           CrustaceanWorkerCleaners* storageCleaners,
                                           Future<Void> prevStorageServer,
                                           KeyValueStoreType storeType,
                                           std::string filename,
                                           UID id,
                                           LocalityData locality,
                                           bool isTss,
                                           Reference<AsyncVar<ServerDBInfo> const> db,
                                           std::string folder,
                                           ActorCollection* filesClosed,
                                           int64_t memoryLimit,
                                           IKeyValueStore* store,
                                           bool validateDataFiles,
                                           Promise<Void>* rebootKVStore) {
	return crustaceanWorkerKeepStorage({ runningStorages,
	                                     storageCleaners,
	                                     storeType,
	                                     filename,
	                                     id,
	                                     locality,
	                                     isTss,
	                                     db,
	                                     folder,
	                                     filesClosed,
	                                     memoryLimit,
	                                     store,
	                                     validateDataFiles,
	                                     rebootKVStore },
	                                   prevStorageServer);
}

void publishRoles() {
	StringMetricHandle("Roles"_sr) = Standalone<StringRef>(crustaceanWorkerRoles());
	StringMetricHandle("RolesWithIDs"_sr) = Standalone<StringRef>(crustaceanWorkerRolesWithIds());
}

void startRole(const Role& role,
               UID roleId,
               UID workerId,
               const std::map<std::string, std::string>& details,
               const std::string& origination) {
	if (role.includeInTraceRoles) {
		addTraceRole(role.abbreviation);
	}
	if (g_network->isSimulated())
		g_simulator->addRole(g_network->getLocalAddress(), role.roleName);
	crustaceanWorkerRoleBegins(role, roleId, workerId, details, origination);
	publishRoles();
}

void endRole(const Role& role, UID id, std::string reason, bool ok, Error e) {
	crustaceanWorkerRoleEnds(role, id, reason, ok, e);
	latestEventCache.clear(id.shortString());
	publishRoles();
	if (g_network->isSimulated())
		g_simulator->removeRole(g_network->getLocalAddress(), role.roleName);
	if (role.includeInTraceRoles) {
		removeTraceRole(role.abbreviation);
	}
}

using WorkerSnapshots = CrustaceanWorkerSnapshots;

class SharedLogsKey {
	TLogVersion logVersion;
	TLogSpillType spillType;
	KeyValueStoreType storeType;

public:
	SharedLogsKey(const TLogOptions& options, KeyValueStoreType kvst)
	  : logVersion(options.version), spillType(options.spillType), storeType(kvst) {
		if (logVersion >= TLogVersion::V5)
			spillType = TLogSpillType::UNSET;
	}

	bool operator<(const SharedLogsKey& other) const {
		return std::tie(logVersion, spillType, storeType) <
		       std::tie(other.logVersion, other.spillType, other.storeType);
	}
};

struct SharedLogsValue {
	Future<Void> actor = Void();
	UID uid = UID();
	PromiseStream<InitializeTLogRequest> requests;

};

static const std::string clusterIdFilename = "clusterId";

#include "CrustaceanWorkerUpkeep.h"

Future<Void> createClusterIdFile(std::string folder, UID clusterId) {
	return crustaceanWorkerKeepClusterId(folder, clusterId);
}

Future<Void> deleteStorageFile(KeyValueStoreType storeType,
                               std::string filename,
                               UID storeID,
                               int64_t memoryLimit,
                               Reference<AsyncVar<ServerDBInfo>> dbInfo) {
	return crustaceanWorkerDeleteStore(storeType, filename, storeID, memoryLimit, dbInfo);
}

Future<Void> cleanupStaleStorageDisk(Reference<AsyncVar<ServerDBInfo>> dbInfo,
                                     CrustaceanWorkerCleaners* cleaners,
                                     UID storeID,
                                     StorageDiskCleaner cleaner,
                                     int64_t memoryLimit) {
	return crustaceanWorkerClean(dbInfo, cleaners, storeID, cleaner, memoryLimit);
}

void cleanupStorageDisks(Reference<AsyncVar<ServerDBInfo>> dbInfo,
                         std::unordered_map<UID, StorageDiskCleaner>& storageCleaners,
                         int64_t memoryLimit) {
	for (auto& cleaner : storageCleaners) {
		if (cleaner.second.future.isReady()) {
			CODE_PROBE(true, "Cleanup stale disk stores for double recruitment");
			cleaner.second.future =
			    cleanupStaleStorageDisk(dbInfo, &storageCleaners, cleaner.first, cleaner.second, memoryLimit);
		}
	}
}

static std::set<int> const& normalWorkerErrors() {
	static const std::set<int> errors{ error_code_please_reboot,
		                               error_code_please_reboot_delete,
		                               error_code_local_config_changed,
		                               error_code_invalid_cluster_id };
	return errors;
}

ClusterControllerPriorityInfo getCCPriorityInfo(std::string filePath, ProcessClass processClass) {
	ClusterControllerPriorityInfo initial(ProcessClass(processClass.classType(), ProcessClass::CommandLineSource)
	                                          .machineClassFitness(ProcessClass::ClusterController),
	                                      false,
	                                      ClusterControllerPriorityInfo::FitnessUnknown);
	if (!fileExists(filePath)) {
		return initial;
	}
	auto saved = crustaceanWorkerReadPriority(filePath, readFileBytes(filePath, 1000));
	return saved.readable
	           ? ClusterControllerPriorityInfo(saved.classFitness, saved.excluded, saved.dataCenterFitness)
	           : initial;
}

static const std::string versionFileName = "sw-version";

Future<SWVersion> testSoftwareVersionCompatibility(std::string folder, ProtocolVersion currentVersion) {
	return crustaceanWorkerCompatible(folder, currentVersion);
}

Future<Void> updateNewestSoftwareVersion(std::string folder,
                                         ProtocolVersion currentVersion,
                                         ProtocolVersion latestVersion,
                                         ProtocolVersion minCompatibleVersion) {
	return crustaceanWorkerRecordVersion(folder, SWVersion(latestVersion, currentVersion, minCompatibleVersion));
}

Future<Void> testAndUpdateSoftwareVersionCompatibility(std::string dataFolder, UID processIDUid) {
	return crustaceanWorkerCheckVersion(dataFolder, processIDUid);
}

static const std::string swversionTestDirName = "sw-version-test";

Future<UID> createAndLockProcessIdFile(std::string folder) {
	platform::createDirectory(folder);
	return crustaceanWorkerProcessId(folder);
}

extern void setupStackSignal();

Optional<UID> readClusterId(std::string filePath) {
	if (!fileExists(filePath)) {
		return Optional<UID>();
	}
	return crustaceanWorkerReadId(readFileBytes(filePath, 10000));
}

#include "CrustaceanWorkerOffice.h"
#include "CrustaceanWorkerProcess.h"

const Role Role::WORKER("Worker", "WK", false);
const Role Role::STORAGE_SERVER("StorageServer", "SS");
const Role Role::TESTING_STORAGE_SERVER("TestingStorageServer", "ST");
const Role Role::TRANSACTION_LOG("TLog", "TL");
const Role Role::SHARED_TRANSACTION_LOG("SharedTLog", "SL", false);
const Role Role::COMMIT_PROXY("CommitProxyServer", "CP");
const Role Role::GRV_PROXY("GrvProxyServer", "GP");
const Role Role::MASTER("MasterServer", "MS");
const Role Role::RESOLVER("Resolver", "RV");
const Role Role::CLUSTER_CONTROLLER("ClusterController", "CC");
const Role Role::TESTER("Tester", "TS");
const Role Role::LOG_ROUTER("LogRouter", "LR");
const Role Role::DATA_DISTRIBUTOR("DataDistributor", "DD");
const Role Role::RATEKEEPER("Ratekeeper", "RK");
const Role Role::BLOB_MANAGER("BlobManager", "BM");
const Role Role::BLOB_WORKER("BlobWorker", "BW");
const Role Role::BLOB_MIGRATOR("BlobMigrator", "MG");
const Role Role::STORAGE_CACHE("StorageCache", "SC");
const Role Role::COORDINATOR("Coordinator", "CD");
const Role Role::BACKUP("Backup", "BK");
const Role Role::ENCRYPT_KEY_PROXY("EncryptKeyProxy", "EP");
const Role Role::CONSISTENCYSCAN("ConsistencyScan", "CS");
