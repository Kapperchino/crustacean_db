#include "CrustaceanRateArrival.h"
#include "CrustaceanRateCluster.h"
#include "CrustaceanFlow.h"
#include "CrustaceanTag.h"
#include "CrustaceanThrottling.h"
#include "CrustaceanTranslated.h"
#include "fdbclient/BlobWorkerInterface.h"
#include "fdbclient/SystemData.h"
#include "fdbrpc/FailureMonitor.h"
#include "fdbrpc/simulator.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/QuietDatabase.h"
#include "fdbserver/RatekeeperInterface.h"
#include "fdbserver/ServerDBInfo.actor.h"
#include "fdbserver/WaitFailure.h"
#include "fdbserver/WorkerInterface.actor.h"
#include "flow/actorcompiler.h"

using ServerView = Reference<AsyncVar<ServerDBInfo> const>;

namespace {

constexpr int64_t ABSENT = std::numeric_limits<int64_t>::min();

struct Uid {
	uint64_t first, second;

	UID id() const { return UID(first, second); }
};

Uid toUid(const UID& id) {
	return { id.first(), id.second() };
}

template <class T>
struct Visitor {
	void* context;
	void (*visit)(void* context, T);

	void operator()(T item) const { visit(context, item); }
};

struct Buffer {
	int64_t target, spring;
};

struct LimitKnobs {
	Buffer storage, log;
	double versionDifference;
	int64_t durabilityLag;
	double blobLag, leastRate, mostRate;
};

struct RateKnobs {
	LimitKnobs normal{ { SERVER_KNOBS->TARGET_BYTES_PER_STORAGE_SERVER, SERVER_KNOBS->SPRING_BYTES_STORAGE_SERVER },
		               { SERVER_KNOBS->TARGET_BYTES_PER_TLOG, SERVER_KNOBS->SPRING_BYTES_TLOG },
		               SERVER_KNOBS->MAX_TL_SS_VERSION_DIFFERENCE,
		               SERVER_KNOBS->TARGET_DURABILITY_LAG_VERSIONS,
		               SERVER_KNOBS->TARGET_BW_LAG,
		               SERVER_KNOBS->RATEKEEPER_MIN_RATE,
		               SERVER_KNOBS->RATEKEEPER_MAX_RATE };
	LimitKnobs batch{ { SERVER_KNOBS->TARGET_BYTES_PER_STORAGE_SERVER_BATCH,
		                SERVER_KNOBS->SPRING_BYTES_STORAGE_SERVER_BATCH },
		              { SERVER_KNOBS->TARGET_BYTES_PER_TLOG_BATCH, SERVER_KNOBS->SPRING_BYTES_TLOG_BATCH },
		              SERVER_KNOBS->MAX_TL_SS_VERSION_DIFFERENCE_BATCH,
		              SERVER_KNOBS->TARGET_DURABILITY_LAG_VERSIONS_BATCH,
		              SERVER_KNOBS->TARGET_BW_LAG_BATCH,
		              SERVER_KNOBS->RATEKEEPER_BATCH_MIN_RATE,
		              SERVER_KNOBS->RATEKEEPER_BATCH_MAX_RATE };
	double folding = SERVER_KNOBS->SMOOTHING_AMOUNT;
	double slowFolding = SERVER_KNOBS->SLOW_SMOOTHING_AMOUNT;
	double transactionSize = CLIENT_KNOBS->TRANSACTION_SIZE_LIMIT;
	double transactionsPerByte = SERVER_KNOBS->MAX_TRANSACTIONS_PER_BYTE;
	int64_t leastSpace = SERVER_KNOBS->MIN_AVAILABLE_SPACE;
	double leastSpaceRatio = SERVER_KNOBS->MIN_AVAILABLE_SPACE_RATIO;
	int64_t readableVersions = SERVER_KNOBS->MAX_READ_TRANSACTION_LIFE_VERSIONS;
	int64_t versionsPerSecond = SERVER_KNOBS->VERSIONS_PER_SECOND;
	double initialLagMultiplier = SERVER_KNOBS->INITIAL_DURABILITY_LAG_MULTIPLIER;
	double lagReduction = SERVER_KNOBS->DURABILITY_LAG_REDUCTION_RATE;
	double lagIncrease = SERVER_KNOBS->DURABILITY_LAG_INCREASE_RATE;
	int64_t lagLeeway = SERVER_KNOBS->DURABILITY_LAG_UNLIMITED_THRESHOLD;
	double defaultRate = SERVER_KNOBS->RATEKEEPER_DEFAULT_LIMIT;
	double listTimeout = SERVER_KNOBS->STORAGE_SERVER_LIST_FETCH_TIMEOUT;
	double explanationOdds = SERVER_KNOBS->RATEKEEPER_LIMIT_REASON_SAMPLE_RATE;
	int32_t sparedMachines = SERVER_KNOBS->MAX_MACHINES_FALLING_BEHIND;
	int32_t leastSamples = SERVER_KNOBS->NEEDED_TPS_HISTORY_SAMPLES;
	int32_t mostSamples = SERVER_KNOBS->MAX_TPS_HISTORY_SAMPLES;
	uint8_t explanations = SERVER_KNOBS->RATEKEEPER_PRINT_LIMIT_REASON;
};

struct BlobKnobs {
	double usualLag = SERVER_KNOBS->TARGET_BW_LAG;
	double estimationInterval = SERVER_KNOBS->BW_ESTIMATION_INTERVAL;
	double risingRatio = SERVER_KNOBS->BW_LAG_INCREASE_AMOUNT;
	double fallingRatio = SERVER_KNOBS->BW_LAG_DECREASE_AMOUNT;
	double longestBlock = SERVER_KNOBS->BW_MAX_BLOCKED_INTERVAL;
	double logInterval = SERVER_KNOBS->BW_RW_LOGGING_INTERVAL;
	double fetchInterval = SERVER_KNOBS->BW_FETCH_WORKERS_INTERVAL;
	int64_t versionsPerSecond = SERVER_KNOBS->VERSIONS_PER_SECOND;
	double patienceEnd = FLOW_KNOBS->SIM_SPEEDUP_AFTER_SECONDS + SERVER_KNOBS->BW_RK_SIM_QUIESCE_DELAY;
	double mostRecoveries = CLIENT_KNOBS->MAX_GENERATIONS;
	int32_t leastHistory = SERVER_KNOBS->MIN_BW_HISTORY;
	uint8_t throttling = SERVER_KNOBS->BW_THROTTLING_ENABLED;
};

struct RatekeeperKnobs {
	RateKnobs rate;
	BlobKnobs blob;
	Buffer throttling{ SERVER_KNOBS->AUTO_TAG_THROTTLE_STORAGE_QUEUE_BYTES,
		               SERVER_KNOBS->AUTO_TAG_THROTTLE_SPRING_BYTES_STORAGE_SERVER };
	double metricInterval = SERVER_KNOBS->METRIC_UPDATE_RATE;
	double jitterOffset = FLOW_KNOBS->DELAY_JITTER_OFFSET;
	double listInterval = SERVER_KNOBS->SERVER_LIST_DELAY;
	double censusInterval = SERVER_KNOBS->RATEKEEPER_MONITOR_SS_DELAY;
	double measurementInterval = SERVER_KNOBS->TAG_MEASUREMENT_INTERVAL;
	double pushInterval = SERVER_KNOBS->TAG_THROTTLE_PUSH_INTERVAL;
	double limitedRatio = SERVER_KNOBS->LAST_LIMITED_RATIO;
	int64_t leastWriteRate = SERVER_KNOBS->MIN_TAG_WRITE_PAGES_RATE;
	int64_t hardStorageLimit = SERVER_KNOBS->STORAGE_HARD_LIMIT_BYTES;
	int32_t mostExcess = SERVER_KNOBS->RATEKEEPER_MONITOR_SS_THRESHOLD;
	int32_t mostGrvProxies = CLIENT_KNOBS->DEFAULT_MAX_GRV_PROXIES;
	int32_t commitProxyShare = CLIENT_KNOBS->DEFAULT_COMMIT_GRV_PROXIES_RATIO;
	uint8_t enforcement = SERVER_KNOBS->ENFORCE_TAG_THROTTLING_ON_PROXIES;
	uint8_t publication = SERVER_KNOBS->GLOBAL_TAG_THROTTLING_REPORT_ONLY;
};

struct Figures {
	double tpsLimit, releasedTps, tpsBasis;
	Uid culprit;
	uint64_t grvProxies;
	int64_t worstFreeSpaceStorage, worstFreeSpaceLog;
	int64_t worstStorageQueue, limitingStorageQueue, worstLogQueue;
	int64_t diskUsage;
	int64_t worstVersionLag, limitingVersionLag;
	int64_t worstDurabilityLag, limitingDurabilityLag;
	int32_t reason, storageServers, logs;
	uint8_t supply;
};

struct QueueReport {
	int64_t instance, durable, input;
	int64_t free, total, used, available;
};

template <class Reply>
QueueReport toQueueReport(const Reply& reply) {
	return { reply.instanceID,        reply.bytesDurable,       reply.bytesInput,        reply.storageBytes.free,
		     reply.storageBytes.total, reply.storageBytes.used, reply.storageBytes.available };
}

struct StorageReport {
	QueueReport queue;
	int64_t version, durableVersion;
	double processorUsage, diskUsage;
};

struct LogReport {
	QueueReport queue;
	int64_t version;
};

struct Profile {
	Uid id;
	CrustaceanKey zone, datacenter;
	int32_t hasZone, hasDatacenter, isTesting, isOpen;
};

struct WriteCost {
	int32_t operations;
	uint64_t cost;
};

struct Bill {
	Uid ratekeeper;
	double elapsed;
	CrustaceanKey tag;
	WriteCost cost;
	uint64_t totalCost;
	int32_t isMajor;
};

struct TagRequests {
	CrustaceanRateTag tag;
	int32_t count;
};

struct RateDemand {
	Uid requester;
	int64_t released, batchReleased, version;
	int32_t isDetailed;
};

struct ServerCost {
	Uid server;
	CrustaceanRateTag tag;
	WriteCost cost;
};

struct StorageHealth {
	Uid id;
	int64_t queue, durabilityLag;
	double diskUsage, processorUsage;
};

struct LogQueue {
	Uid id;
	int64_t queue;
};

struct ClientLimit {
	CrustaceanRateTag tag;
	int32_t urgency;
	CrustaceanLimit limit;
};

struct TagRate {
	CrustaceanRateTag tag;
	double rate;
};

template <class T>
struct Slice {
	const T* first;
	size_t count;

	const T* begin() const { return first; }
	const T* end() const { return first + count; }
};

enum class Throttling : int32_t { Unchanged, Clients, Proxies };

struct Grant {
	double rate, batchRate, lease, limit;
	int64_t worstStorageQueue, limitingStorageQueue;
	int64_t worstDurabilityLag, limitingDurabilityLag;
	int64_t worstLogQueue;
	Slice<StorageHealth> storage;
	Slice<LogQueue> logQueues;
	Slice<ClientLimit> clientLimits;
	Slice<TagRate> quotas;
	int32_t isBatchLimited;
	Throttling throttling;
};

struct View {
	CrustaceanKey remote;
	int32_t hasRemote, isRecovering;
};

struct SupplyMetrics {
	Int64MetricHandle limit, reason;
	Reference<EventCacheHolder> update;

	explicit SupplyMetrics(const std::string& context)
	  : limit(StringRef("Ratekeeper.TPSLimit" + context)), reason(StringRef("Ratekeeper.Reason" + context)),
	    update(makeReference<EventCacheHolder>("RkUpdate" + context)) {}
};

struct World {
	RatekeeperInterface interface;
	ServerView view;
	Database database;
	Int64MetricHandle throughput{ "Ratekeeper.ActualTPS"_sr };
	SupplyMetrics normal{ "" }, batch{ "Batch" };
	Optional<Key> remote;

	World(const RatekeeperInterface& interface, const ServerView& view, const Database& database)
	  : interface(interface), view(view), database(database) {}

	SupplyMetrics& metrics(const Figures& figures) { return figures.supply ? normal : batch; }
};

struct Fleet {
	std::vector<BlobWorkerInterface> workers;
	Version version;
};

struct Settings {
	Uid id;
	World* world;
	CrustaceanOwnedDatabase* database;
	RatekeeperKnobs knobs;
	CrustaceanTagKnobs tagKnobs;
	CrustaceanQuotaKnobs quotaKnobs;
	int32_t hasQuotas;
};

using Servers = std::vector<std::pair<StorageServerInterface, ProcessClass>>;

CrustaceanKey textOf(const Optional<Standalone<StringRef>>& text) {
	return toCrustacean(text.present() ? StringRef(text.get()) : StringRef());
}

template <class Reply>
CrustaceanOperation* toReport(Future<ErrorOr<Reply>> reply) {
	return toTranslated(reply, [](const ErrorOr<Reply>& reply) { return reply.present() ? toBox(reply.get()) : 0; });
}

template <class Request>
CrustaceanOperation* toRecovery(const RequestStream<Request>& stream) {
	return toOperation(IFailureMonitor::failureMonitor().onStateEqual(stream.getEndpoint(), FailureStatus(false)));
}

} // namespace

extern "C" {

uint64_t crustacean_ratekeeper_run(const Settings*, CrustaceanCompletion);

void crustacean_rate_world_drop(World* world) {
	delete world;
}
View crustacean_rate_world_view(World* world, Visitor<TLogInterface*> logs) {
	const ServerDBInfo& info = world->view->get();
	for (const auto& log : info.logSystemConfig.allLocalLogs()) {
		logs(new TLogInterface(log));
	}
	world->remote = info.logSystemConfig.getRemoteDcId();
	return { textOf(world->remote), world->remote.present(), info.recoveryState < RecoveryState::ACCEPTING_COMMITS };
}
CrustaceanOperation* crustacean_rate_world_change(World* world) {
	return toOperation(world->view->onChange());
}
CrustaceanOperation* crustacean_rate_world_rate_request(World* world) {
	return toArrival(world->interface.getRateInfo.getFuture());
}
CrustaceanOperation* crustacean_rate_world_halt_request(World* world) {
	return toArrival(world->interface.haltRatekeeper.getFuture());
}
CrustaceanOperation* crustacean_rate_world_cost_report(World* world) {
	return toArrival(world->interface.reportCommitCostEstimation.getFuture());
}
CrustaceanOperation* crustacean_rate_world_answer_health_checks(World* world) {
	return toOperation(waitFailureServer(world->interface.waitFailure.getFuture()));
}
CrustaceanOperation* crustacean_rate_world_announce_role(World* world) {
	return toOperation(traceRole(Role::RATEKEEPER, world->interface.id()));
}
CrustaceanOperation* crustacean_rate_world_blob_fleet(World* world) {
	auto version = std::make_shared<Version>(invalidVersion);
	return toTranslated(getBlobWorkers(world->database, true, version.get()),
	                    [version](const std::vector<BlobWorkerInterface>& workers) {
		                    return toBox(Fleet{ workers, *version });
	                    });
}
CrustaceanOperation* crustacean_rate_world_blocked_assignments(World* world) {
	const auto& manager = world->view->get().blobManager;
	if (!manager.present()) {
		return nullptr;
	}
	return toTranslated(
	    timeout(brokenPromiseToNever(manager.get().blobManagerBlockedReq.getReply(BlobManagerBlockedRequest())),
	            SERVER_KNOBS->BLOB_WORKER_TIMEOUT),
	    [](const Optional<BlobManagerBlockedReply>& reply) {
		    return uint64_t(reply.present() ? reply.get().blockedAssignments : ABSENT);
	    });
}
int32_t crustacean_rate_world_is_sped_up() {
	return g_network->isSimulated() && g_simulator->speedUpSimulation;
}
void crustacean_rate_world_discard_id() {
	deterministicRandom()->randomUniqueID();
}
void crustacean_rate_world_publish_throughput(World* world, double transactions) {
	world->throughput = int64_t(transactions);
}
void crustacean_rate_world_publish_limit(World* world, const Figures* figures, double unbounded) {
	SupplyMetrics& metrics = world->metrics(*figures);
	metrics.limit = std::min(unbounded, 1e6);
	metrics.reason = figures->reason;
}
void crustacean_rate_world_publish_figures(World* world,
                                      const Figures* figures,
                                      const CrustaceanRateCensus* census,
                                      double batchThroughput) {
	const std::string& name = world->metrics(*figures).update->trackingKey;
	const UID culprit = figures->culprit.id();
	TraceEvent(name.c_str(), world->interface.id())
	    .detail("TPSLimit", figures->tpsLimit)
	    .detail("Reason", figures->reason)
	    .detail("ReasonServerID", culprit == UID() ? std::string() : Traceable<UID>::toString(culprit))
	    .detail("ReleasedTPS", figures->releasedTps)
	    .detail("ReleasedBatchTPS", batchThroughput)
	    .detail("TPSBasis", figures->tpsBasis)
	    .detail("StorageServers", figures->storageServers)
	    .detail("GrvProxies", figures->grvProxies)
	    .detail("TLogs", figures->logs)
	    .detail("WorstFreeSpaceStorageServer", figures->worstFreeSpaceStorage)
	    .detail("WorstFreeSpaceTLog", figures->worstFreeSpaceLog)
	    .detail("WorstStorageServerQueue", figures->worstStorageQueue)
	    .detail("LimitingStorageServerQueue", figures->limitingStorageQueue)
	    .detail("WorstTLogQueue", figures->worstLogQueue)
	    .detail("TotalDiskUsageBytes", figures->diskUsage)
	    .detail("WorstStorageServerVersionLag", figures->worstVersionLag)
	    .detail("LimitingStorageServerVersionLag", figures->limitingVersionLag)
	    .detail("WorstStorageServerDurabilityLag", figures->worstDurabilityLag)
	    .detail("LimitingStorageServerDurabilityLag", figures->limitingDurabilityLag)
	    .detail("TagsAutoThrottled", census->automatic)
	    .detail("TagsAutoThrottledBusyRead", census->busyReads)
	    .detail("TagsAutoThrottledBusyWrite", census->busyWrites)
	    .detail("TagsManuallyThrottled", census->manual)
	    .detail("AutoThrottlingEnabled", bool(census->automation))
	    .trackLatest(name);
}

Transaction* crustacean_rate_survey_open(World* world) {
	return new Transaction(world->database);
}
Transaction* crustacean_rate_survey_blank() {
	return new Transaction();
}
void crustacean_rate_survey_close(Transaction* survey) {
	delete survey;
}
void crustacean_rate_survey_restart(Transaction* survey, World* world) {
	*survey = Transaction(world->database);
}
void crustacean_rate_survey_prepare(Transaction* survey, int32_t isPrivileged) {
	survey->setOption(FDBTransactionOptions::PRIORITY_SYSTEM_IMMEDIATE);
	if (isPrivileged) {
		survey->setOption(FDBTransactionOptions::READ_SYSTEM_KEYS);
		survey->setOption(FDBTransactionOptions::LOCK_AWARE);
	}
}
CrustaceanOperation* crustacean_rate_survey_servers(Transaction* survey) {
	return toTranslated(NativeAPI::getServerListAndProcessClasses(survey), toBox<Servers>);
}
CrustaceanOperation* crustacean_rate_survey_blob_ranges(Transaction* survey) {
	return toTranslated(survey->getRange(blobRangeKeys, 1),
	                    [](const RangeResult& ranges) { return uint64_t(!ranges.empty()); });
}
CrustaceanOperation* crustacean_rate_survey_recover(Transaction* survey, CrustaceanOutcome outcome) {
	return toOperation(survey->onError(toError(outcome)));
}
void crustacean_rate_servers_take(Servers* servers, Visitor<StorageServerInterface*> visitor) {
	for (const auto& [server, _] : *servers) {
		visitor(new StorageServerInterface(server));
	}
	delete servers;
}

void crustacean_rate_storage_drop(StorageServerInterface* storage) {
	delete storage;
}
Profile crustacean_rate_storage_profile(const StorageServerInterface* storage) {
	const auto zone = storage->locality.zoneId();
	const auto datacenter = storage->locality.dcId();
	return { toUid(storage->id()), textOf(zone),       textOf(datacenter),            zone.present(),
		     datacenter.present(), storage->isTss(), storage->isAcceptingRequests() };
}
void crustacean_rate_storage_locality(const StorageServerInterface* storage, Visitor<CrustaceanKey> visitor) {
	const std::string text = storage->locality.toString();
	visitor(toCrustacean(StringRef(text)));
}
int32_t crustacean_rate_storage_is_reached_like(const StorageServerInterface* first, const StorageServerInterface* second) {
	return first->getValue.getEndpoint() == second->getValue.getEndpoint();
}
CrustaceanOperation* crustacean_rate_storage_report(const StorageServerInterface* storage) {
	return toReport(storage->getQueuingMetrics.getReplyUnlessFailedFor(StorageQueuingMetricsRequest(), 0, 0));
}
StorageReport crustacean_rate_storage_report_take(StorageQueuingMetricsReply* reply, Visitor<CrustaceanBusyTag> busiest) {
	for (const auto& tag : reply->busiestTags) {
		busiest({ toCrustaceanTag(tag.tag), tag.rate, tag.fractionalBusyness });
	}
	StorageReport report{
		toQueueReport(*reply), reply->version, reply->durableVersion, reply->cpuUsage, reply->diskUsage
	};
	delete reply;
	return report;
}
CrustaceanOperation* crustacean_rate_storage_recovery(const StorageServerInterface* storage) {
	return toRecovery(storage->getQueuingMetrics);
}
CrustaceanOperation* crustacean_rate_storage_charge(const StorageServerInterface* storage, const Bill* bill) {
	return toOperation(
	    storage->updateCommitCostRequest.getReply(UpdateCommitCostRequest{ bill->ratekeeper.id(),
	                                                                       now(),
	                                                                       bill->elapsed,
	                                                                       TransactionTag(toRef(bill->tag)),
	                                                                       bill->cost.operations,
	                                                                       bill->cost.cost,
	                                                                       bill->totalCost,
	                                                                       bool(bill->isMajor),
	                                                                       ReplyPromise<Void>() }));
}

void crustacean_rate_log_drop(TLogInterface* log) {
	delete log;
}
Uid crustacean_rate_log_id(const TLogInterface* log) {
	return toUid(log->id());
}
CrustaceanOperation* crustacean_rate_log_report(const TLogInterface* log) {
	return toReport(log->getQueuingMetrics.getReplyUnlessFailedFor(TLogQueuingMetricsRequest(), 0, 0));
}
LogReport crustacean_rate_log_report_take(TLogQueuingMetricsReply* reply) {
	LogReport report{ toQueueReport(*reply), reply->v };
	delete reply;
	return report;
}
CrustaceanOperation* crustacean_rate_log_recovery(const TLogInterface* log) {
	return toRecovery(log->getQueuingMetrics);
}

int64_t crustacean_rate_fleet_take(Fleet* fleet, Visitor<BlobWorkerInterface*> visitor) {
	for (const auto& worker : fleet->workers) {
		visitor(new BlobWorkerInterface(worker));
	}
	const Version version = fleet->version;
	delete fleet;
	return version;
}
void crustacean_rate_blob_worker_drop(BlobWorkerInterface* worker) {
	delete worker;
}
Uid crustacean_rate_blob_worker_id(const BlobWorkerInterface* worker) {
	return toUid(worker->id());
}
CrustaceanOperation* crustacean_rate_blob_worker_oldest_version(const BlobWorkerInterface* worker, int64_t latest) {
	MinBlobVersionRequest request;
	request.grv = latest;
	return toTranslated(
	    timeout(brokenPromiseToNever(worker->minBlobVersionRequest.getReply(request)),
	            SERVER_KNOBS->BLOB_WORKER_TIMEOUT),
	    [](const Optional<MinBlobVersionReply>& reply) { return uint64_t(reply.present() ? reply.get().version : ABSENT); });
}

void crustacean_rate_request_drop(GetRateInfoRequest* request) {
	delete request;
}
RateDemand crustacean_rate_request_read(const GetRateInfoRequest* request, Visitor<TagRequests> tags) {
	for (const auto& [tag, count] : request->throttledTagCounts) {
		tags({ toCrustaceanTag(tag), int32_t(count) });
	}
	return { toUid(request->requesterID),
		     request->totalReleasedTransactions,
		     request->batchReleasedTransactions,
		     request->version,
		     request->detailed };
}
void crustacean_rate_request_answer(GetRateInfoRequest* request, const Grant* grant) {
	GetRateInfoReply reply;
	reply.transactionRate = grant->rate;
	reply.batchTransactionRate = grant->batchRate;
	reply.leaseDuration = grant->lease;
	if (grant->throttling == Throttling::Clients) {
		PrioritizedTransactionTagMap<ClientTagThrottleLimits> limits;
		for (const auto& [tag, urgency, limit] : grant->clientLimits) {
			limits[TransactionPriority(urgency)][TransactionTag(toRef(tag.text))] =
			    ClientTagThrottleLimits(limit.rate, limit.expiration);
		}
		reply.clientThrottledTags = std::move(limits);
	}
	if (grant->throttling == Throttling::Proxies) {
		TransactionTagMap<double> rates;
		for (const auto& [tag, rate] : grant->quotas) {
			rates[TransactionTag(toRef(tag.text))] = rate;
		}
		reply.proxyThrottledTags = std::move(rates);
	}
	HealthMetrics& health = reply.healthMetrics;
	health.worstStorageQueue = grant->worstStorageQueue;
	health.limitingStorageQueue = grant->limitingStorageQueue;
	health.worstStorageDurabilityLag = grant->worstDurabilityLag;
	health.limitingStorageDurabilityLag = grant->limitingDurabilityLag;
	health.worstTLogQueue = grant->worstLogQueue;
	health.tpsLimit = grant->limit;
	health.batchLimited = grant->isBatchLimited;
	for (const auto& [id, queue, lag, diskUsage, processorUsage] : grant->storage) {
		health.storageStats[id.id()] = { queue, lag, diskUsage, processorUsage };
	}
	for (const auto& [id, queue] : grant->logQueues) {
		health.tLogQueue[id.id()] = queue;
	}
	request->reply.send(reply);
}

void crustacean_rate_halt_request_drop(HaltRatekeeperRequest* request) {
	delete request;
}
Uid crustacean_rate_halt_request_requester(const HaltRatekeeperRequest* request) {
	return toUid(request->requesterID);
}
void crustacean_rate_halt_request_answer(HaltRatekeeperRequest* request) {
	request->reply.send(Void());
}

void crustacean_rate_cost_report_drop(ReportCommitCostEstimationRequest* report) {
	delete report;
}
void crustacean_rate_cost_report_read(const ReportCommitCostEstimationRequest* report, Visitor<ServerCost> visitor) {
	for (const auto& [server, costs] : report->ssTrTagCommitCost) {
		for (const auto& [tag, cost] : costs) {
			visitor({ toUid(server), toCrustaceanTag(tag), { cost.getOpsSum(), cost.getCostSum() } });
		}
	}
}
void crustacean_rate_cost_report_answer(ReportCommitCostEstimationRequest* report) {
	report->reply.send(Void());
}
}

Future<Void> ratekeeper(RatekeeperInterface const& interface, ServerView const& view) {
	Database database = openDBOnServer(view, TaskPriority::DefaultEndpoint, LockAware::True);
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		Settings settings{ toUid(interface.id()),
			                 new World(interface, view, database),
			                 toOwned(database),
			                 {},
			                 {},
			                 {},
			                 SERVER_KNOBS->GLOBAL_TAG_THROTTLING };
		return crustacean_ratekeeper_run(&settings, completion);
	});
}
