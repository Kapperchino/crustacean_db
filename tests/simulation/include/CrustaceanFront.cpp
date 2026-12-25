#include "CrustaceanCommitProxy.h"
#include "CrustaceanDatabase.h"
#include "CrustaceanLog.h"
#include "CrustaceanMemoryStore.h"
#include "fdbclient/BlobGranuleCommon.h"
#include "fdbclient/IdempotencyId.actor.h"
#include "fdbclient/KeyRangeMap.h"
#include "fdbclient/SystemData.h"
#include "fdbclient/Tenant.h"
#include "fdbrpc/simulator.h"
#include "fdbrpc/genericactors.actor.h"
#include "fdbserver/BlobManagerInterface.h"
#include "fdbserver/DataDistributorInterface.h"
#include "fdbserver/RatekeeperInterface.h"
#include "fdbserver/ServerDBInfo.actor.h"

class CrustaceanQuestion {
public:
	virtual ~CrustaceanQuestion() {}
	virtual void refuse(const Error&) = 0;
};

struct CrustaceanGranuleMap {
	Transaction transaction;
};

struct CrustaceanTidings {
	int64_t version;
	uint8_t batch;
	int32_t count;
};

struct CrustaceanBroadcast {
	const ReplyPromise<Void> reply;
	const std::vector<Endpoint> listeners;
	TxnStateRequest request;
};

struct CrustaceanProxyCrew {
	std::vector<OptionalInterface<TLogInterface>> logs;
};

namespace {

template <class Request>
struct Asked final : CrustaceanQuestion {
	template <class T>
	explicit Asked(T&& request) : request(std::forward<T>(request)) {}
	void refuse(const Error& error) override { request.reply.sendError(error); }

	Request request;
};

template <class Request>
Request& requestOf(CrustaceanQuestion* question) {
	return static_cast<Asked<Request>*>(question)->request;
}

template <class Request>
uint64_t accept(Request&& request) {
	CrustaceanQuestion* question = new Asked<Request>(std::move(request));
	return reinterpret_cast<uint64_t>(question);
}
template <class T>
uint64_t pack(const T& contents) {
	return encode(Standalone<StringRef>(StringRef(reinterpret_cast<const uint8_t*>(&contents), sizeof(T))));
}
uint64_t accept(ExpireIdempotencyIdRequest&& expired) {
	return pack(CrustaceanTidings{ expired.commitVersion, expired.batchIndexHighByte, -1 });
}
uint64_t accept(ExpectedIdempotencyIdCountForKey&& expected) {
	return pack(CrustaceanTidings{ expected.commitVersion, expected.batchIndexHighByte, expected.idempotencyIdCount });
}

template <class Request>
class Arrival final : public CrustaceanOperation, public SingleCallback<Request> {
public:
	explicit Arrival(FutureStream<Request> requests) : requests(requests) {}
	~Arrival() override {
		if (waker) {
			SingleCallback<Request>::remove();
			crustacean_waker_drop(waker);
		}
	}

	CrustaceanOutcome outcome() override {
		if (arrived.present()) {
			return { accept(std::move(arrived.get())), CrustaceanState::Ready, 0, 0 };
		}
		if (failure.isValid()) {
			return failed(failure);
		}
		if (!requests.isReady()) {
			return { 0, CrustaceanState::Pending, 0, 0 };
		}
		if (requests.isError()) {
			return failed(requests.getError());
		}
		return { accept(requests.pop()), CrustaceanState::Ready, 0, 0 };
	}

	void listen(CrustaceanWaker* replacement) override {
		CrustaceanWaker* previous = std::exchange(waker, replacement);
		if (previous) {
			crustacean_waker_drop(previous);
		} else {
			FutureStream<Request>(requests).addCallbackAndClear(this);
		}
	}

	void fire(const Request& request) override { receive(request); }
	void fire(Request&& request) override { receive(std::move(request)); }
	void error(Error error) override {
		failure = error;
		wake();
	}

private:
	template <class T>
	void receive(T&& request) {
		arrived = std::forward<T>(request);
		wake();
	}
	void wake() {
		SingleCallback<Request>::remove();
		crustacean_waker_wake(std::exchange(waker, nullptr));
	}

	FutureStream<Request> requests;
	Optional<Request> arrived;
	Error failure;
	CrustaceanWaker* waker = nullptr;
};

template <class Request>
CrustaceanOperation* next(FutureStream<Request> requests) {
	return new Arrival<Request>(requests);
}

} // namespace

enum class CrustaceanFrontPace : int32_t { Hurried, Unhurried };
struct CrustaceanFrontTuning {
	int64_t tenantsWaiting, locationsWaiting, granulesWaiting;
	double longestWait, remoteLogInterval, costReportInterval, quotaInterval, idempotencyLifetime, burstinessInterval,
	    snapshotBackoff;
	int32_t distributionLimit, granuleLimit, snapshotRetries, restoredRows, restoredBytes, logsBurstiness;
};
struct CrustaceanQuestions {
	CrustaceanQuestion* const* first;
	size_t count;
};
struct CrustaceanCommitView {
	int64_t bytes;
	int32_t leads, exempt;
	int64_t tenant;
	CrustaceanKey prefix;
	CrustaceanMutations mutations;
	CrustaceanRanges reads, writes;
};
struct CrustaceanProxyIdentity {
	CrustaceanProxyUid id;
	int32_t present;
};
struct CrustaceanWish {
	int64_t tenant, since;
	CrustaceanKey begin, end;
	int32_t bounded, limit, downwards;
};
struct CrustaceanTenantQuery {
	CrustaceanKey name;
	int64_t since;
};
struct CrustaceanRejoinQuery {
	CrustaceanProxyUid server;
	CrustaceanKey datacenter;
	int32_t located;
};
struct CrustaceanProxyLocation {
	CrustaceanKey begin, end;
	CrustaceanHosts hosts;
};
struct CrustaceanProxyLocations {
	const CrustaceanProxyLocation* first;
	size_t count;
};
struct CrustaceanGranule {
	CrustaceanKey begin, end;
	CrustaceanProxyUid worker;
};
struct CrustaceanGranules {
	const CrustaceanGranule* first;
	size_t count;
	CrustaceanUids workers;
	int32_t more;
};
struct CrustaceanRejoinTag {
	int64_t until;
	CrustaceanProxyTag tag;
};
struct CrustaceanRejoin {
	CrustaceanProxyTag tag;
	CrustaceanProxyTags offered;
	int32_t founding;
	const CrustaceanRejoinTag* formerTags;
	size_t formerCount;
};

template <class Request>
static CrustaceanWish wishOf(const Request& request) {
	return { request.tenant.tenantId,
		     request.minTenantVersion,
		     toCrustacean(request.begin),
		     toCrustacean(request.end.orDefault(StringRef())),
		     request.end.present(),
		     request.limit,
		     request.reverse };
}

static Counter& counterOf(ProxyStats& stats, int32_t meter) {
	constexpr Counter ProxyStats::*counters[] = {
		&ProxyStats::tenantIdRequestIn,      &ProxyStats::tenantIdRequestOut,      &ProxyStats::tenantIdRequestErrors,
		&ProxyStats::keyServerLocationIn,    &ProxyStats::keyServerLocationOut,    &ProxyStats::keyServerLocationErrors,
		&ProxyStats::blobGranuleLocationIn,  &ProxyStats::blobGranuleLocationOut,  &ProxyStats::blobGranuleLocationErrors,
		&ProxyStats::commitBatchIn,          &ProxyStats::txnCommitIn,             &ProxyStats::mutations,
		&ProxyStats::mutationBytes,          &ProxyStats::txnCommitErrors
	};
	return stats.*counters[meter];
}

static uint64_t encode(const GetDataDistributorMetricsReply& metrics) {
	return reinterpret_cast<uint64_t>(new GetDataDistributorMetricsReply(metrics));
}

static uint64_t encode(const TLogQueuingMetricsReply& metrics) {
	return metrics.v;
}
static uint64_t encode(const DistributorExclusionSafetyCheckReply& reply) {
	return reply.safe;
}
static uint64_t encode(const BlobManagerExclusionSafetyCheckReply& reply) {
	return reply.safe;
}
static uint64_t encode(const TenantsOverStorageQuotaReply& reply) {
	const std::vector<int64_t> tenants(reply.tenants.begin(), reply.tenants.end());
	const StringRef packed(reinterpret_cast<const uint8_t*>(tenants.data()), tenants.size() * sizeof(int64_t));
	return encode(Standalone<StringRef>(packed));
}

template <class Interface>
static CrustaceanProxyIdentity identityOf(const Optional<Interface>& interface) {
	return { interface.present() ? toCrustacean(interface.get().id()) : CrustaceanProxyUid{ 0, 0 },
		     interface.present() };
}

extern "C" {
uint64_t crustacean_proxy_take_snapshot(const CrustaceanProxy*, CrustaceanQuestion*, CrustaceanCompletion);
uint64_t crustacean_proxy_check_exclusion(const CrustaceanProxy*, CrustaceanQuestion*, CrustaceanCompletion);
uint64_t crustacean_proxy_receive_state(const CrustaceanProxy*, CrustaceanQuestion*, CrustaceanCompletion);
uint64_t crustacean_broadcast_run(CrustaceanBroadcast*, size_t fanout, int32_t replies, CrustaceanCompletion);
}

Future<Void> CrustaceanFront::batchCommits(CommitBatches out, int desiredBytes, int64_t memory) {
	batches = out;
	CrustaceanBatchRules rules;
	rules.transactions = SERVER_KNOBS->COMMIT_TRANSACTION_BATCH_COUNT_MAX;
	rules.desiredBytes = desiredBytes;
	rules.longestTransaction = CLIENT_KNOBS->TRANSACTION_SIZE_LIMIT;
	rules.intervalFromIdle = SERVER_KNOBS->COMMIT_TRANSACTION_BATCH_INTERVAL_FROM_IDLE;
	rules.triggerDelay = SERVER_KNOBS->COMMIT_TRIGGER_DELAY;
	rules.longestInterval = SERVER_KNOBS->MAX_COMMIT_BATCH_INTERVAL;
	rules.memory = memory;
	rules.warning = FLOW_KNOBS->PACKET_WARNING;
	rules.enforcesQuotas = SERVER_KNOBS->STORAGE_QUOTA_ENABLED;
	return crustaceanRun<Void>(crustacean_proxy_batch_commits, proxy.get(), rules);
}
Future<Void> broadcastTxnRequest(TxnStateRequest const& request, int const& sendAmount, bool const& sendReply) {
	auto broadcast = new CrustaceanBroadcast{ request.reply, request.broadcastInfo, request };
	resetReply(broadcast->request);
	return crustaceanRun<Void>(crustacean_broadcast_run, broadcast, size_t(sendAmount), int32_t(sendReply));
}

Future<Void> CrustaceanFront::receiveState(TxnStateRequest request) const {
	return crustaceanRun<Void>(
	    crustacean_proxy_receive_state, proxy.get(), static_cast<CrustaceanQuestion*>(new Asked<TxnStateRequest>(request)));
}
Future<Void> CrustaceanFront::takeSnapshot(ProxySnapRequest request) const {
	return crustaceanRun<Void>(
	    crustacean_proxy_take_snapshot, proxy.get(), static_cast<CrustaceanQuestion*>(new Asked<ProxySnapRequest>(request)));
}
Future<Void> CrustaceanFront::checkExclusion(ExclusionSafetyCheckRequest request) const {
	return crustaceanRun<Void>(crustacean_proxy_check_exclusion,
	                           proxy.get(),
	                           static_cast<CrustaceanQuestion*>(new Asked<ExclusionSafetyCheckRequest>(request)));
}

extern "C" {

CrustaceanProxyUid crustacean_front_id(const CrustaceanFront* front) {
	return toCrustacean(front->data.dbgid);
}
CrustaceanFrontTuning crustacean_front_tuning(const CrustaceanFront*) {
	CrustaceanFrontTuning tuning;
	tuning.tenantsWaiting = SERVER_KNOBS->TENANT_ID_REQUEST_MAX_QUEUE_SIZE;
	tuning.locationsWaiting = SERVER_KNOBS->KEY_LOCATION_MAX_QUEUE_SIZE;
	tuning.granulesWaiting = SERVER_KNOBS->BLOB_GRANULE_LOCATION_MAX_QUEUE_SIZE;
	tuning.longestWait = SERVER_KNOBS->FUTURE_VERSION_DELAY;
	tuning.remoteLogInterval = SERVER_KNOBS->UPDATE_REMOTE_LOG_VERSION_INTERVAL;
	tuning.costReportInterval = SERVER_KNOBS->REPORT_TRANSACTION_COST_ESTIMATION_DELAY;
	tuning.quotaInterval = SERVER_KNOBS->CP_FETCH_TENANTS_OVER_STORAGE_QUOTA_INTERVAL;
	tuning.idempotencyLifetime = SERVER_KNOBS->IDEMPOTENCY_ID_IN_MEMORY_LIFETIME;
	tuning.burstinessInterval = SERVER_KNOBS->BURSTINESS_METRICS_LOG_INTERVAL;
	tuning.snapshotBackoff = FLOW_KNOBS->PREVENT_FAST_SPIN_DELAY;
	tuning.distributionLimit = CLIENT_KNOBS->STORAGE_METRICS_SHARD_LIMIT;
	tuning.granuleLimit = CLIENT_KNOBS->BG_TOO_MANY_GRANULES;
	tuning.snapshotRetries = SERVER_KNOBS->SNAP_NETWORK_FAILURE_RETRY_LIMIT;
	tuning.restoredRows = SERVER_KNOBS->BUGGIFIED_ROW_LIMIT;
	tuning.restoredBytes = SERVER_KNOBS->APPLY_MUTATION_BYTES;
	tuning.logsBurstiness = SERVER_KNOBS->BURSTINESS_METRICS_ENABLED;
	return tuning;
}
CrustaceanFrontPace crustacean_front_pace(const CrustaceanFront*) {
	return g_network->isSimulated() && !g_simulator->speedUpSimulation ? CrustaceanFrontPace::Unhurried
	                                                                   : CrustaceanFrontPace::Hurried;
}
const CrustaceanStore* crustacean_front_store(const CrustaceanFront* front) {
	return static_cast<CrustaceanMemoryStore*>(front->data.txnStateStore)->handle();
}
const CrustaceanCatalog* crustacean_front_catalog(const CrustaceanFront* front) {
	return front->registry.handle();
}
CrustaceanOperation* crustacean_front_ready(const CrustaceanFront* front) {
	return awaited(front->data.validState.getFuture());
}
int64_t crustacean_front_last_assigned(const CrustaceanFront* front) {
	return front->data.stats.lastCommitVersionAssigned;
}
int64_t crustacean_front_version(const CrustaceanFront* front) {
	return front->data.version.get();
}
CrustaceanOperation* crustacean_front_reached(CrustaceanFront* front, int64_t version) {
	return awaited(front->data.version.whenAtLeast(version));
}
void crustacean_front_request_commit(CrustaceanFront* front) {
	front->data.triggerCommit.set(true);
}
void crustacean_front_count(CrustaceanFront* front, int32_t meter) {
	++counterOf(front->data.stats, meter);
}
int64_t crustacean_front_total(CrustaceanFront* front, int32_t meter) {
	return counterOf(front->data.stats, meter).getValue();
}
void crustacean_front_adopt(CrustaceanFront* front, CrustaceanWork* work) {
	front->addActor.send(crustaceanRun<Void>(crustacean_work_start, work));
}

CrustaceanOperation* crustacean_front_next_tenant_query(const CrustaceanFront* front) {
	return next(front->interface.getTenantId.getFuture());
}
CrustaceanOperation* crustacean_front_next_location_query(const CrustaceanFront* front) {
	return next(front->interface.getKeyServersLocations.getFuture());
}
CrustaceanOperation* crustacean_front_next_granule_query(const CrustaceanFront* front) {
	return next(front->interface.getBlobGranuleLocations.getFuture());
}
CrustaceanOperation* crustacean_front_next_rejoin_query(const CrustaceanFront* front) {
	return next(front->interface.getStorageServerRejoinInfo.getFuture());
}
CrustaceanOperation* crustacean_front_next_metrics_query(const CrustaceanFront* front) {
	return next(front->interface.getDDMetrics.getFuture());
}

void crustacean_question_refuse(CrustaceanQuestion* question, CrustaceanOutcome outcome) {
	question->refuse(toError(outcome));
}
void crustacean_question_drop(CrustaceanQuestion* question) {
	delete question;
}

CrustaceanTenantQuery crustacean_tenant_query_view(CrustaceanQuestion* query) {
	const auto& request = requestOf<GetTenantIdRequest>(query);
	return { toCrustacean(request.tenantName), request.minTenantVersion };
}
void crustacean_tenant_query_answer(CrustaceanQuestion* query, int64_t id) {
	requestOf<GetTenantIdRequest>(query).reply.send(GetTenantIdReply(id));
}

CrustaceanWish crustacean_location_query_view(CrustaceanQuestion* query) {
	return wishOf(requestOf<GetKeyServerLocationsRequest>(query));
}
void crustacean_location_query_answer(CrustaceanQuestion* query, CrustaceanProxyLocations locations) {
	auto& request = requestOf<GetKeyServerLocationsRequest>(query);
	GetKeyServerLocationsReply reply;
	std::for_each_n(locations.first, locations.count, [&](const CrustaceanProxyLocation& location) {
		std::vector<StorageServerInterface> servers;
		std::for_each_n(location.hosts.first, location.hosts.count, [&](const CrustaceanHost& host) {
			const StorageServerInterface& server = contactOf(host.contact);
			servers.push_back(server);
			reply.resultsTagMapping.emplace_back(server.id(), toTag(host.tag));
			if (host.twin) {
				reply.resultsTssMapping.emplace_back(server.id(), contactOf(host.twin));
			}
		});
		KeyRangeRef shard(toRef(location.begin), toRef(location.end));
		reply.results.emplace_back(
		    KeyRangeRef(reply.arena, TenantAPI::clampRangeToTenant(shard, request.tenant, request.arena)), servers);
	});
	request.reply.send(reply);
}

CrustaceanWish crustacean_granule_query_view(CrustaceanQuestion* query) {
	return wishOf(requestOf<GetBlobGranuleLocationsRequest>(query));
}
int32_t crustacean_granule_query_outlines(CrustaceanQuestion* query) {
	return requestOf<GetBlobGranuleLocationsRequest>(query).justGranules;
}
void crustacean_granule_query_answer(CrustaceanQuestion* query, CrustaceanFront* front, CrustaceanGranules granules) {
	GetBlobGranuleLocationsReply reply;
	std::for_each_n(granules.first, granules.count, [&](const CrustaceanGranule& granule) {
		KeyRangeRef keys(reply.arena, KeyRangeRef(toRef(granule.begin), toRef(granule.end)));
		reply.results.emplace_back(keys, toUid(granule.worker));
	});
	std::for_each_n(granules.workers.first, granules.workers.count, [&](const CrustaceanProxyUid& worker) {
		reply.bwInterfs.push_back(front->data.blobWorkerInterfCache.at(toUid(worker)));
	});
	reply.more = granules.more;
	requestOf<GetBlobGranuleLocationsRequest>(query).reply.send(reply);
}
CrustaceanGranuleMap* crustacean_granule_map_new() {
	return new CrustaceanGranuleMap();
}
void crustacean_granule_map_open(CrustaceanGranuleMap* map, CrustaceanFront* front) {
	map->transaction = Transaction(front->data.cx);
}
CrustaceanOperation* crustacean_granule_map_boundaries(CrustaceanGranuleMap* map,
                                                       CrustaceanSpan keys,
                                                       int32_t limit,
                                                       int32_t outlines) {
	Transaction* transaction = &map->transaction;
	const Key prefix = blobGranuleMappingKeys.begin;
	const KeyRange range(toRef(keys));
	return toOperation(guarded([&] {
		return outlines
		           ? krmGetRangesUnaligned(transaction, prefix, range, limit, GetRangeLimits::BYTE_LIMIT_UNLIMITED)
		           : krmGetRanges(transaction, prefix, range, limit, GetRangeLimits::BYTE_LIMIT_UNLIMITED);
	}));
}
CrustaceanOperation* crustacean_granule_map_worker(CrustaceanGranuleMap* map, CrustaceanKey key) {
	return toOperation(guarded([&] { return map->transaction.get(Key(toRef(key))); }));
}
void crustacean_granule_map_drop(CrustaceanGranuleMap* map) {
	delete map;
}
int32_t crustacean_front_knows_worker(const CrustaceanFront* front, CrustaceanProxyUid id) {
	return front->data.blobWorkerInterfCache.count(toUid(id));
}
CrustaceanOutcome crustacean_front_meet_worker(CrustaceanFront* front, CrustaceanKey listing) {
	return attempted([&] {
		BlobWorkerInterface worker = decodeBlobWorkerListValue(toRef(listing));
		front->data.blobWorkerInterfCache[worker.id()] = worker;
	});
}

CrustaceanRejoinQuery crustacean_rejoin_query_view(CrustaceanQuestion* query) {
	const auto& request = requestOf<GetStorageServerRejoinInfoRequest>(query);
	return { toCrustacean(request.id),
		     request.dcId.present() ? toCrustacean(request.dcId.get()) : CrustaceanKey{ nullptr, 0 },
		     request.dcId.present() };
}
Standalone<StringRef>* crustacean_rejoin_query_key(CrustaceanQuestion* query) {
	return new Standalone<StringRef>(
	    tagLocalityListKeyFor(requestOf<GetStorageServerRejoinInfoRequest>(query).dcId));
}
void crustacean_rejoin_query_answer(CrustaceanQuestion* query, CrustaceanFront* front, CrustaceanRejoin rejoin) {
	GetStorageServerRejoinInfoReply reply;
	reply.version = front->data.version.get();
	reply.tag = toTag(rejoin.tag);
	std::for_each_n(rejoin.offered.first, rejoin.offered.count, [&](const CrustaceanProxyTag& tag) {
		reply.newTag = toTag(tag);
	});
	reply.newLocality = rejoin.founding;
	reply.encryptMode = front->data.encryptMode;
	std::for_each_n(rejoin.formerTags, rejoin.formerCount, [&](const CrustaceanRejoinTag& former) {
		reply.history.emplace_back(former.until, toTag(former.tag));
	});
	requestOf<GetStorageServerRejoinInfoRequest>(query).reply.send(reply);
}

CrustaceanOperation* crustacean_metrics_query_ask(CrustaceanQuestion* query, CrustaceanFront* front) {
	const auto& request = requestOf<GetDDMetricsRequest>(query);
	const auto& distributor = front->data.db->get().distributor;
	return distributor.present() ? awaited(distributor.get().dataDistributorMetrics.getReply(
	                                   GetDataDistributorMetricsRequest(request.keys, request.shardLimit)))
	                             : nullptr;
}
void crustacean_metrics_query_answer(CrustaceanQuestion* query, const GetDataDistributorMetricsReply* metrics) {
	GetDDMetricsReply reply;
	reply.storageMetricsList = metrics->storageMetricsList;
	requestOf<GetDDMetricsRequest>(query).reply.send(reply);
}
void crustacean_metrics_drop(GetDataDistributorMetricsReply* metrics) {
	delete metrics;
}

CrustaceanOperation* crustacean_front_next_commit(const CrustaceanFront* front) {
	return next(front->interface.commit.getFuture());
}
double crustacean_front_batch_interval(const CrustaceanFront* front) {
	return front->data.commitBatchInterval;
}
int64_t crustacean_front_held_bytes(const CrustaceanFront* front) {
	return front->data.commitBatchesMemBytesCount;
}
void crustacean_front_hold(CrustaceanFront* front, int64_t bytes) {
	front->data.commitBatchesMemBytesCount += bytes;
}
void crustacean_front_welcome(CrustaceanFront* front, CrustaceanQuestion* query) {
	const auto& request = requestOf<CommitTransactionRequest>(query);
	front->data.stats.uniqueClients.insert(request.reply.getEndpoint().getPrimaryAddress());
	if (request.debugID.present()) {
		g_traceBatch.addEvent("CommitDebug", request.debugID.get().first(), "CommitProxyServer.batcher");
	}
}
int32_t crustacean_front_is_commit_requested(const CrustaceanFront* front) {
	return front->data.triggerCommit.get();
}
CrustaceanOperation* crustacean_front_commit_requested(const CrustaceanFront* front) {
	return awaited(front->data.triggerCommit.onChange());
}
void crustacean_front_reset_request(CrustaceanFront* front) {
	front->data.triggerCommit.set(false);
}
void crustacean_front_commit(CrustaceanFront* front, CrustaceanQuestions queries, int64_t bytes) {
	std::vector<CommitTransactionRequest> batch;
	batch.reserve(queries.count);
	std::for_each(queries.first, queries.first + queries.count, [&](CrustaceanQuestion* query) {
		batch.push_back(std::move(requestOf<CommitTransactionRequest>(query)));
	});
	front->batches.send({ std::move(batch), int(bytes) });
}
CrustaceanCommitView crustacean_commit_query_view(CrustaceanQuestion* query) {
	const auto& request = requestOf<CommitTransactionRequest>(query);
	const CommitTransactionRef& transaction = request.transaction;
	const TenantInfo& tenant = request.tenantInfo;
	return { getBytes(request),
		     request.firstInBatch(),
		     request.bypassStorageQuota(),
		     tenant.tenantId,
		     toCrustacean(tenant.hasTenant() ? StringRef(tenant.prefix.get()) : StringRef()),
		     { transaction.mutations.begin(), size_t(transaction.mutations.size()) },
		     toCrustacean(transaction.read_conflict_ranges),
		     toCrustacean(transaction.write_conflict_ranges) };
}
Standalone<StringRef>* crustacean_commit_query_client(CrustaceanQuestion* query) {
	const auto address = requestOf<CommitTransactionRequest>(query).reply.getEndpoint().getPrimaryAddress();
	return new Standalone<StringRef>(address.toString());
}

int32_t crustacean_front_is_ready(const CrustaceanFront* front) {
	return front->data.validState.isSet();
}
void crustacean_front_keep_state(CrustaceanFront* front, CrustaceanQuestion* part) {
	auto& request = requestOf<TxnStateRequest>(part);
	IKeyValueStore* store = front->data.txnStateStore;
	for (const KeyValueRef& pair : request.data) {
		store->set(pair, &request.arena);
	}
	store->commit(true);
}
void crustacean_front_pass_on_state(CrustaceanFront* front, CrustaceanQuestion* part) {
	front->addActor.send(
	    broadcastTxnRequest(requestOf<TxnStateRequest>(part), SERVER_KNOBS->TXN_STATE_SEND_AMOUNT, true));
}
CrustaceanOperation* crustacean_front_system_ciphers(const CrustaceanFront* front) {
	return front->data.encryptMode.isEncryptionEnabled()
	           ? awaited(success(GetEncryptCipherKeys<ServerDBInfo>::getLatestEncryptCipherKeys(
	                 front->data.db, ENCRYPT_CIPHER_SYSTEM_DOMAINS, BlobCipherMetrics::TLOG)))
	           : nullptr;
}
CrustaceanAttendant* crustacean_front_recovery_attendant(CrustaceanFront* front) {
	return &front->recovery;
}
void crustacean_front_restored(CrustaceanFront* front, int32_t locked, int32_t versioned, CrustaceanKey version) {
	front->data.locked = locked;
	front->data.metadataVersion = versioned ? Optional<Value>(toRef(version)) : Optional<Value>();
	front->data.txnStateStore->enableSnapshot();
}
int64_t crustacean_state_part_sequence(CrustaceanQuestion* part) {
	return requestOf<TxnStateRequest>(part).sequence;
}
int32_t crustacean_state_part_is_last(CrustaceanQuestion* part) {
	return requestOf<TxnStateRequest>(part).last;
}
size_t crustacean_broadcast_listeners(const CrustaceanBroadcast* broadcast) {
	return broadcast->listeners.size();
}
CrustaceanOperation* crustacean_broadcast_send(CrustaceanBroadcast* broadcast, size_t to, size_t begin, size_t end) {
	TxnStateRequest& request = broadcast->request;
	const auto& listeners = broadcast->listeners;
	request.broadcastInfo.assign(listeners.begin() + begin, listeners.begin() + end);
	auto sent = awaited(brokenPromiseToNever(RequestStream<TxnStateRequest>(listeners[to]).getReply(request)));
	resetReply(request);
	return sent;
}
void crustacean_broadcast_acknowledge(const CrustaceanBroadcast* broadcast) {
	broadcast->reply.send(Void());
}
void crustacean_broadcast_drop(CrustaceanBroadcast* broadcast) {
	delete broadcast;
}

int32_t crustacean_front_recovery(const CrustaceanFront* front) {
	return int32_t(front->data.db->get().recoveryState);
}
CrustaceanOperation* crustacean_front_changed(const CrustaceanFront* front) {
	return awaited(front->data.db->onChange());
}
CrustaceanProxyCrew* crustacean_front_remote_logs(const CrustaceanFront* front) {
	const auto& logSets = front->data.db->get().logSystemConfig.tLogs;
	const auto remote =
	    std::find_if(logSets.begin(), logSets.end(), [](const TLogSet& logSet) { return !logSet.isLocal; });
	return remote == logSets.end() ? nullptr : new CrustaceanProxyCrew{ remote->tLogs };
}
void crustacean_front_pop_remotely(CrustaceanFront* front, int64_t through) {
	front->data.logSystem->popTxs(through, tagLocalityRemoteLog);
}
size_t crustacean_crew_size(const CrustaceanProxyCrew* crew) {
	return crew->logs.size();
}
int32_t crustacean_crew_is_complete(const CrustaceanProxyCrew* crew) {
	return std::all_of(crew->logs.begin(), crew->logs.end(), [](const auto& log) { return log.present(); });
}
CrustaceanOperation* crustacean_crew_ask(const CrustaceanProxyCrew* crew, size_t index) {
	return awaited(
	    brokenPromiseToNever(crew->logs[index].interf().getQueuingMetrics.getReply(TLogQueuingMetricsRequest())));
}
void crustacean_crew_drop(CrustaceanProxyCrew* crew) {
	delete crew;
}

CrustaceanProxyIdentity crustacean_front_ratekeeper(const CrustaceanFront* front) {
	return identityOf(front->data.db->get().ratekeeper);
}
CrustaceanOperation* crustacean_front_report_costs(CrustaceanFront* front) {
	auto& costs = front->data.ssTrTagCommitCost;
	auto reported = awaited(brokenPromiseToNever(
	    front->data.db->get().ratekeeper.get().reportCommitCostEstimation.getReply(
	        ReportCommitCostEstimationRequest(std::move(costs)))));
	costs.clear();
	return reported;
}
CrustaceanProxyIdentity crustacean_front_distributor(const CrustaceanFront* front) {
	return identityOf(front->data.db->get().distributor);
}
CrustaceanOperation* crustacean_front_tenants_over_quota(const CrustaceanFront* front) {
	return awaited(brokenPromiseToNever(
	    front->data.db->get().distributor.get().tenantsOverStorageQuota.getReply(TenantsOverStorageQuotaRequest())));
}
int64_t crustacean_front_count_clients_anew(CrustaceanFront* front) {
	return front->data.stats.getSizeAndResetUniqueClients();
}

CrustaceanOperation* crustacean_front_next_expired(const CrustaceanFront* front) {
	return next(front->interface.expireIdempotencyId.getFuture());
}
CrustaceanOperation* crustacean_front_next_expected(const CrustaceanFront* front) {
	return next(front->data.expectedIdempotencyIdCountForKey.getFuture());
}
void crustacean_front_clear_idempotency_ids(CrustaceanFront* front, int64_t version, uint8_t batch) {
	auto& clears = front->data.idempotencyClears;
	const KeyRangeRef keys = makeIdempotencySingleKeyRange(clears.arena(), version, batch);
	clears.push_back(clears.arena(), MutationRef(MutationRef::ClearRange, keys.begin, keys.end));
}

CrustaceanOperation* crustacean_front_distribute_snapshot(const CrustaceanFront* front,
                                                          CrustaceanKey payload,
                                                          CrustaceanProxyUid id) {
	const auto& distributor = front->data.db->get().distributor;
	return distributor.present()
	           ? awaited(throwErrorOr(distributor.get().distributorSnapReq.tryGetReply(
	                 DistributorSnapRequest(toRef(payload), toUid(id)))))
	           : nullptr;
}
CrustaceanKey crustacean_snap_query_payload(CrustaceanQuestion* query) {
	return toCrustacean(requestOf<ProxySnapRequest>(query).snapPayload);
}
CrustaceanProxyUid crustacean_snap_query_id(CrustaceanQuestion* query) {
	return toCrustacean(requestOf<ProxySnapRequest>(query).snapUID);
}
void crustacean_snap_query_done(CrustaceanQuestion* query) {
	requestOf<ProxySnapRequest>(query).reply.send(Void());
}

CrustaceanProxyIdentity crustacean_front_blob_manager(const CrustaceanFront* front) {
	return identityOf(front->data.db->get().blobManager);
}
CrustaceanOperation* crustacean_exclusion_query_ask_distributor(CrustaceanQuestion* query,
                                                                const CrustaceanFront* front) {
	const auto& distributor = front->data.db->get().distributor;
	return distributor.present() ? awaited(throwErrorOr(distributor.get().distributorExclCheckReq.tryGetReply(
	                                   DistributorExclusionSafetyCheckRequest(
	                                       requestOf<ExclusionSafetyCheckRequest>(query).exclusions))))
	                             : nullptr;
}
CrustaceanOperation* crustacean_exclusion_query_ask_blob_manager(CrustaceanQuestion* query,
                                                                 const CrustaceanFront* front) {
	return awaited(throwErrorOr(front->data.db->get().blobManager.get().blobManagerExclCheckReq.tryGetReply(
	    BlobManagerExclusionSafetyCheckRequest(requestOf<ExclusionSafetyCheckRequest>(query).exclusions))));
}
void crustacean_exclusion_query_answer(CrustaceanQuestion* query, int32_t safe) {
	requestOf<ExclusionSafetyCheckRequest>(query).reply.send(ExclusionSafetyCheckReply(safe));
}
}
