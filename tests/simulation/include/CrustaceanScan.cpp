#include "CrustaceanKeys.h"
#include "CrustaceanMailroom.h"
#include "CrustaceanParcel.h"
#include "fdbclient/ConsistencyScanInterface.actor.h"
#include "fdbclient/DataDistributionConfig.actor.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/ReadYourWrites.h"
#include "CrustaceanSpans.h"
#include "fdbclient/RunTransaction.actor.h"
#include "fdbclient/SystemData.h"
#include "fdbrpc/SimulatorProcessInfo.h"
#include "fdbrpc/simulator.h"
#include "fdbserver/DataDistribution.actor.h"
#include "fdbserver/Knobs.h"
#include "fdbserver/QuietDatabase.h"
#include "fdbserver/StorageMetrics.actor.h"
#include "fdbserver/WaitFailure.h"
#include "fdbserver/WorkerInterface.actor.h"
#include "flow/DeterministicRandom.h"
#include <deque>
#include <numeric>
#include "flow/actorcompiler.h"

using CrustaceanScanServers = CrustaceanCipherItems<const StorageServerInterface*>;
using KeyValuesReplies = std::vector<ErrorOr<GetKeyValuesReply>>;
using LoadReplies = std::vector<ErrorOr<StorageMetrics>>;
using HoldingReplies = std::vector<ErrorOr<GetKeyServerLocationsReply>>;
using Holdings = std::vector<std::pair<KeyRange, std::vector<StorageServerInterface>>>;
using Proxies = Reference<CommitProxyInfo>;
using CustomRanges = Reference<DDConfiguration::RangeConfigMapSnapshot>;

const CrustaceanOutcome ANSWERED{ 0, CrustaceanState::Ready, 0, 0 };

struct CrustaceanScanRow {
	CrustaceanKey key, value;
};

struct CrustaceanScanPage {
	CrustaceanOutcome outcome;
	CrustaceanCipherItems<CrustaceanScanRow> rows;
	int64_t weight;
	int32_t more;
};

struct CrustaceanScanLoad {
	int64_t bytes, bytesWritten, operations, bytesRead, reads;
};

struct CrustaceanScanLoadReply {
	CrustaceanOutcome outcome;
	CrustaceanScanLoad load;
};

struct CrustaceanScanAssignment {
	CrustaceanCipherItems<CrustaceanCipherId> sources, destinations;
};

struct CrustaceanScanCustomRange {
	CrustaceanSpan range;
	CrustaceanKey summary;
	int32_t replicas, given;
};

struct CrustaceanScanHolding {
	CrustaceanSpan range;
	CrustaceanScanServers servers;
};

struct CrustaceanScanProxyReply {
	CrustaceanCipherId proxy;
	CrustaceanOutcome outcome;
	CrustaceanCipherItems<CrustaceanScanHolding> holdings;
};

struct CrustaceanScanServerView {
	CrustaceanCipherId id;
	int32_t testing;
};

struct CrustaceanScanStanding {
	CrustaceanKey dataCenter;
	int32_t failed;
};

struct CrustaceanScanSizeBounds {
	int64_t min, max, tolerance;
};

struct CrustaceanScanSample {
	int64_t size;
	double probability;
	int64_t weight;
	int32_t chosen;
};

struct CrustaceanScanPageSize {
	int32_t rows, bytes;
};

struct CrustaceanScanLimits {
	CrustaceanScanPageSize locations, page;
	int64_t longestSplitKey;
	double splitUnfairness;
	int64_t splitWriteRate, largeTeams;
	int32_t largeTeamsAllowed;
	int64_t usualInterval;
};

struct CrustaceanScanQuery {
	CrustaceanKey begin, end;
	int32_t orEqual, offset;
	CrustaceanScanPageSize size;
	int64_t version;
};

struct CrustaceanScanRecord {
	int32_t enabled, restart;
	int64_t ceiling, targetInterval, previousBytes;
	CrustaceanKey progress;
	double roundStarted, roundFinished, roundDuration;
	int32_t finishedRounds;
};

struct CrustaceanScanTerms {
	bool* success;
	int32_t quiet, strict;
};

struct CrustaceanScanRound {
	CrustaceanCipherItems<CrustaceanScanRow> locations;
	CrustaceanKey progress;
	int64_t ceiling, targetInterval, previousBytes, teamSize, regions, client, clients, sampleFactor, seed;
	int32_t distributed, shuffled, restart, twins;
};

namespace {

KeyRangeRef toRange(const CrustaceanSpan& span) {
	return KeyRangeRef(toRef(span.begin), toRef(span.end));
}
CrustaceanSpan toSpan(const KeyRangeRef& range) {
	return { toCrustacean(range.begin), toCrustacean(range.end) };
}
CrustaceanScanRow toRow(const KeyValueRef& row) {
	return { toCrustacean(row.key), toCrustacean(row.value) };
}

template <class Rows>
std::vector<CrustaceanScanRow> toRows(const Rows& data) {
	std::vector<CrustaceanScanRow> rows;
	rows.reserve(data.size());
	for (const KeyValueRef& row : data) {
		rows.push_back(toRow(row));
	}
	return rows;
}

StorageMetrics toMetrics(const CrustaceanScanLoad& load) {
	StorageMetrics metrics;
	metrics.bytes = load.bytes;
	metrics.bytesWrittenPerKSecond = load.bytesWritten;
	metrics.iosPerKSecond = load.operations;
	metrics.bytesReadPerKSecond = load.bytesRead;
	metrics.opsReadPerKSecond = load.reads;
	return metrics;
}
CrustaceanScanLoad toLoad(const StorageMetrics& metrics) {
	return { metrics.bytes,
		     metrics.bytesWrittenPerKSecond,
		     metrics.iosPerKSecond,
		     metrics.bytesReadPerKSecond,
		     metrics.opsReadPerKSecond };
}

std::vector<CrustaceanCipherId> toIds(const std::vector<UID>& ids) {
	std::vector<CrustaceanCipherId> result;
	for (const UID& id : ids) {
		result.push_back(toCipherId(id));
	}
	return result;
}

struct Pages {
	explicit Pages(const KeyValuesReplies& replies) : replies(replies) {
		for (const ErrorOr<GetKeyValuesReply>& reply : this->replies) {
			if (reply.isError() || reply.get().error.present()) {
				pages.push_back({ failed(reply.isError() ? reply.getError() : reply.get().error.get()), {}, 0, 0 });
			} else {
				rows.push_back(toRows(reply.get().data));
				pages.push_back({ ANSWERED, toCipherItems(rows.back()), int64_t(reply.get().data.expectedSize()), reply.get().more });
			}
		}
		view = toCipherItems(pages);
	}

	CrustaceanCipherItems<CrustaceanScanPage> view;
	const KeyValuesReplies replies;
	std::vector<std::vector<CrustaceanScanRow>> rows;
	std::vector<CrustaceanScanPage> pages;
};

struct Loads {
	explicit Loads(const LoadReplies& replies) {
		for (const ErrorOr<StorageMetrics>& reply : replies) {
			loads.push_back(reply.present() ? CrustaceanScanLoadReply{ ANSWERED, toLoad(reply.get()) }
			                                : CrustaceanScanLoadReply{ failed(reply.getError()), {} });
		}
		view = toCipherItems(loads);
	}

	CrustaceanCipherItems<CrustaceanScanLoadReply> view;
	std::vector<CrustaceanScanLoadReply> loads;
};

struct Teams {
	explicit Teams(const std::pair<std::vector<UID>, std::vector<UID>>& teams)
	  : sources(toIds(teams.first)), destinations(toIds(teams.second)) {
		view = { toCipherItems(sources), toCipherItems(destinations) };
	}

	CrustaceanScanAssignment view;
	const std::vector<CrustaceanCipherId> sources, destinations;
};

struct Servers {
	explicit Servers(const std::vector<Optional<Value>>& values) {
		servers.reserve(values.size());
		for (const Optional<Value>& value : values) {
			if (value.present()) {
				servers.push_back(decodeServerListValue(value.get()));
			}
			found.push_back(value.present() ? &servers.back() : nullptr);
		}
		view = toCipherItems(found);
	}

	CrustaceanScanServers view;
	std::vector<StorageServerInterface> servers;
	std::vector<const StorageServerInterface*> found;
};

struct Customs {
	explicit Customs(const CustomRanges& snapshot) : snapshot(snapshot) {
		for (const auto& custom : snapshot->ranges()) {
			auto range = custom.range();
			const Optional<int>& replicas = custom.value().replicationFactor;
			summaries.push_back(custom.value().toString());
			customs.push_back({ { toCrustacean(range.begin), toCrustacean(range.end) },
			                    toCrustacean(StringRef(summaries.back())),
			                    replicas.orDefault(0),
			                    replicas.present() });
		}
		view = toCipherItems(customs);
	}

	CrustaceanCipherItems<CrustaceanScanCustomRange> view;
	const CustomRanges snapshot;
	std::deque<std::string> summaries;
	std::vector<CrustaceanScanCustomRange> customs;
};

struct ProxyReplies {
	explicit ProxyReplies(const std::pair<Proxies, HoldingReplies>& answers) : replies(answers.second) {
		size_t count = 0;
		for (const auto& reply : replies) {
			count += reply.present() ? reply.get().results.size() : 0;
		}
		servers.reserve(count);
		for (int index = 0; index < replies.size(); index++) {
			CrustaceanCipherId proxy = toCipherId(answers.first->getId(index));
			if (replies[index].present()) {
				std::vector<CrustaceanScanHolding> listed;
				for (const auto& [range, holders] : replies[index].get().results) {
					std::vector<const StorageServerInterface*> pointers;
					for (const StorageServerInterface& holder : holders) {
						pointers.push_back(&holder);
					}
					servers.push_back(std::move(pointers));
					listed.push_back({ toSpan(range), toCipherItems(servers.back()) });
				}
				holdings.push_back(std::move(listed));
				answered.push_back({ proxy, ANSWERED, toCipherItems(holdings.back()) });
			} else {
				answered.push_back({ proxy, failed(replies[index].getError()), {} });
			}
		}
		view = toCipherItems(answered);
	}

	CrustaceanCipherItems<CrustaceanScanProxyReply> view;
	const HoldingReplies replies;
	std::vector<std::vector<const StorageServerInterface*>> servers;
	std::vector<std::vector<CrustaceanScanHolding>> holdings;
	std::vector<CrustaceanScanProxyReply> answered;
};

struct Record {
	explicit Record(const Optional<Value>& value)
	  : info(value.present() ? ObjectReader::fromStringRef<ConsistencyScanInfo>(value.get(), IncludeVersion())
	                         : ConsistencyScanInfo()) {
		record = { info.consistency_scan_enabled,
			       info.restart,
			       info.max_rate,
			       info.target_interval,
			       info.bytes_read_prev_round,
			       toCrustacean(info.progress_key),
			       info.last_round_start,
			       info.last_round_finish,
			       info.smoothed_round_duration.getTotal(),
			       info.finished_rounds };
		view = { &record, size_t(value.present()) };
	}

	CrustaceanCipherItems<CrustaceanScanRecord> view;
	ConsistencyScanInfo info;
	CrustaceanScanRecord record;
};

} // namespace

struct CrustaceanScanCluster : NonCopyable {
	CrustaceanScanCluster(Database db, std::map<UID, StorageServerInterface> twins) : db(db), twins(std::move(twins)) {}

	const Database db;
	const std::map<UID, StorageServerInterface> twins;
};

struct CrustaceanScanDirectory : NonCopyable {
	explicit CrustaceanScanDirectory(Database db)
	  : db(db), span(SpanContext(deterministicRandom()->randomUniqueID(), deterministicRandom()->randomUInt64()),
	                 "WL:ConsistencyCheck"_loc) {}

	const Database db;
	const Span span;
	std::vector<Future<ErrorOr<GetKeyServerLocationsReply>>> requests;
};

struct CrustaceanScanPost : NonCopyable {
	explicit CrustaceanScanPost(const ConsistencyScanInterface& clients) : clients(clients) {}

	const ConsistencyScanInterface clients;
};

struct CrustaceanScanDismissal : NonCopyable {
	explicit CrustaceanScanDismissal(HaltConsistencyScanRequest request) : request(std::move(request)) {}

	const HaltConsistencyScanRequest request;
};

extern "C" {

uint64_t crustacean_scan_version(CrustaceanScanCluster*, CrustaceanCompletion);
uint64_t crustacean_scan_survey(CrustaceanScanCluster*,
                                CrustaceanScanTerms,
                                CrustaceanSpan,
                                Promise<Holdings>*,
                                CrustaceanCompletion);
uint64_t crustacean_scan_locate(CrustaceanScanCluster*,
                                CrustaceanScanTerms,
                                CrustaceanCipherItems<CrustaceanScanHolding>,
                                Promise<Standalone<VectorRef<KeyValueRef>>>*,
                                CrustaceanCompletion);
uint64_t crustacean_scan_examine(CrustaceanScanCluster*,
                                 CrustaceanScanTerms,
                                 CrustaceanScanRound,
                                 int64_t* bytesRead,
                                 CrustaceanCompletion);
uint64_t crustacean_scan_serve(CrustaceanScanCluster*, CrustaceanScanPost*, CrustaceanCipherId, CrustaceanCompletion);

void crustacean_scan_holdings_send(Promise<Holdings>* promise, CrustaceanCipherItems<CrustaceanScanHolding> found) {
	Holdings holdings;
	for (const CrustaceanScanHolding& holding : found) {
		std::vector<StorageServerInterface> servers;
		for (const StorageServerInterface* server : holding.servers) {
			servers.push_back(*server);
		}
		holdings.emplace_back(KeyRange(toRange(holding.range)), std::move(servers));
	}
	promise->send(holdings);
}
void crustacean_scan_holdings_drop(Promise<Holdings>* promise) {
	delete promise;
}
void crustacean_scan_locations_send(Promise<Standalone<VectorRef<KeyValueRef>>>* promise,
                               CrustaceanCipherItems<CrustaceanScanRow> found) {
	Standalone<VectorRef<KeyValueRef>> locations;
	for (const CrustaceanScanRow& row : found) {
		locations.push_back_deep(locations.arena(), KeyValueRef(toRef(row.key), toRef(row.value)));
	}
	promise->send(locations);
}
void crustacean_scan_locations_drop(Promise<Standalone<VectorRef<KeyValueRef>>>* promise) {
	delete promise;
}

StorageServerInterface* crustacean_scan_server_clone(const StorageServerInterface* server) {
	return new StorageServerInterface(*server);
}
void crustacean_scan_server_drop(StorageServerInterface* server) {
	delete server;
}
CrustaceanScanServerView crustacean_scan_server_view(const StorageServerInterface* server) {
	return { toCipherId(server->id()), server->isTss() };
}
CrustaceanScanStanding crustacean_scan_server_standing(const StorageServerInterface* server) {
	auto process = g_simulator->getProcessByAddress(server->address());
	auto dataCenter = process->locality.dcId();
	return { dataCenter.present() ? toCrustacean(dataCenter.get()) : CrustaceanKey{}, process->failed };
}

Standalone<StringRef>* crustacean_scan_server_address(const StorageServerInterface* server) {
	return new Standalone<StringRef>(server->address().toString());
}
CrustaceanCipherId crustacean_scan_server_token(const StorageServerInterface* server) {
	return toCipherId(server->getKeyValues.getEndpoint().token);
}

Transaction* crustacean_scan_errand_create(const CrustaceanScanCluster* cluster) {
	auto transaction = new Transaction(cluster->db);
	crustaceanEndSpan(*transaction);
	transaction->setOption(FDBTransactionOptions::LOCK_AWARE);
	return transaction;
}
void crustacean_scan_errand_drop(Transaction* transaction) {
	delete transaction;
}
CrustaceanOperation* crustacean_scan_errand_recover(Transaction* transaction, CrustaceanOutcome fault) {
	return awaited(guarded([&] { return transaction->onError(toError(fault)); }));
}
CrustaceanOperation* crustacean_scan_errand_read_version(Transaction* transaction) {
	return awaited(guarded([&] { return transaction->getReadVersion(); }));
}
CrustaceanOperation* crustacean_scan_errand_database_size(Transaction* transaction) {
	return awaited(map(
	    guarded([&] {
		    return transaction->getDatabase()->getStorageMetrics(KeyRangeRef(allKeys.begin, keyServersPrefix), 100000);
	    }),
	    [](const StorageMetrics& metrics) { return metrics.bytes; }));
}
CrustaceanOperation* crustacean_scan_errand_assignment(Transaction* transaction, CrustaceanKey location) {
	auto decode = [location = Value(toRef(location))](const RangeResult& tags) {
		ASSERT(!tags.more && tags.size() < CLIENT_KNOBS->TOO_MANY);
		std::pair<std::vector<UID>, std::vector<UID>> teams;
		decodeKeyServersValue(tags, location, teams.first, teams.second, false);
		return teams;
	};
	return packed<Teams>(
	    map(guarded([&] { return transaction->getRange(serverTagKeys, CLIENT_KNOBS->TOO_MANY); }), decode));
}
CrustaceanOperation* crustacean_scan_errand_servers(Transaction* transaction, CrustaceanCipherItems<CrustaceanCipherId> ids) {
	return packed<Servers>(guarded([&] {
		std::vector<Future<Optional<Value>>> entries;
		for (const CrustaceanCipherId& id : ids) {
			entries.push_back(transaction->get(serverListKeyFor(UID(id.parts[0], id.parts[1]))));
		}
		return getAll(entries);
	}));
}

Reference<ReadYourWritesTransaction>* crustacean_scan_journal_create(const CrustaceanScanCluster* cluster) {
	return new Reference<ReadYourWritesTransaction>(makeReference<ReadYourWritesTransaction>(cluster->db));
}
void crustacean_scan_journal_drop(Reference<ReadYourWritesTransaction>* journal) {
	delete journal;
}
CrustaceanOutcome crustacean_scan_journal_begin(Reference<ReadYourWritesTransaction>* journal) {
	return attempted([&] {
		(*journal)->reset();
		(*journal)->setOption(FDBTransactionOptions::PRIORITY_SYSTEM_IMMEDIATE);
	});
}
CrustaceanOperation* crustacean_scan_journal_recover(Reference<ReadYourWritesTransaction>* journal, CrustaceanOutcome fault) {
	return awaited(guarded([&] { return (*journal)->onError(toError(fault)); }));
}
CrustaceanOperation* crustacean_scan_journal_read(Reference<ReadYourWritesTransaction>* journal) {
	return packed<Record>(guarded([&] { return ConsistencyScanInfo::getInfo(*journal); }));
}
CrustaceanOutcome crustacean_scan_journal_write(Reference<ReadYourWritesTransaction>* journal,
                                           const CrustaceanScanRecord* record) {
	ConsistencyScanInfo info(record->enabled, record->restart, record->ceiling, record->targetInterval);
	info.bytes_read_prev_round = record->previousBytes;
	info.progress_key = toRef(record->progress);
	info.last_round_start = record->roundStarted;
	info.last_round_finish = record->roundFinished;
	info.smoothed_round_duration.reset(record->roundDuration);
	info.finished_rounds = record->finishedRounds;
	return attempted([&] { ConsistencyScanInfo::setInfo(*journal, info); });
}
CrustaceanOperation* crustacean_scan_journal_watch(Reference<ReadYourWritesTransaction>* journal) {
	return awaited(guarded([&] { return (*journal)->watch(consistencyScanInfoKey); }));
}
CrustaceanOperation* crustacean_scan_journal_commit(Reference<ReadYourWritesTransaction>* journal) {
	return awaited(guarded([&] { return (*journal)->commit(); }));
}

CrustaceanScanDirectory* crustacean_scan_directory_create(const CrustaceanScanCluster* cluster) {
	return new CrustaceanScanDirectory(cluster->db);
}
void crustacean_scan_directory_drop(CrustaceanScanDirectory* directory) {
	delete directory;
}
CrustaceanOperation* crustacean_scan_directory_proxies(const CrustaceanScanDirectory* directory) {
	return packed<Proxies>(
	    guarded([&] { return directory->db->getCommitProxiesFuture(UseProvisionalProxies::False); }));
}
CrustaceanOperation* crustacean_scan_directory_change(const CrustaceanScanDirectory* directory) {
	return awaited(guarded([&] { return directory->db->onProxiesChanged(); }));
}
CrustaceanOperation* crustacean_scan_directory_holdings(CrustaceanScanDirectory* directory,
                                                   const Proxies* listed,
                                                   CrustaceanSpan span,
                                                   int32_t limit) {
	Proxies proxies = *listed;
	KeyRange range(toRange(span));
	auto answered = guarded([&] {
		directory->requests.clear();
		for (int index = 0; index < proxies->size(); index++) {
			GetKeyServerLocationsRequest request(directory->span.context,
			                                     TenantInfo(),
			                                     range.begin,
			                                     Optional<KeyRef>(range.end),
			                                     limit,
			                                     false,
			                                     latestVersion,
			                                     range.arena());
			directory->requests.push_back(proxies->get(index, &CommitProxyInterface::getKeyServersLocations)
			                                  .getReplyUnlessFailedFor(request, 2, 0));
		}
		return getAll(directory->requests);
	});
	return packed<ProxyReplies>(
	    map(answered, [proxies](const HoldingReplies& replies) { return std::make_pair(proxies, replies); }));
}

void crustacean_scan_cluster_drop(CrustaceanScanCluster* cluster) {
	delete cluster;
}
CrustaceanScanLimits crustacean_scan_cluster_limits() {
	return { { SERVER_KNOBS->MOVE_KEYS_KRM_LIMIT, SERVER_KNOBS->MOVE_KEYS_KRM_LIMIT_BYTES },
		     { int32_t(1e4), CLIENT_KNOBS->REPLY_BYTE_LIMIT },
		     CLIENT_KNOBS->SPLIT_KEY_SIZE_LIMIT,
		     CLIENT_KNOBS->STORAGE_METRICS_UNFAIR_SPLIT_LIMIT,
		     SERVER_KNOBS->SHARD_SPLIT_BYTES_PER_KSEC,
		     SERVER_KNOBS->DD_MAX_SHARDS_ON_LARGE_TEAMS,
		     ddLargeTeamEnabled(),
		     CLIENT_KNOBS->CONSISTENCY_CHECK_ONE_ROUND_TARGET_COMPLETION_TIME };
}
double crustacean_scan_cluster_epoch_seconds() {
	return StorageMetadataType::currentTime();
}
double crustacean_scan_cluster_smoothed(double seconds) {
	TimerSmoother smoother = ConsistencyScanInfo().smoothed_round_duration;
	smoother.setTotal(seconds);
	return smoother.getTotal();
}
void crustacean_scan_cluster_skip_transaction() {
	Transaction unused;
}
void crustacean_scan_cluster_skip_query() {
	GetKeyValuesRequest unused;
}
uint32_t crustacean_scan_cluster_twin_mode() {
	return g_network->isSimulated() ? uint32_t(g_simulator->tssMode) : 0;
}
CrustaceanOperation* crustacean_scan_cluster_storage_servers(const CrustaceanScanCluster* cluster) {
	return awaited(map(guarded([&] { return getStorageServers(cluster->db); }),
	                   [](const std::vector<StorageServerInterface>& servers) {
		                   return int64_t(std::count_if(
		                       servers.begin(), servers.end(), [](const auto& server) { return !server.isTss(); }));
	                   }));
}
CrustaceanOperation* crustacean_scan_cluster_custom_ranges(const CrustaceanScanCluster* cluster) {
	return packed<Customs>(guarded([&] {
		return DDConfiguration().userRangeConfig().getSnapshot(
		    SystemDBWriteLockedNow(cluster->db.getReference()), allKeys.begin, allKeys.end);
	}));
}
const StorageServerInterface* crustacean_scan_cluster_twin(const CrustaceanScanCluster* cluster, CrustaceanCipherId id) {
	auto twin = cluster->twins.find(UID(id.parts[0], id.parts[1]));
	return twin == cluster->twins.end() ? nullptr : &twin->second;
}
CrustaceanOperation* crustacean_scan_cluster_pages(const CrustaceanScanCluster* cluster,
                                              CrustaceanScanServers servers,
                                              CrustaceanScanQuery query,
                                                   CrustaceanAsked** kept) {
	GetKeyValuesRequest request;
	request.begin = KeySelectorRef(KeyRef(request.arena, toRef(query.begin)), query.orEqual, query.offset);
	request.end = firstGreaterOrEqual(KeyRef(request.arena, toRef(query.end)));
	request.limit = query.size.rows;
	request.limitBytes = query.size.bytes;
	request.version = query.version;
	request.tags = TagSet();
	auto* pages = packed<Pages>(guarded([&] {
		std::vector<Future<ErrorOr<GetKeyValuesReply>>> replies;
		for (const StorageServerInterface* server : servers) {
			resetReply(request);
			if (SERVER_KNOBS->ENABLE_VERSION_VECTOR) {
				cluster->db->getLatestCommitVersion(*server, request.version, request.ssLatestCommitVersions);
			}
			replies.push_back(server->getKeyValues.getReplyUnlessFailedFor(request, 2, 0));
		}
		return getAll(replies);
	}));
	*kept = new CrustaceanAskedOf<GetKeyValuesRequest>(request);
	return pages;
}
CrustaceanOperation* crustacean_scan_cluster_loads(CrustaceanScanServers servers, CrustaceanSpan range, CrustaceanAsked** kept) {
	WaitMetricsRequest request;
	request.keys = KeyRangeRef(request.arena, toRange(range));
	request.max.bytes = -1;
	request.min.bytes = 0;
	auto* loads = packed<Loads>(guarded([&] {
		std::vector<Future<ErrorOr<StorageMetrics>>> replies;
		for (const StorageServerInterface* server : servers) {
			resetReply(request);
			replies.push_back(server->waitMetrics.getReplyUnlessFailedFor(request, 2, 0));
		}
		return getAll(replies);
	}));
	*kept = new CrustaceanAskedOf<WaitMetricsRequest>(request);
	return loads;
}
CrustaceanOperation* crustacean_scan_cluster_split_points(const CrustaceanScanCluster* cluster,
                                                     CrustaceanSpan range,
                                                     CrustaceanScanLoad limit,
                                                     CrustaceanScanLoad estimated) {
	return awaited(map(
	    guarded([&] {
		    return cluster->db->splitStorageMetrics(
		        KeyRange(toRange(range)), toMetrics(limit), toMetrics(estimated));
	    }),
	    [](const Standalone<VectorRef<KeyRef>>& points) { return int64_t(points.size()); }));
}
CrustaceanScanSizeBounds crustacean_scan_cluster_size_bounds(CrustaceanSpan range, double databaseSize) {
	ShardSizeBounds bounds = getShardSizeBounds(toRange(range), getMaxShardSize(databaseSize));
	return { bounds.min.bytes, bounds.max.bytes, bounds.permittedError.bytes };
}
CrustaceanScanSample crustacean_scan_cluster_sample(CrustaceanKey key, CrustaceanKey value) {
	ByteSampleInfo sample = isKeyValueInSample(KeyValueRef(toRef(key), toRef(value)));
	return { sample.size, sample.probability, sample.sampledSize, sample.inSample };
}
void crustacean_scan_cluster_shuffle(int64_t seed, uint64_t* first, size_t count) {
	std::vector<int> order(count);
	std::iota(order.begin(), order.end(), 0);
	DeterministicRandom shared(seed);
	shared.randomShuffle(order);
	std::copy(order.begin(), order.end(), first);
}

void crustacean_scan_post_drop(CrustaceanScanPost* post) {
	delete post;
}
CrustaceanOperation* crustacean_scan_post_companions(const CrustaceanScanPost* post) {
	Future<Void> failures = waitFailureServer(post->clients.waitFailure.getFuture());
	return awaited(failures && traceRole(Role::CONSISTENCYSCAN, post->clients.id()));
}
CrustaceanOperation* crustacean_scan_post_next(const CrustaceanScanPost* post) {
	return nextLetter<CrustaceanScanDismissal>(post->clients.haltConsistencyScan);
}
CrustaceanCipherId crustacean_scan_dismissal_requester(const CrustaceanScanDismissal* dismissal) {
	return toCipherId(dismissal->request.requesterID);
}
void crustacean_scan_dismissal_acknowledge(const CrustaceanScanDismissal* dismissal) {
	dismissal->request.reply.send(Void());
}
void crustacean_scan_dismissal_drop(CrustaceanScanDismissal* dismissal) {
	delete dismissal;
}
}

Future<Version> getVersion(Database const& cx) {
	return CrustaceanActor<Version>::run([&](CrustaceanCompletion completion) {
		return crustacean_scan_version(new CrustaceanScanCluster(cx, {}), completion);
	});
}

Future<bool> getKeyServers(Database const& cx,
                           Promise<Holdings> const& keyServersPromise,
                           KeyRangeRef const& kr,
                           bool const& performQuiescentChecks,
                           bool const& failureIsError,
                           bool* const& success) {
	return CrustaceanActor<bool>::run([&](CrustaceanCompletion completion) {
		return crustacean_scan_survey(new CrustaceanScanCluster(cx, {}),
		                              { success, performQuiescentChecks, failureIsError },
		                              toSpan(kr),
		                              new Promise<Holdings>(keyServersPromise),
		                              completion);
	});
}

Future<bool> getKeyLocations(Database const& cx,
                             Holdings const& shards,
                             Promise<Standalone<VectorRef<KeyValueRef>>> const& keyLocationPromise,
                             bool const& performQuiescentChecks,
                             bool* const& success) {
	std::vector<std::vector<const StorageServerInterface*>> servers;
	for (const auto& [range, holders] : shards) {
		std::vector<const StorageServerInterface*> pointers;
		for (const StorageServerInterface& holder : holders) {
			pointers.push_back(&holder);
		}
		servers.push_back(std::move(pointers));
	}
	std::vector<CrustaceanScanHolding> holdings;
	for (int index = 0; index < shards.size(); index++) {
		holdings.push_back({ toSpan(shards[index].first), toCipherItems(servers[index]) });
	}
	return CrustaceanActor<bool>::run([&](CrustaceanCompletion completion) {
		return crustacean_scan_locate(new CrustaceanScanCluster(cx, {}),
		                              { success, performQuiescentChecks, 0 },
		                              toCipherItems(holdings),
		                              new Promise<Standalone<VectorRef<KeyValueRef>>>(keyLocationPromise),
		                              completion);
	});
}

Future<Void> checkDataConsistency(Database const& cx,
                                  VectorRef<KeyValueRef> const& keyLocations,
                                  DatabaseConfiguration const& configuration,
                                  std::map<UID, StorageServerInterface> const& tssMapping,
                                  bool const& performQuiescentChecks,
                                  bool const& performTSSCheck,
                                  bool const& firstClient,
                                  bool const& failureIsError,
                                  int const& clientId,
                                  int const& clientCount,
                                  bool const& distributed,
                                  bool const& shuffleShards,
                                  int const& shardSampleFactor,
                                  int64_t const& sharedRandomNumber,
                                  int64_t const& repetitions,
                                  int64_t* const& bytesReadInPrevRound,
                                  int const& restart,
                                  int64_t const& maxRate,
                                  int64_t const& targetInterval,
                                  KeyRef const& progressKey,
                                  bool* const& success) {
	std::vector<CrustaceanScanRow> locations = toRows(keyLocations);
	CrustaceanScanRound round{ toCipherItems(locations),
		                   toCrustacean(progressKey),
		                   maxRate,
		                   targetInterval,
		                   *bytesReadInPrevRound,
		                   configuration.storageTeamSize,
		                   configuration.usableRegions,
		                   clientId,
		                   clientCount,
		                   shardSampleFactor,
		                   sharedRandomNumber + repetitions,
		                   distributed,
		                   shuffleShards,
		                   restart,
		                   performTSSCheck };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_scan_examine(new CrustaceanScanCluster(cx, tssMapping),
		                               { success, performQuiescentChecks, failureIsError },
		                               round,
		                               bytesReadInPrevRound,
		                               completion);
	});
}

Future<Void> consistencyScan(ConsistencyScanInterface const& csInterf,
                             Reference<AsyncVar<ServerDBInfo> const> const& dbInfo) {
	Database db = openDBOnServer(dbInfo, TaskPriority::DefaultEndpoint, LockAware::True);
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_scan_serve(new CrustaceanScanCluster(db, {}),
		                             new CrustaceanScanPost(csInterf),
		                             toCipherId(csInterf.id()),
		                             completion);
	});
}
