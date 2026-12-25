#include <fstream>
#include <iostream>
#include <map>
#include <sstream>
#include <string>

#include "fdbclient/ClientWorkerInterface.h"
#include "fdbclient/ClusterInterface.h"
#include "fdbclient/CommitProxyInterface.h"
#include "fdbclient/CoordinationInterface.h"
#include "fdbclient/GrvProxyInterface.h"
#include "fdbclient/StorageServerInterface.h"
#include "fdbrpc/FlowTransport.h"
#include "fdbrpc/WellKnownEndpoints.h"
#include "fdbrpc/fdbrpc.h"
#include "flow/IRandom.h"
#include "flow/ObjectSerializer.h"
#include "flow/TLSConfig.actor.h"
#include "flow/network.h"

namespace {

std::map<std::string, std::string> encoded;
int failures = 0;

std::string hex(StringRef bytes) {
	static const char digits[] = "0123456789abcdef";
	std::string text;
	for (uint8_t byte : bytes) {
		text += digits[byte >> 4];
		text += digits[byte & 15];
	}
	return text;
}

std::string unhex(std::string const& text) {
	std::string bytes;
	for (size_t at = 0; at + 1 < text.size(); at += 2) {
		bytes += char(std::stoi(text.substr(at, 2), nullptr, 16));
	}
	return bytes;
}

struct PingRequest {
	constexpr static FileIdentifier file_identifier = 4707015;
	ReplyPromise<Void> reply;

	template <class Ar>
	void serialize(Ar& ar) {
		serializer(ar, reply);
	}
};

template <class T>
std::string save(T const& message) {
	ObjectWriter writer(AssumeVersion(currentProtocolVersion()));
	writer.serialize(message);
	return hex(writer.toStringRef());
}

template <class T>
void visit(std::string const& name, T const& message) {
	std::string expected = save(message);
	if (encoded.empty()) {
		std::cout << name << " " << expected << std::endl;
	} else {
		Standalone<StringRef> bytes = StringRef(unhex(encoded[name]));
		T* loaded = new T();
		ArenaObjectReader reader(bytes.arena(), bytes, AssumeVersion(currentProtocolVersion()));
		reader.deserialize(*loaded);
		std::string actual = save(*loaded);
		std::cout << (actual == expected ? "same " : "different ") << name << "\n";
		if (actual != expected) {
			std::cout << expected << "\n" << actual << "\n";
			++failures;
		}
	}
}

template <class T>
void answer(std::string const& name, T const& message) {
	visit(name, ErrorOr<EnsureTable<T>>(EnsureTable<T>(message)));
}

UID uid(uint64_t base) {
	return UID(base * 0x0101010101010101, base * 0x1010101010101010 + 7);
}

Endpoint endpoint(uint64_t base) {
	return Endpoint(NetworkAddressList{ NetworkAddress(IPAddress(0x7f000001), 4500 + base, true, false), {} },
	                UID(uid(base).first() | 1, uid(base).second()));
}

template <class T>
ReplyPromise<T> reply(uint64_t base) {
	return ReplyPromise<T>(Endpoint(NetworkAddressList{ NetworkAddress(IPAddress(0x7f000001), 1, true, false), {} },
	                                UID(uid(base).first() & ~uint64_t(1), uid(base).second())));
}

SpanContext span() {
	return SpanContext(uid(9), 77, TraceFlags::sampled);
}

TenantInfo tenant() {
	return TenantInfo(12, Optional<WipedString>(WipedString("token"_sr)));
}

ReadOptions options() {
	ReadOptions options(uid(8), ReadType::HIGH, CacheResult::True, Optional<Version>(5));
	options.lockAware = true;
	return options;
}

TagSet tags() {
	TagSet tags;
	tags.addTag("red"_sr);
	tags.addTag("green"_sr);
	return tags;
}

StorageServerInterface storage() {
	StorageServerInterface storage(uid(2));
	storage.locality.set("machineid"_sr, Standalone<StringRef>("m1"_sr));
	storage.locality.set("zoneid"_sr, Optional<Standalone<StringRef>>());
	storage.getValue = PublicRequestStream<GetValueRequest>(endpoint(3));
	storage.tssPairID = uid(4);
	return storage;
}

StorageMetrics metrics(int64_t base) {
	StorageMetrics metrics;
	metrics.bytes = base;
	metrics.bytesWrittenPerKSecond = base + 1;
	metrics.iosPerKSecond = base + 2;
	metrics.bytesReadPerKSecond = base + 3;
	metrics.opsReadPerKSecond = base + 4;
	return metrics;
}

void transport() {
	visit("ping", [] {
		PingRequest ping;
		ping.reply = reply<Void>(1);
		return ping;
	}());
	answer("void", Void());
	visit("missing", uid(5));
	visit("failure", ErrorOr<EnsureTable<Void>>(transaction_too_old()));
	answer("acknowledgement", AcknowledgementReply(123456));
}

void coordination() {
	GetLeaderRequest leader("key"_sr, uid(1));
	leader.reply = reply<Optional<LeaderInfo>>(2);
	visit("get_leader", leader);

	LeaderInfo info(uid(3));
	info.serializedInfo = "serialized"_sr;
	info.forward = true;
	answer("leader", Optional<LeaderInfo>(info));
	answer("no_leader", Optional<LeaderInfo>());

	OpenDatabaseCoordRequest open;
	open.traceLogGroup = "group"_sr;
	open.issues.push_back_deep(open.issues.arena(), "issue"_sr);
	open.supportedVersions.push_back_deep(open.supportedVersions.arena(), ClientVersionRef("7.3.63,abc,fdb00b073000000"_sr));
	open.knownClientInfoID = uid(4);
	open.clusterKey = "test:test"_sr;
	open.hostnames.push_back(Hostname("localhost", "4500", false));
	open.coordinators.push_back(NetworkAddress(IPAddress(0x7f000001), 4500, true, false));
	open.coordinators.push_back(NetworkAddress::parse("[::1]:4501"));
	open.reply = reply<CachedSerialization<ClientDBInfo>>(5);
	open.internal = false;
	visit("open_database", open);

	ClientDBInfo database;
	GrvProxyInterface grv;
	grv.processId = Standalone<StringRef>("process"_sr);
	grv.provisional = true;
	grv.getConsistentReadVersion = PublicRequestStream<GetReadVersionRequest>(endpoint(6));
	CommitProxyInterface commit;
	commit.provisional = false;
	commit.commit = PublicRequestStream<CommitTransactionRequest>(endpoint(7));
	database.id = uid(8);
	database.grvProxies.push_back(grv);
	database.commitProxies.push_back(commit);
	database.forward = Standalone<StringRef>("elsewhere"_sr);
	VersionHistory history(44);
	history.mutations.push_back_deep(history.mutations.arena(), MutationRef(MutationRef::SetValue, "a"_sr, "b"_sr));
	database.history.push_back(history);
	database.clusterId = uid(10);
	database.tenantMode = TenantMode::OPTIONAL_TENANT;
	database.metaclusterName = Standalone<StringRef>("meta"_sr);
	answer("client_info", database);

	ProtocolInfoRequest protocol;
	protocol.reply = reply<ProtocolInfoReply>(11);
	visit("get_protocol", protocol);
	ProtocolInfoReply version;
	version.version = currentProtocolVersion();
	version.version.addObjectSerializerFlag();
	answer("protocol", version);

	CheckDescriptorMutableRequest descriptor;
	descriptor.reply = reply<CheckDescriptorMutableReply>(12);
	visit("get_mutable", descriptor);
	answer("mutable", CheckDescriptorMutableReply(true));
}

void proxies() {
	GetReadVersionRequest version(span(), 3, TransactionPriority::DEFAULT, 90, 1, {}, Optional<UID>(uid(1)));
	version.tags[Standalone<StringRef>("tag"_sr)] = 5;
	version.reply = reply<GetReadVersionReply>(2);
	visit("get_read_version", version);

	GetReadVersionReply granted;
	granted.processBusyTime = 6;
	granted.version = 7;
	granted.locked = true;
	granted.metadataVersion = Standalone<StringRef>("0123456789"_sr);
	granted.midShardSize = 8;
	granted.rkBatchThrottled = true;
	granted.tagThrottleInfo[Standalone<StringRef>("slow"_sr)] = ClientTagThrottleLimits(2.5, now() + 4);
	granted.proxyTagThrottledDuration = 1.5;
	granted.proxyId = uid(3);
	answer("read_version", granted);

	Arena arena;
	GetKeyServerLocationsRequest locate(span(), tenant(), "begin"_sr, Optional<KeyRef>("end"_sr), 100, true, 9, arena);
	locate.reply = reply<GetKeyServerLocationsReply>(4);
	visit("get_locations", locate);

	GetKeyServerLocationsReply located;
	located.results.push_back({ KeyRangeRef("a"_sr, "b"_sr), { storage() } });
	located.resultsTssMapping.push_back({ uid(5), storage() });
	located.resultsTagMapping.push_back({ uid(6), Tag(-3, 517) });
	answer("locations", located);

	CommitTransactionRequest commit(span());
	commit.transaction.read_conflict_ranges.push_back_deep(commit.arena, KeyRangeRef("a"_sr, "c"_sr));
	commit.transaction.write_conflict_ranges.push_back_deep(commit.arena, KeyRangeRef("b"_sr, "b\x00"_sr));
	commit.transaction.mutations.push_back_deep(commit.arena, MutationRef(MutationRef::SetValue, "k"_sr, "v"_sr));
	commit.transaction.mutations.push_back_deep(commit.arena, MutationRef(MutationRef::ClearRange, "k"_sr, "k\x00"_sr));
	commit.transaction.mutations.push_back_deep(commit.arena, MutationRef(MutationRef::AddValue, "n"_sr, "1234"_sr));
	commit.transaction.read_snapshot = 1000;
	commit.transaction.report_conflicting_keys = true;
	commit.transaction.lock_aware = true;
	commit.transaction.spanContext = span();
	commit.reply = reply<CommitID>(7);
	commit.flags = 5;
	commit.debugID = uid(8);
	ClientTrCommitCostEstimation cost;
	cost.opsCount = 2;
	cost.writeCosts = 3;
	cost.clearIdxCosts.push_back({ 1, 4 });
	cost.expensiveCostEstCount = 5;
	commit.commitCostEstimation = cost;
	commit.tagSet = tags();
	commit.tenantInfo = tenant();
	commit.idempotencyId = IdempotencyIdRef(commit.arena, IdempotencyIdRef("0123456789abcdef"_sr));
	visit("commit", commit);

	CommitTransactionRequest blank;
	blank.reply = reply<CommitID>(9);
	visit("blank_commit", blank);

	VectorRef<int> conflicts;
	conflicts.push_back(arena, 3);
	conflicts.push_back(arena, 1);
	answer("committed", CommitID(-1, 258, Standalone<StringRef>("meta"_sr), Standalone<VectorRef<int>>(conflicts, arena)));

	visit("expire", ExpireIdempotencyIdRequest(5, 6, tenant()));

	GetTenantIdRequest tenants("name"_sr, 7);
	tenants.reply = reply<GetTenantIdReply>(10);
	visit("get_tenant", tenants);
	answer("tenant", GetTenantIdReply(99));

	GetHealthMetricsRequest health(true);
	health.reply = reply<GetHealthMetricsReply>(11);
	visit("get_health", health);
	answer("health", GetHealthMetricsReply());

	GetDDMetricsRequest shards(KeyRangeRef("a"_sr, "z"_sr), 10);
	shards.reply = reply<GetDDMetricsReply>(12);
	visit("get_shard_metrics", shards);
	GetDDMetricsReply measured;
	measured.storageMetricsList.push_back_deep(measured.storageMetricsList.arena(), DDMetricsRef(5, 6, "a"_sr));
	answer("shard_metrics", measured);

	ExclusionSafetyCheckRequest exclusion({ AddressExclusion(IPAddress(0x7f000001), 4500) });
	exclusion.reply = reply<ExclusionSafetyCheckReply>(13);
	visit("get_exclusion_safety", exclusion);
	answer("exclusion_safety", ExclusionSafetyCheckReply(true));
	ProxySnapRequest snapshot("snap"_sr, uid(15), uid(17));
	snapshot.reply = reply<Void>(16);
	visit("take_snapshot", snapshot);

	GlobalConfigRefreshRequest config(14);
	config.reply = reply<GlobalConfigRefreshReply>(14);
	visit("get_global_config", config);
	VectorRef<KeyValueRef> entries;
	entries.push_back_deep(arena, KeyValueRef("key"_sr, "value"_sr));
	answer("global_config", GlobalConfigRefreshReply(arena, 15, RangeResultRef(entries, true, Optional<KeyRef>("key"_sr))));
}

void reads() {
	Arena arena;
	GetValueRequest value(span(), tenant(), "key"_sr, 5, tags(), options(), VersionVector(9));
	value.reply = reply<GetValueReply>(1);
	visit("get_value", value);
	GetValueReply found(Optional<Value>("value"_sr), true);
	found.penalty = 1.25;
	answer("value", found);
	GetValueReply failed;
	failed.penalty = 1;
	failed.error = wrong_shard_server();
	answer("failed_value", failed);

	GetKeyRequest key(span(), tenant(), KeySelectorRef("key"_sr, true, -3), 6, tags(), options(), VersionVector());
	key.reply = reply<GetKeyReply>(2);
	visit("get_key", key);
	GetKeyReply resolved(KeySelectorRef("found"_sr, true, 0), false);
	resolved.penalty = 2;
	answer("key", resolved);

	GetKeyValuesRequest range;
	range.spanContext = span();
	range.tenantInfo = tenant();
	range.begin = KeySelectorRef("a"_sr, false, 1);
	range.end = KeySelectorRef("b"_sr, true, 1);
	range.version = 7;
	range.limit = -10;
	range.limitBytes = 80000;
	range.tags = tags();
	range.options = options();
	range.reply = reply<GetKeyValuesReply>(3);
	visit("get_range", range);
	GetKeyValuesReply rows;
	rows.penalty = 1;
	VectorRef<KeyValueRef> pairs;
	pairs.push_back_deep(rows.arena, KeyValueRef("first"_sr, "1"_sr));
	pairs.push_back_deep(rows.arena, KeyValueRef("second"_sr, ""_sr));
	rows.data = VectorRef<KeyValueRef, VecSerStrategy::String>(pairs);
	rows.version = 8;
	rows.more = true;
	answer("range", rows);

	GetKeyValuesStreamRequest stream;
	stream.spanContext = span();
	stream.begin = range.begin;
	stream.end = range.end;
	stream.version = 9;
	stream.limit = 11;
	stream.limitBytes = 12;
	if (encoded.empty()) {
		visit("get_stream", stream);
	}
	GetKeyValuesStreamReply part(rows);
	part.acknowledgeToken = uid(5);
	part.sequence = 6;
	answer("stream", part);

	GetMappedKeyValuesRequest mapped;
	mapped.spanContext = span();
	mapped.tenantInfo = tenant();
	mapped.begin = range.begin;
	mapped.end = range.end;
	mapped.mapper = "mapper"_sr;
	mapped.version = 13;
	mapped.limit = 14;
	mapped.limitBytes = 15;
	mapped.reply = reply<GetMappedKeyValuesReply>(7);
	visit("get_mapped", mapped);
	GetMappedKeyValuesReply joined;
	joined.penalty = 1;
	joined.version = 16;
	joined.more = false;
	MappedKeyValueRef single;
	single.key = "index"_sr;
	single.value = "entry"_sr;
	GetValueReqAndResultRef one;
	one.key = "record"_sr;
	one.result = "value"_sr;
	single.reqAndResult = one;
	joined.data.push_back_deep(joined.arena, single);
	GetRangeReqAndResultRef many;
	many.begin = range.begin;
	many.end = range.end;
	VectorRef<KeyValueRef> entries;
	entries.push_back_deep(arena, KeyValueRef("key"_sr, "value"_sr));
	many.result = RangeResultRef(entries, false);
	single.reqAndResult = many;
	joined.data.push_back_deep(joined.arena, single);
	answer("mapped", joined);

	WatchValueRequest watch(span(), tenant(), "key"_sr, Optional<Value>("value"_sr), 17, tags(), uid(8));
	watch.reply = reply<WatchValueReply>(9);
	visit("watch", watch);
	WatchValueReply changed(18);
	changed.cached = true;
	answer("changed", changed);
}

void measurements() {
	WaitMetricsRequest wait(tenant(), 5, KeyRangeRef("a"_sr, "b"_sr), metrics(10), metrics(20));
	wait.reply = reply<StorageMetrics>(1);
	visit("wait_metrics", wait);
	answer("metrics", metrics(30));

	SplitMetricsRequest split(KeyRangeRef("a"_sr, "b"_sr), metrics(1), metrics(2), metrics(3), true, 40);
	split.reply = reply<SplitMetricsReply>(2);
	visit("split_metrics", split);
	SplitMetricsReply splits;
	splits.splits.push_back_deep(splits.splits.arena(), "middle"_sr);
	splits.used = metrics(4);
	splits.more = true;
	answer("splits", splits);

	SplitRangeRequest points(tenant(), KeyRangeRef("a"_sr, "b"_sr), 1000);
	points.reply = reply<SplitRangeReply>(3);
	visit("split_range", points);
	SplitRangeReply found;
	found.splitPoints.push_back_deep(found.splitPoints.arena(), "point"_sr);
	answer("split_points", found);

	ReadHotSubRangeRequest hot(KeyRangeRef("a"_sr, "b"_sr), ReadHotSubRangeRequest::SplitType::READ_OPS, 5);
	hot.reply = reply<ReadHotSubRangeReply>(4);
	visit("read_hot", hot);
	ReadHotSubRangeReply ranges;
	ReadHotRangeWithMetrics range(KeyRangeRef("a"_sr, "b"_sr), int64_t(4), 8.0, 16.0);
	ranges.readHotRanges.push_back_deep(ranges.readHotRanges.arena(), range);
	answer("hot_ranges", ranges);

	GetStorageMetricsRequest storage;
	storage.reply = reply<GetStorageMetricsReply>(5);
	visit("get_storage_metrics", storage);
	GetStorageMetricsReply load;
	load.load = metrics(1);
	load.available = metrics(2);
	load.capacity = metrics(3);
	load.bytesInputRate = 4;
	load.versionLag = 5;
	load.lastUpdate = 6;
	load.bytesDurable = 7;
	load.bytesInput = 8;
	answer("storage_metrics", load);
}

void cluster() {
	ClusterControllerClientInterface controller;
	ClusterInterface& interface = controller.clientInterface;
	interface.openDatabase = RequestStream<OpenDatabaseRequest>(endpoint(1));
	interface.failureMonitoring = RequestStream<FailureMonitoringRequest>(endpoint(2));
	interface.databaseStatus = RequestStream<StatusRequest>(endpoint(3));
	interface.ping = RequestStream<ReplyPromise<Void>>(endpoint(4));
	interface.getClientWorkers = RequestStream<GetClientWorkersRequest>(endpoint(5));
	interface.forceRecovery = RequestStream<ForceRecoveryRequest>(endpoint(6));
	interface.moveShard = RequestStream<MoveShardRequest>(endpoint(7));
	interface.repairSystemData = RequestStream<RepairSystemDataRequest>(endpoint(8));
	interface.splitShard = RequestStream<SplitShardRequest>(endpoint(9));
	interface.triggerAudit = RequestStream<TriggerAuditRequest>(endpoint(10));
	visit("cluster_controller", controller);

	StatusRequest status;
	status.reply = reply<StatusReply>(11);
	visit("get_status", status);
	StatusReply document;
	document.statusStr = "{\"client\":{}}";
	answer("status", document);

	GetClientWorkersRequest list;
	list.reply = reply<std::vector<ClientWorkerInterface>>(12);
	visit("get_workers", list);
	ClientWorkerInterface worker;
	worker.reboot = RequestStream<RebootRequest>(endpoint(13));
	worker.profiler = RequestStream<ProfilerRequest>(endpoint(14));
	worker.setFailureInjection = RequestStream<SetFailureInjection>(endpoint(15));
	answer("workers", std::vector<ClientWorkerInterface>{ worker });

	visit("reboot", RebootRequest(true, false, 16));
	ForceRecoveryRequest recovery("dc"_sr);
	recovery.reply = reply<Void>(17);
	visit("force_recovery", recovery);
}

}

int main(int argc, char** argv) {
	platformInit();
	Error::init();
	setThreadLocalDeterministicRandomSeed(1);
	g_network = newNet2(TLSConfig());
	FlowTransport::createInstance(true, 1, WLTOKEN_RESERVED_COUNT);
	if (argc > 1) {
		std::ifstream lines(argv[1]);
		std::string name, bytes;
		while (lines >> name >> bytes) {
			encoded[name] = bytes;
		}
		if (encoded.empty()) {
			std::cout << "nothing to verify in " << argv[1] << std::endl;
			_exit(1);
		}
	}
	transport();
	coordination();
	proxies();
	reads();
	measurements();
	cluster();
	std::cout.flush();
	_exit(failures ? 1 : 0);
}
