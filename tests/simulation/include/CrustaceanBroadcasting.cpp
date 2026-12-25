#include "CrustaceanBroadcasting.h"
#include "fdbclient/ClusterConnectionMemoryRecord.h"
#include "fdbrpc/LoadBalance.actor.h"
#include "fdbrpc/genericactors.actor.h"
#include "fdbserver/Knobs.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

using ConfigFollowerInfo = ModelInterface<ConfigFollowerInterface>;

enum class CrustaceanErrand : int32_t { Repair, Update, Survey };
enum class CrustaceanPush : int32_t { Snapshot, Changes };

struct CrustaceanElectorate {
	uint64_t coordinators;
	double polling;
	double compaction;
	int32_t members;
};

struct CrustaceanFollowers {
	std::vector<ConfigFollowerInterface> members;
	UID id = deterministicRandom()->randomUniqueID();
};

struct CrustaceanParty {
	std::vector<ConfigFollowerInterface> members;
	CrustaceanErrand errand;
	Reference<ConfigFollowerInfo> info;
};

struct CrustaceanConfigSource {
	ConfigFollowerInterface server;
	UID id = deterministicRandom()->randomUniqueID();
	CounterCollection counters{ "ConfigConsumer" };
	std::array<Counter, 4> feats{ { Counter("CompactRequest", counters),
		                            Counter("SuccessfulChangeRequest", counters),
		                            Counter("FailedChangeRequest", counters),
		                            Counter("SnapshotRequest", counters) } };
	Future<Void> logger = counters.traceCounters("ConfigConsumerMetrics",
	                                             id,
	                                             SERVER_KNOBS->WORKER_LOGGING_INTERVAL,
	                                             "ConfigConsumerMetrics");
};

struct CrustaceanClient {
	ConfigBroadcastInterface worker;
	Future<Void> watcher;
};

extern "C" {
CrustaceanBroadcaster* crustacean_broadcaster_follow(CrustaceanConfigNewsroom*,
                                                     CrustaceanCoordinationId,
                                                     CrustaceanFollowers*,
                                                     CrustaceanElectorate);
CrustaceanBroadcaster* crustacean_broadcaster_relay(CrustaceanConfigNewsroom*,
                                                    CrustaceanCoordinationId,
                                                    CrustaceanConfigSource*,
                                                    CrustaceanElectorate);
void crustacean_broadcaster_close(CrustaceanBroadcaster*);
uint64_t crustacean_broadcaster_register(const CrustaceanBroadcaster*,
                                         CrustaceanClient*,
                                         CrustaceanKey details,
                                         CrustaceanCompletion);
void crustacean_broadcaster_extend(const CrustaceanBroadcaster*, CrustaceanKey changes, int64_t latest);
void crustacean_broadcaster_compact(const CrustaceanBroadcaster*, int64_t version);
uint64_t crustacean_broadcaster_report(const CrustaceanBroadcaster*, CrustaceanCompletion);
uint64_t crustacean_broadcaster_failure(const CrustaceanBroadcaster*, CrustaceanCompletion);
uint64_t crustacean_broadcaster_departure(const CrustaceanBroadcaster*, CrustaceanCoordinationId, CrustaceanCompletion);
}

namespace {

constexpr double POLLING_INTERVAL = 0.5;
constexpr double NO_COMPACTION = -1;

Value addressOf(NetworkAddress address) {
	address.fromHostname = false;
	return Value(address.toString());
}

CrustaceanConfigSource* toSource(const ConfigFollowerInterface& server) {
	auto source = new CrustaceanConfigSource();
	source->server = server;
	return source;
}

uint64_t hashOf(const std::string& connection) {
	return std::hash<std::string>()(connection);
}

template <class Request>
Future<REPLY_TYPE(Request)> asked(const RequestStream<Request>& stream,
                                  const Optional<Hostname>& hostname,
                                  WellKnownEndpoints token,
                                  const Request& request) {
	return hostname.present() ? retryGetReplyFromHostname(request, hostname.get(), token) : stream.getReply(request);
}

Future<ConfigFollowerGetCommittedVersionReply> askStanding(const ConfigFollowerInterface& server) {
	return asked(server.getCommittedVersion,
	             server.hostname,
	             WLTOKEN_CONFIGFOLLOWER_GETCOMMITTEDVERSION,
	             ConfigFollowerGetCommittedVersionRequest{});
}
Future<Void> askCompaction(const ConfigFollowerInterface& server, Version version) {
	return asked(
	    server.compact, server.hostname, WLTOKEN_CONFIGFOLLOWER_COMPACT, ConfigFollowerCompactRequest{ version });
}

Value describe(const ConfigFollowerGetCommittedVersionReply& reply) {
	return toConfiguration(reply);
}
Value describe(const ConfigBroadcastRegisteredReply& reply) {
	return toConfiguration(reply);
}
Value describe(const ConfigFollowerGetChangesReply& reply) {
	return toConfiguration(static_cast<const VectorRef<VersionedConfigMutationRef>&>(reply.changes),
	                       reply.annotations);
}
Value describe(const ConfigFollowerGetSnapshotAndChangesReply& reply) {
	return toConfiguration(reply.snapshotVersion,
	                       reply.snapshot,
	                       static_cast<const VectorRef<VersionedConfigMutationRef>&>(reply.changes),
	                       reply.annotations);
}
Value describe(const Optional<Value>& previousCoordinators) {
	return previousCoordinators.present()
	           ? toConfiguration(
	                 true, previousCoordinators.get(), hashOf(previousCoordinators.get().toString()))
	           : toConfiguration(false);
}

template <class T>
CrustaceanOperation* answered(const Future<T>& reply) {
	return toOperation(Future<Value>(map(reply, [](const T& answer) { return describe(answer); })));
}

template <class Request>
Future<Void> connect(RequestStream<Request>* stream, const Optional<Hostname>& hostname, WellKnownEndpoints token) {
	return hostname.present() ? tryInitializeRequestStream(stream, hostname.get(), token) : Future<Void>(Void());
}
Future<Void> connect(ConfigFollowerInterface& member, CrustaceanErrand errand) {
	return errand == CrustaceanErrand::Survey
	           ? connect(&member.getSnapshotAndChanges, member.hostname, WLTOKEN_CONFIGFOLLOWER_GETSNAPSHOTANDCHANGES)
	           : connect(&member.getChanges, member.hostname, WLTOKEN_CONFIGFOLLOWER_GETCHANGES);
}

double patienceFor(CrustaceanErrand errand) {
	const std::array patience{ SERVER_KNOBS->GET_COMMITTED_VERSION_TIMEOUT,
		                       SERVER_KNOBS->FETCH_CHANGES_TIMEOUT,
		                       SERVER_KNOBS->GET_SNAPSHOT_AND_CHANGES_TIMEOUT };
	return patience[size_t(errand)];
}

double restartDelay(const CrustaceanClient* client) {
	return client->worker.address() == g_network->getLocalAddress() ? SERVER_KNOBS->BROADCASTER_SELF_UPDATE_DELAY : 0.0;
}

BinaryReader toReader(CrustaceanKey contents) {
	return BinaryReader(toRef(contents), AssumeVersion(defaultProtocolVersion));
}

JsonBuilderArray describeMutations(const VectorRef<VersionedConfigMutationRef>& mutations) {
	JsonBuilderArray described;
	for (const auto& versioned : mutations) {
		const auto& mutation = versioned.mutation;
		JsonBuilderObject entry;
		entry["version"] = versioned.version;
		entry["type"] = mutation.isSet() ? "set" : "clear";
		entry["config_class"] = mutation.getConfigClass().orDefault("<global>"_sr);
		entry["knob_name"] = mutation.getKnobName();
		if (mutation.isSet()) {
			entry["knob_value"] = mutation.getValue().toString();
		}
		described.push_back(std::move(entry));
	}
	return described;
}
JsonBuilderArray describeCommits(const VectorRef<VersionedConfigCommitAnnotationRef>& annotations) {
	JsonBuilderArray described;
	for (const auto& versioned : annotations) {
		JsonBuilderObject entry;
		entry["version"] = versioned.version;
		entry["description"] = versioned.annotation.description;
		entry["timestamp"] = versioned.annotation.timestamp;
		described.push_back(std::move(entry));
	}
	return described;
}
JsonBuilderObject describeSnapshot(const CrustaceanSnapshot& snapshot) {
	std::map<Optional<Key>, JsonBuilderObject> classes;
	for (const auto& [key, knob] : snapshot) {
		classes[key.configClass.castTo<Key>()][key.knobName] = knob.toString();
	}
	JsonBuilderObject described;
	for (auto& [configClass, knobs] : classes) {
		described[configClass.orDefault("<global>"_sr)] = std::move(knobs);
	}
	return described;
}

}

CrustaceanConfigBroadcaster::CrustaceanConfigBroadcaster(Future<Optional<Value>> previousCoordinators)
  : id(deterministicRandom()->randomUniqueID()), newsroom{ previousCoordinators },
    logger(newsroom.counters.traceCounters(
        "ConfigBroadcasterMetrics", id, SERVER_KNOBS->WORKER_LOGGING_INTERVAL, "ConfigBroadcasterMetrics")) {}

CrustaceanConfigBroadcaster::CrustaceanConfigBroadcaster(const ConfigFollowerInterface& server)
  : CrustaceanConfigBroadcaster(Future<Optional<Value>>(Optional<Value>())) {
	auto source = toSource(server);
	TraceEvent(SevDebug, "ConfigBroadcasterStartingConsumer", id).detail("Consumer", source->id);
	broadcaster = crustacean_broadcaster_relay(
	    &newsroom, toIdentity(id), source, CrustaceanElectorate{ 0, POLLING_INTERVAL, NO_COMPACTION, 1 });
}

CrustaceanConfigBroadcaster::CrustaceanConfigBroadcaster(const ServerCoordinators& coordinators,
                                                         ConfigDBType configDBType,
                                                         Future<Optional<Value>> previousCoordinators)
  : CrustaceanConfigBroadcaster(configDBType == ConfigDBType::PAXOS ? previousCoordinators
                                                                    : Future<Optional<Value>>(Optional<Value>())) {
	ASSERT(configDBType != ConfigDBType::DISABLED);
	const bool isSimple = configDBType == ConfigDBType::SIMPLE;
	auto source = isSimple ? toSource(coordinators.configServers[0]) : nullptr;
	auto followers = isSimple ? nullptr : new CrustaceanFollowers{ coordinators.configServers };
	const CrustaceanElectorate electorate{ hashOf(coordinators.ccr->getConnectionString().toString()),
		                                   POLLING_INTERVAL,
		                                   SERVER_KNOBS->COMPACTION_INTERVAL,
		                                   int32_t(coordinators.configServers.size()) };
	TraceEvent(SevInfo, "ConfigBroadcasterStartingConsumer", id)
	    .detail("Consumer", isSimple ? source->id : followers->id)
	    .detail("UsingSimpleConsumer", isSimple)
	    .detail("CoordinatorsCount", electorate.members)
	    .detail("CoordinatorsHash", electorate.coordinators)
	    .detail("CompactionInterval", electorate.compaction);
	broadcaster = isSimple ? crustacean_broadcaster_relay(&newsroom, toIdentity(id), source, electorate)
	                       : crustacean_broadcaster_follow(&newsroom, toIdentity(id), followers, electorate);
}

CrustaceanConfigBroadcaster::~CrustaceanConfigBroadcaster() {
	crustacean_broadcaster_close(broadcaster);
}

Future<Void> CrustaceanConfigBroadcaster::registerNode(const ConfigBroadcastInterface& worker,
                                                       Version lastSeen,
                                                       const ConfigClassSet& configClassSet,
                                                       Future<Void> watcher,
                                                       bool isCoordinator) {
	BinaryWriter details(AssumeVersion(defaultProtocolVersion));
	details << worker.id() << int32_t(configClassSet.getClasses().size());
	for (const Key& configClass : configClassSet.getClasses()) {
		details << configClass;
	}
	details << lastSeen << isCoordinator;
	const Value subscription = details.toValue();
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_broadcaster_register(
		    broadcaster, new CrustaceanClient{ worker, watcher }, toCrustacean(subscription), completion);
	});
}

void CrustaceanConfigBroadcaster::applyChanges(const VectorRef<VersionedConfigMutationRef>& changes,
                                               Version mostRecent,
                                               const VectorRef<VersionedConfigCommitAnnotationRef>& annotations) {
	const Value contents = toConfiguration(changes, annotations);
	crustacean_broadcaster_extend(broadcaster, toCrustacean(contents), mostRecent);
}
void CrustaceanConfigBroadcaster::compact(Version version) {
	crustacean_broadcaster_compact(broadcaster, version);
}
Future<Void> CrustaceanConfigBroadcaster::getError() const {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_broadcaster_failure(broadcaster, completion); });
}
Future<Void> CrustaceanConfigBroadcaster::getClientFailure(UID client) const {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_broadcaster_departure(broadcaster, toIdentity(client), completion);
	});
}
JsonBuilderObject CrustaceanConfigBroadcaster::getStatus() const {
	const Value report = CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		                     return crustacean_broadcaster_report(broadcaster, completion);
	                     }).get();
	BinaryReader reader(report, AssumeVersion(defaultProtocolVersion));
	const CrustaceanChanges changes = readChanges(reader);
	const CrustaceanSnapshot snapshot = readSnapshot(reader);
	Version lastCompacted, mostRecent;
	reader >> lastCompacted >> mostRecent;
	JsonBuilderObject status;
	status["mutations"] = describeMutations(changes.mutations);
	status["commits"] = describeCommits(changes.annotations);
	status["snapshot"] = describeSnapshot(snapshot);
	status["last_compacted_version"] = lastCompacted;
	status["most_recent_version"] = mostRecent;
	return status;
}

extern "C" {

void crustacean_followers_drop(CrustaceanFollowers* followers) {
	delete followers;
}
CrustaceanCoordinationId crustacean_followers_id(const CrustaceanFollowers* followers) {
	return toIdentity(followers->id);
}
size_t crustacean_followers_count(const CrustaceanFollowers* followers) {
	return followers->members.size();
}
Value* crustacean_followers_address(const CrustaceanFollowers* followers, size_t member) {
	return new Value(addressOf(followers->members[member].address()));
}
CrustaceanOperation* crustacean_followers_standing(const CrustaceanFollowers* followers, size_t member) {
	return answered(timeoutError(askStanding(followers->members[member]), SERVER_KNOBS->GET_COMMITTED_VERSION_TIMEOUT));
}
CrustaceanOperation* crustacean_followers_roll_forward(const CrustaceanFollowers* followers,
                                                       size_t member,
                                                       CrustaceanKey contents) {
	const ConfigFollowerInterface& server = followers->members[member];
	BinaryReader reader = toReader(contents);
	ConfigFollowerRollforwardRequest request;
	reader >> request.rollback >> request.lastKnownCommitted >> request.target;
	const CrustaceanChanges changes = readChanges(reader);
	request.mutations = changes.mutations;
	request.annotations = changes.annotations;
	reader >> request.specialZeroQuorum;
	return toOperation(
	    timeoutError(asked(server.rollforward, server.hostname, WLTOKEN_CONFIGFOLLOWER_ROLLFORWARD, request),
	                 SERVER_KNOBS->GET_COMMITTED_VERSION_TIMEOUT));
}
CrustaceanOperation* crustacean_followers_compact(const CrustaceanFollowers* followers, size_t member, int64_t version) {
	return toOperation(askCompaction(followers->members[member], version));
}
CrustaceanParty* crustacean_followers_select(const CrustaceanFollowers* followers,
                                             CrustaceanMembers selected,
                                             CrustaceanErrand errand) {
	auto party = new CrustaceanParty{ {}, errand, {} };
	for (size_t index = 0; index < selected.count; ++index) {
		party->members.push_back(followers->members[selected.first[index]]);
	}
	return party;
}

void crustacean_party_drop(CrustaceanParty* party) {
	delete party;
}
CrustaceanOperation* crustacean_party_connect(CrustaceanParty* party) {
	std::vector<Future<Void>> connections;
	for (ConfigFollowerInterface& member : party->members) {
		connections.push_back(connect(member, party->errand));
	}
	return toOperation(waitForAll(connections));
}
void crustacean_party_assemble(CrustaceanParty* party) {
	party->info = makeReference<ConfigFollowerInfo>(party->members);
}
CrustaceanOperation* crustacean_party_changes(const CrustaceanParty* party, int64_t seen, int64_t until) {
	return answered(timeoutError(basicLoadBalance(party->info,
	                                              &ConfigFollowerInterface::getChanges,
	                                              ConfigFollowerGetChangesRequest{ seen, until }),
	                             patienceFor(party->errand)));
}
CrustaceanOperation* crustacean_party_contents(const CrustaceanParty* party, int64_t until) {
	return answered(timeoutError(basicLoadBalance(party->info,
	                                              &ConfigFollowerInterface::getSnapshotAndChanges,
	                                              ConfigFollowerGetSnapshotAndChangesRequest{ until }),
	                             patienceFor(party->errand)));
}

void crustacean_source_drop(CrustaceanConfigSource* source) {
	delete source;
}
CrustaceanCoordinationId crustacean_source_id(const CrustaceanConfigSource* source) {
	return toIdentity(source->id);
}
Value* crustacean_source_address(const CrustaceanConfigSource* source) {
	return new Value(addressOf(source->server.address()));
}
CrustaceanOperation* crustacean_source_standing(const CrustaceanConfigSource* source) {
	return answered(askStanding(source->server));
}
CrustaceanOperation* crustacean_source_compact(const CrustaceanConfigSource* source, int64_t version) {
	return toOperation(askCompaction(source->server, version));
}
CrustaceanOperation* crustacean_source_changes(const CrustaceanConfigSource* source, int64_t seen, int64_t until) {
	return answered(asked(source->server.getChanges,
	                      source->server.hostname,
	                      WLTOKEN_CONFIGFOLLOWER_GETCHANGES,
	                      ConfigFollowerGetChangesRequest{ seen, until }));
}
CrustaceanOperation* crustacean_source_contents(const CrustaceanConfigSource* source, int64_t until) {
	return answered(asked(source->server.getSnapshotAndChanges,
	                      source->server.hostname,
	                      WLTOKEN_CONFIGFOLLOWER_GETSNAPSHOTANDCHANGES,
	                      ConfigFollowerGetSnapshotAndChangesRequest{ until }));
}
void crustacean_source_count(CrustaceanConfigSource* source, int32_t feat) {
	++source->feats[feat];
}

void crustacean_client_drop(CrustaceanClient* client) {
	delete client;
}
Value* crustacean_client_address(const CrustaceanClient* client) {
	return new Value(addressOf(client->worker.address()));
}
CrustaceanOperation* crustacean_client_registration(const CrustaceanClient* client) {
	return answered(brokenPromiseToNever(client->worker.registered.getReply(ConfigBroadcastRegisteredRequest{})));
}
CrustaceanOperation* crustacean_client_prepare(const CrustaceanClient* client, CrustaceanKey contents) {
	BinaryReader reader = toReader(contents);
	ConfigBroadcastReadyRequest request;
	reader >> request.coordinatorsHash;
	request.snapshot = readSnapshot(reader);
	reader >> request.snapshotVersion >> request.liveVersion;
	return toOperation(success(brokenPromiseToNever(client->worker.ready.getReply(request))));
}
CrustaceanOperation* crustacean_client_replace(const CrustaceanClient* client, CrustaceanKey contents, int64_t version) {
	BinaryReader reader = toReader(contents);
	const ConfigBroadcastSnapshotRequest request(version, readSnapshot(reader), restartDelay(client));
	return toOperation(success(brokenPromiseToNever(client->worker.snapshot.getReply(request))));
}
CrustaceanOperation* crustacean_client_extend(const CrustaceanClient* client, CrustaceanKey contents, int64_t latest) {
	BinaryReader reader = toReader(contents);
	const ConfigBroadcastChangesRequest request(latest, readMutations(reader), restartDelay(client));
	return toOperation(brokenPromiseToNever(success(client->worker.changes.getReply(request))));
}
CrustaceanOperation* crustacean_client_death(const CrustaceanClient* client) {
	return toOperation(client->watcher);
}

void crustacean_newsroom_count(CrustaceanConfigNewsroom* newsroom, CrustaceanPush push) {
	++(push == CrustaceanPush::Snapshot ? newsroom->snapshotRequest : newsroom->successfulChangeRequest);
}
CrustaceanOperation* crustacean_newsroom_previous(const CrustaceanConfigNewsroom* newsroom) {
	return answered(newsroom->previousCoordinators);
}
CrustaceanOutcome crustacean_newsroom_followers(CrustaceanKey connection) {
	return attempted([&]() {
		const ServerCoordinators coordinators(
		    makeReference<ClusterConnectionMemoryRecord>(ClusterConnectionString(toRef(connection).toString())));
		return new CrustaceanFollowers{ coordinators.configServers };
	});
}
}
