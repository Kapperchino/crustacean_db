#include "CrustaceanConfiguration.h"
#include "fdbserver/Knobs.h"

extern "C" {
CrustaceanNode* crustacean_node_open(CrustaceanConfigStation*, OnDemandStore*, CrustaceanCoordinationId);
void crustacean_node_close(CrustaceanNode*);
uint64_t crustacean_node_serve(const CrustaceanNode*,
                               CrustaceanDoors broadcasts,
                               CrustaceanDoors transactions,
                               CrustaceanDoors follows,
                               CrustaceanDoors compactions,
                               CrustaceanCompletion);
uint64_t crustacean_node_serve_broadcasts(const CrustaceanNode*, CrustaceanDoors, CrustaceanCompletion);
uint64_t crustacean_node_serve_transactions(const CrustaceanNode*, CrustaceanDoors, CrustaceanCompletion);
uint64_t crustacean_node_serve_follower(const CrustaceanNode*,
                                        CrustaceanDoors follows,
                                        CrustaceanDoors compactions,
                                        CrustaceanCompletion);
uint64_t crustacean_mutation_key(int64_t version, uint32_t index, CrustaceanCompletion);
int64_t crustacean_mutation_key_version(CrustaceanKey);

CrustaceanOutcome crustacean_local_open(CrustaceanWorkplace*,
                                        OnDemandStore*,
                                        CrustaceanCoordinationId,
                                        CrustaceanKey path,
                                        CrustaceanKey manual);
void crustacean_local_close(CrustaceanLocal*);
uint64_t crustacean_local_load(const CrustaceanLocal*, CrustaceanCompletion);
uint64_t crustacean_local_consume(const CrustaceanLocal*, CrustaceanDoors, CrustaceanCompletion);
uint64_t crustacean_local_update(const CrustaceanLocal*, CrustaceanKey update, CrustaceanCompletion);
int64_t crustacean_local_seen(const CrustaceanLocal*);
uint64_t crustacean_local_path(const CrustaceanLocal*, CrustaceanCompletion);
CrustaceanOutcome crustacean_workplace_try(CrustaceanWorkplace*,
                                           OnDemandStore*,
                                           CrustaceanKey name,
                                           CrustaceanKey document);
}

void encode(BinaryWriter& writer, const KnobValueRef& knob) {
	writer << ObjectWriter::toValue(knob, IncludeVersion()) << Value(knob.toString());
}
void encode(BinaryWriter& writer, const ConfigMutationRef& mutation) {
	writer << mutation.getKey() << mutation.isSet();
	if (mutation.isSet()) {
		encode(writer, mutation.getValue());
	}
	writer << ObjectWriter::toValue(mutation, IncludeVersion());
}
void encode(BinaryWriter& writer, const VectorRef<ConfigMutationRef>& mutations) {
	writer << mutations.size();
	for (const auto& mutation : mutations) {
		encode(writer, mutation);
	}
}
void encode(BinaryWriter& writer, const VectorRef<VersionedConfigMutationRef>& mutations) {
	writer << mutations.size();
	for (const auto& versioned : mutations) {
		writer << versioned.version;
		encode(writer, versioned.mutation);
	}
}
void encode(BinaryWriter& writer, const CrustaceanSnapshot& snapshot) {
	writer << int32_t(snapshot.size());
	for (const auto& [key, knob] : snapshot) {
		writer << static_cast<const ConfigKeyRef&>(key);
		encode(writer, static_cast<const KnobValueRef&>(knob));
	}
}

namespace {

template <class T>
T readAs(BinaryReader& reader) {
	T field;
	reader >> field;
	return field;
}

ConfigMutation readMutation(BinaryReader& reader) {
	readAs<ConfigKey>(reader);
	if (readAs<bool>(reader)) {
		readKnob(reader);
	}
	return ObjectReader::fromStringRef<ConfigMutation>(readAs<Value>(reader), IncludeVersion());
}

CrustaceanLetter translate(const ConfigBroadcastRegisteredRequest& request) {
	return { Value(), replyTo(request.reply) };
}
CrustaceanLetter translate(const ConfigBroadcastReadyRequest& request) {
	return { toConfiguration(request.coordinatorsHash, request.snapshot, request.snapshotVersion, request.liveVersion),
		     replyTo(request.reply) };
}
CrustaceanLetter translate(const ConfigTransactionGetGenerationRequest& request) {
	return { toConfiguration(request.coordinatorsHash, request.lastSeenLiveVersion), replyTo(request.reply) };
}
CrustaceanLetter translate(const ConfigTransactionGetRequest& request) {
	return { toConfiguration(request.coordinatorsHash, request.generation, request.key), replyTo(request.reply) };
}
CrustaceanLetter translate(const ConfigTransactionCommitRequest& request) {
	return { toConfiguration(request.coordinatorsHash, request.generation, request.mutations, request.annotation),
		     replyTo(request.reply) };
}
CrustaceanLetter translate(const ConfigTransactionGetConfigClassesRequest& request) {
	return { toConfiguration(request.coordinatorsHash, request.generation), replyTo(request.reply) };
}
CrustaceanLetter translate(const ConfigTransactionGetKnobsRequest& request) {
	return { toConfiguration(request.coordinatorsHash, request.generation, request.configClass),
		     replyTo(request.reply) };
}
CrustaceanLetter translate(const ConfigFollowerGetSnapshotAndChangesRequest& request) {
	return { toConfiguration(request.mostRecentVersion), replyTo(request.reply) };
}
CrustaceanLetter translate(const ConfigFollowerGetChangesRequest& request) {
	return { toConfiguration(request.lastSeenVersion, request.mostRecentVersion), replyTo(request.reply) };
}
CrustaceanLetter translate(const ConfigFollowerRollforwardRequest& request) {
	return { toConfiguration(request.rollback,
		                     request.lastKnownCommitted,
		                     request.target,
		                     static_cast<const VectorRef<VersionedConfigMutationRef>&>(request.mutations),
		                     request.annotations,
		                     request.specialZeroQuorum),
		     replyTo(request.reply) };
}
CrustaceanLetter translate(const ConfigFollowerGetCommittedVersionRequest& request) {
	return { Value(), replyTo(request.reply) };
}
CrustaceanLetter translate(const ConfigFollowerLockRequest& request) {
	return { toConfiguration(request.coordinatorsHash), replyTo(request.reply) };
}
CrustaceanLetter translate(const ConfigFollowerCompactRequest& request) {
	return { toConfiguration(request.version), replyTo(request.reply) };
}
CrustaceanLetter translate(const ConfigBroadcastSnapshotRequest& request) {
	return { toConfiguration(request.snapshot, request.version, request.restartDelay), replyTo(request.reply) };
}
CrustaceanLetter translate(const ConfigBroadcastChangesRequest& request) {
	return { toConfiguration(static_cast<const VectorRef<VersionedConfigMutationRef>&>(request.changes),
		                     request.mostRecentVersion,
		                     request.restartDelay),
		     replyTo(request.reply) };
}

template <class Requests>
CrustaceanOperation* door(const Requests& requests) {
	return toListener(requests.getFuture(), [](const auto& request) { return translate(request); });
}
template <size_t N>
CrustaceanDoors toDoors(const std::array<CrustaceanOperation*, N>& doors) {
	return { doors.data(), doors.size() };
}

std::array<CrustaceanOperation*, 2> doorsOf(const ConfigBroadcastInterface& broadcasts) {
	return { door(broadcasts.registered), door(broadcasts.ready) };
}
std::array<CrustaceanOperation*, 5> doorsOf(const ConfigTransactionInterface& transactions) {
	return { door(transactions.getGeneration),
		     door(transactions.get),
		     door(transactions.commit),
		     door(transactions.getClasses),
		     door(transactions.getKnobs) };
}
std::array<CrustaceanOperation*, 5> doorsOf(const ConfigFollowerInterface& follows) {
	return { door(follows.getSnapshotAndChanges),
		     door(follows.getChanges),
		     door(follows.rollforward),
		     door(follows.getCommittedVersion),
		     door(follows.lock) };
}
std::array<CrustaceanOperation*, 1> compactionsOf(const ConfigFollowerInterface& follows) {
	return { door(follows.compact) };
}

Value toManual(const std::map<std::string, std::string>& manualKnobOverrides) {
	BinaryWriter writer(AssumeVersion(defaultProtocolVersion));
	writer << int32_t(manualKnobOverrides.size());
	for (const auto& [name, value] : manualKnobOverrides) {
		writer << StringRef(name) << StringRef(value);
	}
	return writer.toValue();
}
CrustaceanLocal* openLocal(CrustaceanWorkplace* workplace,
                           OnDemandStore* store,
                           UID id,
                           const std::string& configPath,
                           const std::map<std::string, std::string>& manualKnobOverrides) {
	const Value manual = toManual(manualKnobOverrides);
	const CrustaceanOutcome outcome = crustacean_local_open(
	    workplace, store, toIdentity(id), toCrustacean(StringRef(configPath)), toCrustacean(manual));
	demand(outcome);
	return reinterpret_cast<CrustaceanLocal*>(outcome.value);
}
std::unique_ptr<IKnobCollection> testKnobs(IsSimulated isSimulated) {
	return IKnobCollection::create(IKnobCollection::Type::TEST, Randomize::False, isSimulated);
}

template <class Describe>
CrustaceanOutcome described(Describe describe) {
	return attempted([&]() { return new Value(describe()); });
}

}

KnobValue readKnob(BinaryReader& reader) {
	const Value document = readAs<Value>(reader);
	readAs<Value>(reader);
	return ObjectReader::fromStringRef<KnobValue>(document, IncludeVersion());
}
CrustaceanSnapshot readSnapshot(BinaryReader& reader) {
	CrustaceanSnapshot snapshot;
	const int32_t count = readAs<int32_t>(reader);
	for (int32_t index = 0; index < count; ++index) {
		const ConfigKey key = readAs<ConfigKey>(reader);
		snapshot[key] = readKnob(reader);
	}
	return snapshot;
}
Standalone<VectorRef<VersionedConfigMutationRef>> readMutations(BinaryReader& reader) {
	Standalone<VectorRef<VersionedConfigMutationRef>> mutations;
	const int32_t count = readAs<int32_t>(reader);
	for (int32_t index = 0; index < count; ++index) {
		const Version version = readAs<Version>(reader);
		mutations.emplace_back_deep(mutations.arena(), version, readMutation(reader));
	}
	return mutations;
}
CrustaceanChanges readChanges(BinaryReader& reader) {
	CrustaceanChanges changes{ readMutations(reader), {} };
	reader >> changes.annotations;
	return changes;
}

ConfigTransactionGetReply CrustaceanAnswerOf<ConfigTransactionGetReply>::from(BinaryReader& reader) {
	return ConfigTransactionGetReply(readAs<bool>(reader) ? Optional<KnobValue>(readKnob(reader))
	                                                      : Optional<KnobValue>());
}
ConfigFollowerGetChangesReply CrustaceanAnswerOf<ConfigFollowerGetChangesReply>::from(BinaryReader& reader) {
	const CrustaceanChanges changes = readChanges(reader);
	return ConfigFollowerGetChangesReply(changes.mutations, changes.annotations);
}
ConfigFollowerGetSnapshotAndChangesReply CrustaceanAnswerOf<ConfigFollowerGetSnapshotAndChangesReply>::from(
    BinaryReader& reader) {
	const Version version = readAs<Version>(reader);
	CrustaceanSnapshot snapshot = readSnapshot(reader);
	const CrustaceanChanges changes = readChanges(reader);
	return ConfigFollowerGetSnapshotAndChangesReply(version, std::move(snapshot), changes.mutations, changes.annotations);
}

CrustaceanConfigNode::CrustaceanConfigNode(const std::string& folder)
  : id(deterministicRandom()->randomUniqueID()), store(folder, id, "globalconf-"),
    logger(station.counters.traceCounters(
        "ConfigNodeMetrics", id, SERVER_KNOBS->WORKER_LOGGING_INTERVAL, "ConfigNode")),
    node(crustacean_node_open(&station, &store, toIdentity(id))) {}
CrustaceanConfigNode::~CrustaceanConfigNode() {
	crustacean_node_close(node);
}
Future<Void> CrustaceanConfigNode::serve(const ConfigBroadcastInterface& broadcasts,
                                         const ConfigTransactionInterface& transactions,
                                         const ConfigFollowerInterface& follows) {
	const auto broadcastDoors = doorsOf(broadcasts);
	const auto transactionDoors = doorsOf(transactions);
	const auto followDoors = doorsOf(follows);
	const auto compactionDoors = compactionsOf(follows);
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_node_serve(node,
		                             toDoors(broadcastDoors),
		                             toDoors(transactionDoors),
		                             toDoors(followDoors),
		                             toDoors(compactionDoors),
		                             completion);
	});
}
Future<Void> CrustaceanConfigNode::serve(const ConfigBroadcastInterface& broadcasts) {
	const auto doors = doorsOf(broadcasts);
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_node_serve_broadcasts(node, toDoors(doors), completion);
	});
}
Future<Void> CrustaceanConfigNode::serve(const ConfigTransactionInterface& transactions) {
	const auto doors = doorsOf(transactions);
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_node_serve_transactions(node, toDoors(doors), completion);
	});
}
Future<Void> CrustaceanConfigNode::serve(const ConfigFollowerInterface& follows) {
	const auto followDoors = doorsOf(follows);
	const auto compactionDoors = compactionsOf(follows);
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_node_serve_follower(node, toDoors(followDoors), toDoors(compactionDoors), completion);
	});
}

Key crustaceanMutationKey(Version version, uint32_t index) {
	return CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		       return crustacean_mutation_key(version, index, completion);
	       })
	    .get();
}
Version crustaceanMutationKeyVersion(KeyRef key) {
	return crustacean_mutation_key_version(toCrustacean(key));
}

CrustaceanLocalConfiguration::CrustaceanLocalConfiguration(
    const std::string& dataFolder,
    const std::string& configPath,
    const std::map<std::string, std::string>& manualKnobOverrides,
    IsTest isTest)
  : id(deterministicRandom()->randomUniqueID()), store(dataFolder, id, "localconf-"),
    workplace{ isTest ? testKnobs(g_network->isSimulated() ? IsSimulated::True : IsSimulated::False) : nullptr,
	           std::make_unique<CrustaceanReceipts>() },
    local(openLocal(&workplace, &store, id, configPath, manualKnobOverrides)),
    logger(workplace.receipts->counters.traceCounters("LocalConfigurationMetrics",
                                                      id,
                                                      SERVER_KNOBS->WORKER_LOGGING_INTERVAL,
                                                      "LocalConfigurationMetrics")) {}
CrustaceanLocalConfiguration::~CrustaceanLocalConfiguration() {
	crustacean_local_close(local);
}
Future<Void> CrustaceanLocalConfiguration::initialize() {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_local_load(local, completion); });
}
Future<Void> CrustaceanLocalConfiguration::consume(const ConfigBroadcastInterface& broadcaster) {
	const std::array doors{ door(broadcaster.snapshot), door(broadcaster.changes) };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_local_consume(local, toDoors(doors), completion);
	});
}
Future<Void> CrustaceanLocalConfiguration::addChanges(Standalone<VectorRef<VersionedConfigMutationRef>> changes,
                                                      Version mostRecent,
                                                      double restartDelay) {
	const Value update = toConfiguration(
	    static_cast<const VectorRef<VersionedConfigMutationRef>&>(changes), mostRecent, restartDelay);
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_local_update(local, toCrustacean(update), completion);
	});
}
Version CrustaceanLocalConfiguration::getLastSeenVersion() const {
	return crustacean_local_seen(local);
}
ConfigClassSet CrustaceanLocalConfiguration::configClassSet() const {
	const Value path = CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		                   return crustacean_local_path(local, completion);
	                   }).get();
	const auto classes = BinaryReader::fromStringRef<Standalone<VectorRef<KeyRef>>>(
	    path, AssumeVersion(defaultProtocolVersion));
	return ConfigClassSet(static_cast<const VectorRef<KeyRef>&>(classes));
}

void crustaceanTryConfiguration(const std::string& configPath,
                                const std::map<std::string, std::string>& manualKnobOverrides) {
	CrustaceanWorkplace workplace;
	crustacean_local_close(openLocal(&workplace, nullptr, UID(), configPath, manualKnobOverrides));
}
void crustaceanTryOverride(KeyRef knobName, const KnobValueRef& knob) {
	CrustaceanWorkplace workplace{ testKnobs(IsSimulated::False), nullptr };
	const Value document = ObjectWriter::toValue(knob, IncludeVersion());
	demand(crustacean_workplace_try(&workplace, nullptr, toCrustacean(knobName), toCrustacean(document)));
}

extern "C" {

CrustaceanOutcome crustacean_knob_open(CrustaceanKey document) {
	return described([&]() {
		return toConfiguration(
		    static_cast<const KnobValueRef&>(ObjectReader::fromStringRef<KnobValue>(toRef(document), IncludeVersion())));
	});
}
CrustaceanOutcome crustacean_mutation_open(CrustaceanKey document) {
	return described([&]() {
		return toConfiguration(static_cast<const ConfigMutationRef&>(
		    ObjectReader::fromStringRef<ConfigMutation>(toRef(document), IncludeVersion())));
	});
}
void crustacean_config_station_count(CrustaceanConfigStation* station, int32_t tally) {
	++station->tallies[tally];
}

void crustacean_workplace_count(CrustaceanWorkplace* workplace, int32_t receipt) {
	++workplace->receipts->tallies[receipt];
}
CrustaceanOutcome crustacean_workplace_parse(CrustaceanKey name, CrustaceanKey text) {
	return described([&]() {
		return toConfiguration(static_cast<const KnobValueRef&>(IKnobCollection::parseKnobValue(
		    toRef(name).toString(), toRef(text).toString(), IKnobCollection::Type::TEST)));
	});
}
int32_t crustacean_workplace_restarts(const CrustaceanWorkplace* workplace, CrustaceanKey name) {
	return workplace->knobs().isAtomic(toRef(name).toString());
}
CrustaceanOutcome crustacean_workplace_turn(const CrustaceanWorkplace* workplace,
                                            CrustaceanKey name,
                                            CrustaceanKey document) {
	return attempted([&]() {
		workplace->knobs().setKnob(toRef(name).toString(),
		                           ObjectReader::fromStringRef<KnobValue>(toRef(document), IncludeVersion()));
	});
}
void crustacean_workplace_reset(const CrustaceanWorkplace* workplace) {
	workplace->knobs().clearTestKnobs();
}
}
