#include "CrustaceanConfigTransaction.h"
#include "CrustaceanMessages.h"
#include "CrustaceanFlow.h"
#include "fdbclient/IKnobCollection.h"
#include "fdbclient/Knobs.h"
#include "fdbclient/MonitorLeader.h"
#include "fdbclient/SystemData.h"
#include "fdbrpc/LoadBalance.actor.h"
#include "fdbrpc/genericactors.actor.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

using ConfigTransactionInfo = ModelInterface<ConfigTransactionInterface>;

enum class CrustaceanConfigErrand : int32_t { Value, Classes, Knobs };

struct CrustaceanConfigPatience {
	double opening;
	double longestPause;
};

struct CrustaceanConfigClient {
	Database cx;
	std::vector<ConfigTransactionInterface> members;
};

struct CrustaceanConfigNodes {
	std::vector<ConfigTransactionInterface> members;
	CoordinatorsHash coordinators = 0;
	Future<Void> moved;
};

struct CrustaceanConfigReaders {
	std::vector<ConfigTransactionInterface> members;
	CoordinatorsHash coordinators;
	Reference<ConfigTransactionInfo> info;
};

struct CrustaceanRelocation {
	Database cx;
	Future<Void> leaderMonitor;
};

extern "C" {
CrustaceanConfiguring* crustacean_config_transaction_quorum(CrustaceanConfigClient*);
CrustaceanConfiguring* crustacean_config_transaction_single(CrustaceanConfigClient* dictionary,
                                                            CrustaceanConfigClient* node);
void crustacean_config_transaction_drop(CrustaceanConfiguring*);
uint64_t crustacean_config_transaction_read_version(const CrustaceanConfiguring*, CrustaceanCompletion);
int32_t crustacean_config_transaction_cached_version(const CrustaceanConfiguring*, int64_t* version);
uint64_t crustacean_config_transaction_value(const CrustaceanConfiguring*, CrustaceanKey, CrustaceanCompletion);
uint64_t crustacean_config_transaction_names(const CrustaceanConfiguring*,
                                             CrustaceanKey begin,
                                             CrustaceanKey end,
                                             CrustaceanCompletion);
CrustaceanOutcome crustacean_config_transaction_set(const CrustaceanConfiguring*, CrustaceanKey, CrustaceanKey);
CrustaceanOutcome crustacean_config_transaction_clear(const CrustaceanConfiguring*, CrustaceanKey);
uint64_t crustacean_config_transaction_commit(const CrustaceanConfiguring*, CrustaceanCompletion);
int64_t crustacean_config_transaction_committed(const CrustaceanConfiguring*);
int64_t crustacean_config_transaction_size(const CrustaceanConfiguring*);
uint64_t crustacean_config_transaction_recover(const CrustaceanConfiguring*,
                                               int32_t code,
                                               int32_t isInjected,
                                               CrustaceanCompletion);
void crustacean_config_transaction_reset(const CrustaceanConfiguring*);
void crustacean_config_transaction_start_over(const CrustaceanConfiguring*);
void crustacean_config_transaction_identify(const CrustaceanConfiguring*, CrustaceanCoordinationId);
uint64_t crustacean_relocation_watch(CrustaceanRelocation*, CrustaceanCompletion);
}

namespace {

template <class... Fields>
Value written(const Fields&... fields) {
	BinaryWriter writer(AssumeVersion(defaultProtocolVersion));
	(void)(writer << ... << fields);
	return writer.toValue();
}

template <class T>
void read(BinaryReader& reader, T& field) {
	reader >> field;
}
template <class... Fields>
void unpack(CrustaceanKey contents, Fields&... fields) {
	BinaryReader reader(toRef(contents), AssumeVersion(defaultProtocolVersion));
	(read(reader, fields), ...);
}

Value describe(const ConfigTransactionGetGenerationReply& reply) {
	return written(reply.generation);
}
Value describe(const ConfigTransactionGetReply& reply) {
	return reply.value.present() ? written(true, reply.value.get().toValue(), Value(reply.value.get().toString()))
	                             : written(false);
}
Value describeNames(const VectorRef<KeyRef>& names) {
	BinaryWriter writer(AssumeVersion(defaultProtocolVersion));
	writer << int32_t(names.size());
	for (const KeyRef& name : names) {
		writer << name;
	}
	return writer.toValue();
}
Value describe(const ConfigTransactionGetConfigClassesReply& reply) {
	return describeNames(reply.configClasses);
}
Value describe(const ConfigTransactionGetKnobsReply& reply) {
	return describeNames(reply.knobNames);
}

template <class T>
CrustaceanOperation* answered(const Future<T>& reply) {
	return toOperation(Future<Value>(map(reply, [](const T& answer) { return describe(answer); })));
}

template <class Request>
Future<REPLY_TYPE(Request)> askOnce(const RequestStream<Request>& stream,
                                    const Optional<Hostname>& hostname,
                                    WellKnownEndpoints token,
                                    const Request& request) {
	return hostname.present() ? retryGetReplyFromHostname(request, hostname.get(), token) : stream.getReply(request);
}
template <class Request>
Future<REPLY_TYPE(Request)> askUntilAnswered(const RequestStream<Request>& stream,
                                             const Optional<Hostname>& hostname,
                                             WellKnownEndpoints token,
                                             const Request& request) {
	return hostname.present() ? retryGetReplyFromHostname(request, hostname.get(), token)
	                          : retryBrokenPromise(stream, request);
}

ConfigTransactionCommitRequest toCommit(CoordinatorsHash coordinators, CrustaceanKey proposal) {
	BinaryReader reader(toRef(proposal), AssumeVersion(defaultProtocolVersion));
	ConfigTransactionCommitRequest request;
	request.coordinatorsHash = coordinators;
	int32_t count;
	reader >> request.generation >> count;
	for (int32_t index = 0; index < count; ++index) {
		Value document;
		reader >> document;
		request.mutations.push_back_deep(
		    request.arena, ObjectReader::fromStringRef<ConfigMutation>(document, IncludeVersion()));
	}
	Value description;
	reader >> request.annotation.timestamp >> description;
	request.annotation.description = ValueRef(request.arena, description);
	return request;
}

Standalone<StringRef>* toAmendment(Arena& arena, const ConfigMutationRef& mutation) {
	VectorRef<ConfigMutationRef> mutations;
	mutations.push_back(arena, mutation);
	return new Value(written(ObjectWriter::toValue(mutation, IncludeVersion()), int64_t(mutations.expectedSize())));
}

template <class Request>
Future<Void> connect(RequestStream<Request>* stream, const Optional<Hostname>& hostname, WellKnownEndpoints token) {
	return tryInitializeRequestStream(stream, hostname.get(), token);
}
Future<Void> connect(ConfigTransactionInterface& member, CrustaceanConfigErrand errand) {
	switch (errand) {
	case CrustaceanConfigErrand::Value:
		return connect(&member.get, member.hostname, WLTOKEN_CONFIGTXN_GET);
	case CrustaceanConfigErrand::Classes:
		return connect(&member.getClasses, member.hostname, WLTOKEN_CONFIGTXN_GETCLASSES);
	case CrustaceanConfigErrand::Knobs:
		return connect(&member.getKnobs, member.hostname, WLTOKEN_CONFIGTXN_GETKNOBS);
	}
	UNREACHABLE();
}

std::vector<ConfigTransactionInterface> toMembers(const ClusterConnectionString& connection) {
	std::vector<ConfigTransactionInterface> members;
	members.reserve(connection.hostnames.size() + connection.coords.size());
	for (const Hostname& hostname : connection.hostnames) {
		members.emplace_back(hostname);
	}
	for (const NetworkAddress& address : connection.coords) {
		members.emplace_back(address);
	}
	return members;
}

ConfigTransactionInterface firstOf(const Database& cx) {
	ConfigTransactionInterface first;
	const ClusterConnectionString& connection = cx->getConnectionRecord()->getConnectionString();
	first = connection.coords.size()
	            ? ConfigTransactionInterface(*std::min_element(connection.coords.begin(), connection.coords.end()))
	            : ConfigTransactionInterface(connection.hostnames[0]);
	return first;
}

Future<Void> watchRelocation(const Database& cx) {
	auto relocation = new CrustaceanRelocation{
		cx, monitorLeader<ClusterInterface>(cx->getConnectionRecord(), cx->statusClusterInterface)
	};
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_relocation_watch(relocation, completion); });
}

CrustaceanConfiguring* toQuorum(CrustaceanConfigClient client) {
	return crustacean_config_transaction_quorum(new CrustaceanConfigClient(std::move(client)));
}
CrustaceanConfiguring* toSingle(const ConfigTransactionInterface& node) {
	return crustacean_config_transaction_single(new CrustaceanConfigClient(),
	                                            new CrustaceanConfigClient{ Database(), { node } });
}

}

PaxosConfigTransactionImpl::PaxosConfigTransactionImpl(const Database& cx)
  : CrustaceanConfigTransaction(cx, toQuorum({ cx, {} })) {}
PaxosConfigTransactionImpl::PaxosConfigTransactionImpl(const std::vector<ConfigTransactionInterface>& members)
  : CrustaceanConfigTransaction(Database(), toQuorum({ Database(), members })) {}
SimpleConfigTransactionImpl::SimpleConfigTransactionImpl(const Database& cx)
  : CrustaceanConfigTransaction(cx, toSingle(firstOf(cx))) {}
SimpleConfigTransactionImpl::SimpleConfigTransactionImpl(const ConfigTransactionInterface& node)
  : CrustaceanConfigTransaction(Database(), toSingle(node)) {}

CrustaceanConfigTransaction::~CrustaceanConfigTransaction() {
	crustacean_config_transaction_drop(transaction);
}
Future<Version> CrustaceanConfigTransaction::getReadVersion() {
	return CrustaceanActor<Version>::run([&](CrustaceanCompletion completion) {
		return crustacean_config_transaction_read_version(transaction, completion);
	});
}
Optional<Version> CrustaceanConfigTransaction::getCachedReadVersion() const {
	Version version;
	return crustacean_config_transaction_cached_version(transaction, &version) ? Optional<Version>(version)
	                                                                          : Optional<Version>();
}
Future<Optional<Value>> CrustaceanConfigTransaction::get(KeyRef key) {
	const Future<Value> found = CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		return crustacean_config_transaction_value(transaction, toCrustacean(key), completion);
	});
	return map(found, [](const Value& contents) {
		return BinaryReader::fromStringRef<Optional<Value>>(contents, AssumeVersion(defaultProtocolVersion));
	});
}
Future<RangeResult> CrustaceanConfigTransaction::getRange(KeyRangeRef keys) {
	const Future<Value> found = CrustaceanActor<Value>::run([&](CrustaceanCompletion completion) {
		return crustacean_config_transaction_names(
		    transaction, toCrustacean(keys.begin), toCrustacean(keys.end), completion);
	});
	return map(found, [](const Value& contents) {
		const auto names = BinaryReader::fromStringRef<std::vector<Key>>(contents, AssumeVersion(defaultProtocolVersion));
		RangeResult result;
		for (const Key& name : names) {
			result.push_back_deep(result.arena(), KeyValueRef(name, ""_sr));
		}
		return result;
	});
}
void CrustaceanConfigTransaction::set(KeyRef key, ValueRef value) {
	demand(crustacean_config_transaction_set(transaction, toCrustacean(key), toCrustacean(value)));
}
void CrustaceanConfigTransaction::clear(KeyRef key) {
	demand(crustacean_config_transaction_clear(transaction, toCrustacean(key)));
}
Future<Void> CrustaceanConfigTransaction::commit() {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_config_transaction_commit(transaction, completion);
	});
}
Version CrustaceanConfigTransaction::getCommittedVersion() const {
	return crustacean_config_transaction_committed(transaction);
}
int64_t CrustaceanConfigTransaction::getApproximateSize() const {
	return crustacean_config_transaction_size(transaction);
}
Future<Void> CrustaceanConfigTransaction::onError(const Error& error) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_config_transaction_recover(transaction, error.code(), error.isInjectedFault(), completion);
	});
}
void CrustaceanConfigTransaction::reset() {
	crustacean_config_transaction_reset(transaction);
}
void CrustaceanConfigTransaction::fullReset() {
	crustacean_config_transaction_start_over(transaction);
}
void CrustaceanConfigTransaction::debugTransaction(UID id) {
	crustacean_config_transaction_identify(transaction, toIdentity(id));
}
void CrustaceanConfigTransaction::checkDeferredError(const Error& deferredError) const {
	if (deferredError.code() != invalid_error_code) {
		throw deferredError;
	}
	if (cx.getPtr()) {
		cx->checkDeferredError();
	}
}

extern "C" {

void crustacean_config_client_drop(CrustaceanConfigClient* client) {
	delete client;
}
CrustaceanConfigNodes* crustacean_config_client_nodes(CrustaceanConfigClient* client) {
	const Database& cx = client->cx;
	if (!cx.getPtr()) {
		return new CrustaceanConfigNodes{ client->members };
	}
	const ClusterConnectionString& connection = cx->getConnectionRecord()->getConnectionString();
	auto nodes =
	    new CrustaceanConfigNodes{ toMembers(connection), std::hash<std::string>()(connection.toString()) };
	if (!cx->statusLeaderMon.isValid() || cx->statusLeaderMon.isReady()) {
		cx->statusClusterInterface = makeReference<AsyncVar<Optional<ClusterInterface>>>();
		cx->statusLeaderMon = watchRelocation(cx);
	}
	nodes->moved = cx->statusLeaderMon;
	return nodes;
}
CrustaceanOperation* crustacean_config_client_open(CrustaceanConfigClient* client) {
	const ConfigTransactionInterface& node = client->members[0];
	return answered(askUntilAnswered(node.getGeneration,
	                                 node.hostname,
	                                 WLTOKEN_CONFIGTXN_GETGENERATION,
	                                 ConfigTransactionGetGenerationRequest{ 0, Optional<Version>() }));
}
CrustaceanOperation* crustacean_config_client_value(CrustaceanConfigClient* client, CrustaceanKey lookup) {
	const ConfigTransactionInterface& node = client->members[0];
	ConfigTransactionGetRequest request;
	unpack(lookup, request.generation, request.key);
	return answered(askUntilAnswered(node.get, node.hostname, WLTOKEN_CONFIGTXN_GET, request));
}
CrustaceanOperation* crustacean_config_client_classes(CrustaceanConfigClient* client, CrustaceanKey generation) {
	const ConfigTransactionInterface& node = client->members[0];
	ConfigTransactionGetConfigClassesRequest request;
	unpack(generation, request.generation);
	return answered(askUntilAnswered(node.getClasses, node.hostname, WLTOKEN_CONFIGTXN_GETCLASSES, request));
}
CrustaceanOperation* crustacean_config_client_knobs(CrustaceanConfigClient* client, CrustaceanKey listing) {
	const ConfigTransactionInterface& node = client->members[0];
	ConfigTransactionGetKnobsRequest request;
	unpack(listing, request.generation, request.configClass);
	return answered(askUntilAnswered(node.getKnobs, node.hostname, WLTOKEN_CONFIGTXN_GETKNOBS, request));
}
CrustaceanOperation* crustacean_config_client_commit(CrustaceanConfigClient* client, CrustaceanKey proposal) {
	const ConfigTransactionInterface& node = client->members[0];
	return toOperation(askUntilAnswered(node.commit, node.hostname, WLTOKEN_CONFIGTXN_COMMIT, toCommit(0, proposal)));
}

CrustaceanConfigPatience crustacean_config_patience() {
	return { CLIENT_KNOBS->GET_GENERATION_QUORUM_TIMEOUT, CLIENT_KNOBS->TIMEOUT_RETRY_UPPER_BOUND };
}
CrustaceanOutcome crustacean_config_key(CrustaceanKey name) {
	return attempted([&] {
		const ConfigKey key = ConfigKey::decodeKey(toRef(name));
		return new Value(written(static_cast<const ConfigKeyRef&>(key)));
	});
}
CrustaceanOutcome crustacean_config_setting(CrustaceanKey name, CrustaceanKey value) {
	return attempted([&] {
		Arena arena;
		return toAmendment(arena, IKnobCollection::createSetMutation(arena, toRef(name), toRef(value)));
	});
}
CrustaceanOutcome crustacean_config_clearing(CrustaceanKey name) {
	return attempted([&] {
		Arena arena;
		return toAmendment(arena, IKnobCollection::createClearMutation(arena, toRef(name)));
	});
}

void crustacean_config_nodes_drop(CrustaceanConfigNodes* nodes) {
	delete nodes;
}
size_t crustacean_config_nodes_count(const CrustaceanConfigNodes* nodes) {
	return nodes->members.size();
}
int32_t crustacean_config_nodes_have_moved(const CrustaceanConfigNodes* nodes) {
	return nodes->moved.isValid() && nodes->moved.isReady();
}
CrustaceanOperation* crustacean_config_nodes_open(const CrustaceanConfigNodes* nodes, size_t index, CrustaceanKey seen) {
	const ConfigTransactionInterface& node = nodes->members[index];
	ConfigTransactionGetGenerationRequest request;
	request.coordinatorsHash = nodes->coordinators;
	unpack(seen, request.lastSeenLiveVersion);
	return answered(
	    timeoutError(askOnce(node.getGeneration, node.hostname, WLTOKEN_CONFIGTXN_GETGENERATION, request),
	                 CLIENT_KNOBS->GET_GENERATION_QUORUM_TIMEOUT));
}
CrustaceanOperation* crustacean_config_nodes_commit(const CrustaceanConfigNodes* nodes,
                                                    size_t index,
                                                    CrustaceanKey proposal) {
	const ConfigTransactionInterface& node = nodes->members[index];
	return toOperation(timeoutError(
	    askOnce(node.commit, node.hostname, WLTOKEN_CONFIGTXN_COMMIT, toCommit(nodes->coordinators, proposal)),
	    CLIENT_KNOBS->COMMIT_QUORUM_TIMEOUT));
}
CrustaceanConfigReaders* crustacean_config_nodes_select(const CrustaceanConfigNodes* nodes, CrustaceanMembers selected) {
	auto readers = new CrustaceanConfigReaders{ {}, nodes->coordinators, {} };
	for (size_t index = 0; index < selected.count; ++index) {
		readers->members.push_back(nodes->members[selected.first[index]]);
	}
	return readers;
}

void crustacean_config_readers_drop(CrustaceanConfigReaders* readers) {
	delete readers;
}
CrustaceanOperation* crustacean_config_readers_connect(CrustaceanConfigReaders* readers,
                                                       CrustaceanConfigErrand errand) {
	std::vector<Future<Void>> connections;
	for (ConfigTransactionInterface& member : readers->members) {
		if (member.hostname.present()) {
			connections.push_back(connect(member, errand));
		}
	}
	return toOperation(waitForAll(connections));
}
void crustacean_config_readers_assemble(CrustaceanConfigReaders* readers) {
	readers->info = makeReference<ConfigTransactionInfo>(readers->members);
}
CrustaceanOperation* crustacean_config_readers_value(const CrustaceanConfigReaders* readers, CrustaceanKey lookup) {
	ConfigTransactionGetRequest request;
	request.coordinatorsHash = readers->coordinators;
	unpack(lookup, request.generation, request.key);
	return answered(timeoutError(basicLoadBalance(readers->info, &ConfigTransactionInterface::get, request),
	                             CLIENT_KNOBS->GET_KNOB_TIMEOUT));
}
CrustaceanOperation* crustacean_config_readers_classes(const CrustaceanConfigReaders* readers,
                                                       CrustaceanKey generation) {
	ConfigTransactionGetConfigClassesRequest request;
	request.coordinatorsHash = readers->coordinators;
	unpack(generation, request.generation);
	return answered(basicLoadBalance(readers->info, &ConfigTransactionInterface::getClasses, request));
}
CrustaceanOperation* crustacean_config_readers_knobs(const CrustaceanConfigReaders* readers, CrustaceanKey listing) {
	ConfigTransactionGetKnobsRequest request;
	request.coordinatorsHash = readers->coordinators;
	unpack(listing, request.generation, request.configClass);
	return answered(basicLoadBalance(readers->info, &ConfigTransactionInterface::getKnobs, request));
}

void crustacean_relocation_drop(CrustaceanRelocation* relocation) {
	delete relocation;
}
Value* crustacean_relocation_connection(const CrustaceanRelocation* relocation) {
	return new Value(relocation->cx->getConnectionRecord()->getConnectionString().toString());
}
CrustaceanOperation* crustacean_relocation_leader_changed(const CrustaceanRelocation* relocation) {
	return toOperation(relocation->cx->statusClusterInterface->onChange());
}
}
