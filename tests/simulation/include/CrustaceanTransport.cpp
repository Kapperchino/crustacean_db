#include "CrustaceanTransport.h"
#include "CrustaceanAuthorization.h"
#include "flow/IAsyncFile.h"
#include "CrustaceanFailure.h"
#include "fdbrpc/TokenCache.h"
#include "fdbrpc/fdbrpc.h"
#include "fdbrpc/simulator.h"
#include "flow/IConnection.h"
#include "flow/Net2Packet.h"
#include "flow/Platform.h"
#include <fstream>

struct CrustaceanToken {
	uint64_t part[2];
};
struct CrustaceanLink {
	Reference<IConnection> connection;
};
struct CrustaceanListening {
	Reference<IListener> listener;
};
struct CrustaceanNetworkBlock {
	Arena arena;
	uint8_t* start;
};
struct CrustaceanNetworkDeparture {
	Future<Void> departed;
};
struct CrustaceanNetworkRules {
	double shortestCoalescing, longestCoalescing;
	double monitorInterval, monitorTimeout, idleTimeout, incomingIdleFactor, unreferencedDelay;
	double rejectionDelay, connectionIdTimeout, cleanupDelay;
	double firstReconnection, longestReconnection, reconnectionGrowth, reconnectionReset;
	double alwaysAcceptDelay, incompatibleDelay, pingLoggingInterval;
	double serverRequestInterval, failureDetectionDelay;
	double crowdingResetDelay, crowdingTimeout, unavailableTimeout, historyInterval;
	double shortestNotice, partingMemory;
	int64_t acceptBatch, largestPacket, warnedPacket, largestSend, smallestBuffer, smallestRoom, mostPartings;
	int32_t marksUnstable, logsHistory;
};
struct CrustaceanPeerStanding {
	bool compatible, connected, idle;
	double connectedAt, reconnectionDelay;
	int32_t references;
	int64_t received, sent;
	double dataSentAt;
	int32_t outstanding;
};
struct CrustaceanLogged {
	double at;
	int64_t received, sent;
	int32_t timeouts;
};
struct CrustaceanAttempts {
	int32_t outgoing, incoming, failed;
};
struct CrustaceanPeerParts {
	const CrustaceanPeerStanding* standing;
	const CrustaceanLogged* logged;
	const CrustaceanAttempts* attempts;
};
struct CrustaceanLatencySummary {
	double shortest, longest, mean, median, ninetieth;
	uint64_t population;
};
struct CrustaceanPacketLetter {
	const CrustaceanNetworkBlock* block;
	size_t begin, end;
	CrustaceanReignContact sender;
	int32_t trusted;
	uint64_t protocol;
	const CrustaceanNetworkDeparture* departure;
};
struct CrustaceanEndpointStream {
	NetworkMessageReceiver* receiver;
	int32_t priority;
};
struct CrustaceanStranger {
	CrustaceanAddress address;
	uint64_t connection;
	double since;
};
struct CrustaceanSent {
	Peer* peer;
	ReliablePacket* promise;
};

enum class CrustaceanSendingManner : int32_t { Reliable, Connecting, Connected };
enum class CrustaceanService : int32_t { Served, Private, Incompatible };
enum class CrustaceanLatency : int32_t { Ping, Connect };
enum class CrustaceanPacketCounter : int32_t {
	BytesSent,
	PacketsReceived,
	PacketsGenerated,
	Established,
	ClosedWithError,
	ClosedWithoutError
};

inline uint64_t encode(const Reference<IConnection>& connection) {
	return connection ? reinterpret_cast<uint64_t>(new CrustaceanLink{ connection }) : 0;
}

extern "C" {
CrustaceanNetwork* crustacean_network_open(TransportData*, const CrustaceanNetworkRules*, uint64_t id, size_t reserved);
void crustacean_network_close(CrustaceanNetwork*);
uint64_t crustacean_network_listen(const CrustaceanNetwork*, CrustaceanAddress, CrustaceanCompletion);
void crustacean_network_reserve(const CrustaceanNetwork*, CrustaceanToken token, CrustaceanEndpointStream);
CrustaceanToken crustacean_network_insert(const CrustaceanNetwork*, CrustaceanToken token, CrustaceanEndpointStream);
void crustacean_network_insert_adjacent(const CrustaceanNetwork*,
                                        CrustaceanItems<CrustaceanEndpointStream>,
                                        CrustaceanCollector<CrustaceanToken>);
void crustacean_network_remove(const CrustaceanNetwork*, CrustaceanToken token, NetworkMessageReceiver*);
void crustacean_network_refer(const CrustaceanNetwork*, CrustaceanAddress);
void crustacean_network_release(const CrustaceanNetwork*, CrustaceanAddress, CrustaceanToken token);
void crustacean_network_reset(const CrustaceanNetwork*, CrustaceanAddress);
CrustaceanSent crustacean_network_send(const CrustaceanNetwork*,
                                       const ISerializeSource*,
                                       CrustaceanToken token,
                                       CrustaceanReignContact,
                                       CrustaceanSendingManner);
void crustacean_network_hand_over_strangers(const CrustaceanNetwork*, CrustaceanCollector<CrustaceanStranger>);
uint64_t crustacean_network_stranger_noticed(const CrustaceanNetwork*, CrustaceanCompletion);
int32_t crustacean_network_has_incompatible(const CrustaceanNetwork*);
}

namespace {

const uint64_t streamFlag = 1;

NetworkAddressList deliveryAddress;
bool deliveryTrusted = false;
Future<Void> deliveryDeparture;

CrustaceanToken fromUid(const UID& id) {
	return { { id.first(), id.second() } };
}
UID intoUid(const CrustaceanToken& id) {
	return UID(id.part[0], id.part[1]);
}

struct MissingEndpointReceiver final : NetworkMessageReceiver {
	void receive(ArenaObjectReader& reader) override {
		UID token;
		reader.deserialize(token);
		IFailureMonitor::failureMonitor().endpointNotFound(FlowTransport::transport().loadedEndpoint(token));
	}
	bool isPublic() const override { return true; }
};

struct ForbiddenEndpointReceiver final : NetworkMessageReceiver {
	void receive(ArenaObjectReader& reader) override {
		UID token;
		reader.deserialize(token);
		IFailureMonitor::failureMonitor().unauthorizedEndpoint(FlowTransport::transport().loadedEndpoint(token));
	}
	bool isPublic() const override { return true; }
};

} // namespace

struct CrustaceanPingRequest {
	constexpr static FileIdentifier file_identifier = 4707015;
	ReplyPromise<Void> reply{ PeerCompatibilityPolicy{ RequirePeer::AtLeast,
		                                               ProtocolVersion::withStableInterfaces() } };
	template <class Ar>
	void serialize(Ar& ar) {
		serializer(ar, reply);
	}
};

namespace {

struct PingRequestReceiver final : NetworkMessageReceiver {
	void receive(ArenaObjectReader& reader) override {
		CrustaceanPingRequest request;
		reader.deserialize(request);
		request.reply.send(Void());
	}
	PeerCompatibilityPolicy peerCompatibilityPolicy() const override {
		return PeerCompatibilityPolicy{ RequirePeer::AtLeast, ProtocolVersion::withStableInterfaces() };
	}
	bool isPublic() const override { return true; }
};

struct ConnectionLogWriter final : IThreadPoolReceiver {
	const std::string folder;
	std::string name;
	std::fstream file;

	explicit ConnectionLogWriter(const std::string& folder) : folder(folder) {}

	struct Append final : TypedAction<ConnectionLogWriter, Append> {
		std::string lines;
		explicit Append(std::string lines) : lines(std::move(lines)) {}
		double getTimeEstimate() const override { return 2; }
	};

	std::string freshName() const { return folder + "fdb-connection-log-" + std::to_string(now()) + ".csv"; }
	void init() override { name = freshName(); }

	void open() {
		if (!file.is_open()) {
			TraceEvent("OpenConnectionLog").detail("FileName", name);
			file = std::fstream(name, std::ios::in | std::ios::out | std::ios::app);
		}
		if (!file.is_open()) {
			TraceEvent(SevError, "ErrorOpenConnectionLog").detail("FileName", name);
			throw io_error();
		}
	}
	void action(Append& append) {
		open();
		if (file.tellg() > 100 * 1024 * 1024) {
			file.close();
			name = freshName();
			TraceEvent("RollConnectionLog").detail("FileName", name);
			open();
		}
		file << append.lines;
		file.flush();
	}
};

CrustaceanNetworkRules networkRules() {
	return { FLOW_KNOBS->MIN_COALESCE_DELAY,
		     FLOW_KNOBS->MAX_COALESCE_DELAY,
		     FLOW_KNOBS->CONNECTION_MONITOR_LOOP_TIME,
		     FLOW_KNOBS->CONNECTION_MONITOR_TIMEOUT,
		     FLOW_KNOBS->CONNECTION_MONITOR_IDLE_TIMEOUT,
		     FLOW_KNOBS->CONNECTION_MONITOR_INCOMING_IDLE_MULTIPLIER,
		     FLOW_KNOBS->CONNECTION_MONITOR_UNREFERENCED_CLOSE_DELAY,
		     FLOW_KNOBS->CONNECTION_REJECTED_MESSAGE_DELAY,
		     FLOW_KNOBS->CONNECTION_ID_TIMEOUT,
		     FLOW_KNOBS->CONNECTION_CLEANUP_DELAY,
		     FLOW_KNOBS->INITIAL_RECONNECTION_TIME,
		     FLOW_KNOBS->MAX_RECONNECTION_TIME,
		     FLOW_KNOBS->RECONNECTION_TIME_GROWTH_RATE,
		     FLOW_KNOBS->RECONNECTION_RESET_TIME,
		     FLOW_KNOBS->ALWAYS_ACCEPT_DELAY,
		     FLOW_KNOBS->INCOMPATIBLE_PEER_DELAY_BEFORE_LOGGING,
		     FLOW_KNOBS->PING_LOGGING_INTERVAL,
		     FLOW_KNOBS->SERVER_REQUEST_INTERVAL,
		     double(FLOW_KNOBS->FAILURE_DETECTION_DELAY),
		     FLOW_KNOBS->TOO_MANY_CONNECTIONS_CLOSED_RESET_DELAY,
		     double(FLOW_KNOBS->TOO_MANY_CONNECTIONS_CLOSED_TIMEOUT),
		     double(FLOW_KNOBS->PEER_UNAVAILABLE_FOR_LONG_TIME_TIMEOUT),
		     double(FLOW_KNOBS->LOG_CONNECTION_INTERVAL_SECS),
		     std::min(FLOW_KNOBS->CLIENT_REQUEST_INTERVAL, FLOW_KNOBS->SERVER_REQUEST_INTERVAL),
		     double(FLOW_KNOBS->HEALTH_MONITOR_CLIENT_REQUEST_INTERVAL_SECS),
		     FLOW_KNOBS->ACCEPT_BATCH_SIZE,
		     FLOW_KNOBS->PACKET_LIMIT,
		     FLOW_KNOBS->PACKET_WARNING,
		     FLOW_KNOBS->MAX_PACKET_SEND_BYTES,
		     FLOW_KNOBS->MIN_PACKET_BUFFER_BYTES,
		     FLOW_KNOBS->MIN_PACKET_BUFFER_FREE_BYTES,
		     FLOW_KNOBS->HEALTH_MONITOR_CONNECTION_MAX_CLOSED,
		     FLOW_KNOBS->HEALTH_MONITOR_MARK_FAILED_UNSTABLE_CONNECTIONS,
		     FLOW_KNOBS->LOG_CONNECTION_ATTEMPTS_ENABLED };
}

template <class Receiver>
void announce(TransportData* self, int token, TaskPriority priority) {
	self->receivers.push_back(std::make_unique<Receiver>());
	crustacean_network_reserve(self->network,
	                           fromUid(Endpoint::wellKnownToken(token)),
	                           { self->receivers.back().get(), int32_t(priority) });
}

DDSketch<double>& latencies(Peer* peer, CrustaceanLatency latency) {
	return latency == CrustaceanLatency::Ping ? peer->pingLatencies : peer->connectLatencies;
}

Int64MetricHandle& counterOf(TransportData* self, CrustaceanPacketCounter counter) {
	switch (counter) {
	case CrustaceanPacketCounter::BytesSent:
		return self->bytesSent;
	case CrustaceanPacketCounter::PacketsReceived:
		return self->packetsReceived;
	case CrustaceanPacketCounter::PacketsGenerated:
		return self->packetsGenerated;
	case CrustaceanPacketCounter::Established:
		return self->established;
	case CrustaceanPacketCounter::ClosedWithError:
		return self->closedWithError;
	case CrustaceanPacketCounter::ClosedWithoutError:
		return self->closedWithoutError;
	}
	UNREACHABLE();
}

} // namespace

struct CrustaceanPacketDraft {
	Peer* peer;
	PacketBuffer *first, *last;
	int offset;
	ReliablePacket* reliable;
	SplitBuffer header;
	size_t length;
};

extern "C" {

void crustacean_link_drop(CrustaceanLink* link) {
	delete link;
}
CrustaceanToken crustacean_link_id(CrustaceanLink* link) {
	return fromUid(link->connection->getDebugID());
}
CrustaceanAddress crustacean_link_far_end(CrustaceanLink* link) {
	return toCrustacean(link->connection->getPeerAddress());
}
int32_t crustacean_link_trusted(CrustaceanLink* link) {
	return link->connection->hasTrustedPeer();
}
CrustaceanOperation* crustacean_link_accept(CrustaceanLink* link) {
	return toOperation(guarded([&] { return link->connection->acceptHandshake(); }));
}
CrustaceanOperation* crustacean_link_connect(CrustaceanLink* link) {
	return toOperation(guarded([&] { return link->connection->connectHandshake(); }));
}
CrustaceanOperation* crustacean_link_readable(CrustaceanLink* link) {
	return toOperation(guarded([&] { return link->connection->onReadable(); }));
}
CrustaceanOperation* crustacean_link_writable(CrustaceanLink* link) {
	return toOperation(guarded([&] { return link->connection->onWritable(); }));
}
CrustaceanOutcome crustacean_link_read(CrustaceanLink* link, uint8_t* begin, uint8_t* end) {
	return attempted([&] { return link->connection->read(begin, end); });
}
int32_t crustacean_link_corruptible(CrustaceanLink* link) {
	return g_network->isSimulated() && !link->connection->isStableConnection() &&
	       g_network->now() - g_simulator->lastConnectionFailure > g_simulator->connectionFailuresDisableDuration;
}
void crustacean_link_note_corruption() {
	g_simulator->lastConnectionFailure = g_network->now();
}
void crustacean_link_close(CrustaceanLink* link) {
	link->connection->close();
}

void crustacean_listening_drop(CrustaceanListening* listening) {
	delete listening;
}
CrustaceanAddress crustacean_listening_address(CrustaceanListening* listening) {
	return toCrustacean(listening->listener->getListenAddress());
}
CrustaceanOperation* crustacean_listening_accept(CrustaceanListening* listening) {
	return toOperation(guarded([&] { return listening->listener->accept(); }));
}

CrustaceanNetworkBlock* crustacean_block_open(size_t length, uint8_t** start) {
	auto block = new CrustaceanNetworkBlock;
	block->start = length ? new (block->arena) uint8_t[length] : nullptr;
	*start = block->start;
	return block;
}
void crustacean_block_drop(CrustaceanNetworkBlock* block) {
	delete block;
}

void crustacean_departure_drop(CrustaceanNetworkDeparture* departure) {
	delete departure;
}

CrustaceanPeerParts crustacean_peer_parts(Peer* peer) {
	const CrustaceanPeerParts parts{ reinterpret_cast<const CrustaceanPeerStanding*>(&peer->compatible),
		                             reinterpret_cast<const CrustaceanLogged*>(&peer->lastLoggedTime),
		                             reinterpret_cast<const CrustaceanAttempts*>(&peer->connectOutgoingCount) };
	ASSERT((void*)&parts.standing->connected == &peer->connected);
	ASSERT((void*)&parts.standing->idle == &peer->outgoingConnectionIdle);
	ASSERT((void*)&parts.standing->connectedAt == &peer->lastConnectTime);
	ASSERT((void*)&parts.standing->reconnectionDelay == &peer->reconnectionDelay);
	ASSERT((void*)&parts.standing->references == &peer->peerReferences);
	ASSERT((void*)&parts.standing->received == &peer->bytesReceived);
	ASSERT((void*)&parts.standing->sent == &peer->bytesSent);
	ASSERT((void*)&parts.standing->dataSentAt == &peer->lastDataPacketSentTime);
	ASSERT((void*)&parts.standing->outstanding == &peer->outstandingReplies);
	ASSERT((void*)&parts.logged->received == &peer->lastLoggedBytesReceived);
	ASSERT((void*)&parts.logged->sent == &peer->lastLoggedBytesSent);
	ASSERT((void*)&parts.logged->timeouts == &peer->timeoutCount);
	ASSERT((void*)&parts.attempts->incoming == &peer->connectIncomingCount);
	ASSERT((void*)&parts.attempts->failed == &peer->connectFailedCount);
	return parts;
}
void crustacean_peer_retain(Peer* peer) {
	peer->addref();
}
void crustacean_peer_release(Peer* peer) {
	peer->delref();
}
void crustacean_peer_note_latency(Peer* peer, CrustaceanLatency latency, double seconds) {
	latencies(peer, latency).addSample(seconds);
}
CrustaceanLatencySummary crustacean_peer_latencies(Peer* peer, CrustaceanLatency latency) {
	DDSketch<double>& sketch = latencies(peer, latency);
	return { sketch.min(),
		     sketch.max(),
		     sketch.mean(),
		     sketch.median(),
		     sketch.percentile(0.90),
		     sketch.getPopulationSize() };
}
void crustacean_peer_clear_latencies(Peer* peer) {
	peer->pingLatencies.clear();
	peer->connectLatencies.clear();
}
int32_t crustacean_peer_has_unsent(Peer* peer) {
	return !peer->unsent.empty();
}
int32_t crustacean_peer_has_reliable(Peer* peer) {
	return !peer->reliable.empty();
}
CrustaceanOutcome crustacean_peer_write(Peer* peer, CrustaceanLink* link, int32_t limit) {
	return attempted([&] { return link->connection->write(peer->unsent.getUnsent(), limit); });
}
void crustacean_peer_forget_sent(Peer* peer, int32_t bytes) {
	peer->unsent.sent(bytes);
}
void crustacean_peer_prepend(Peer* peer, CrustaceanKey introduction) {
	PacketBuffer* first = PacketBuffer::create();
	PacketWriter writer(first, nullptr, Unversioned());
	writer.serializeBytes(toRef(introduction));
	PacketBuffer* last = writer.finish();
	peer->unsent.prependWriteBuffer(first, last);
}
void crustacean_peer_discard_unreliable(Peer* peer) {
	peer->discardUnreliablePackets();
}
void crustacean_peer_learn_protocol(Peer* peer, const uint64_t* protocol) {
	peer->protocolVersion->set(protocol ? Optional<ProtocolVersion>(ProtocolVersion(*protocol))
	                                    : Optional<ProtocolVersion>());
}
CrustaceanNetworkDeparture* crustacean_peer_departure(Peer* peer) {
	return new CrustaceanNetworkDeparture{ peer->disconnect.getFuture() };
}
void crustacean_peer_depart(Peer* peer) {
	Promise<Void> disconnect = peer->disconnect;
	peer->disconnect = Promise<Void>();
	disconnect.send(Void());
}

CrustaceanOutcome crustacean_draft_open(Peer* peer,
                                        const ISerializeSource* message,
                                        const CrustaceanToken* content,
                                        CrustaceanToken token,
                                        int32_t header,
                                        int32_t reliable) {
	return attempted([&] {
		auto draft = new CrustaceanPacketDraft;
		draft->peer = peer;
		draft->first = peer->unsent.getWriteBuffer();
		draft->offset = draft->first->bytes_written + header;
		draft->reliable = reliable ? new ReliablePacket : nullptr;
		PacketWriter writer(draft->first, draft->reliable, AssumeVersion(g_network->protocolVersion()));
		writer.writeAhead(header, &draft->header);
		writer << intoUid(token);
		if (message) {
			message->serializePacketWriter(writer);
		} else {
			SerializeSource<UID>(intoUid(*content)).serializePacketWriter(writer);
		}
		draft->last = writer.finish();
		draft->length = writer.size() - header;
		return draft;
	});
}
size_t crustacean_draft_length(CrustaceanPacketDraft* draft) {
	return draft->length;
}
void crustacean_draft_visit(CrustaceanPacketDraft* draft, CrustaceanCollector<CrustaceanKey> visit) {
	PacketBuffer* buffer = draft->first;
	int offset = draft->offset;
	if (offset >= buffer->bytes_written) {
		offset -= buffer->bytes_written;
		buffer = buffer->nextPacketBuffer();
	}
	for (int left = draft->length; left > 0;) {
		const int length = std::min(left, buffer->bytes_written - offset);
		visit(toCrustacean(StringRef(buffer->data() + offset, length)));
		left -= length;
		buffer = buffer->nextPacketBuffer();
		offset = 0;
	}
}
ReliablePacket* crustacean_draft_seal(CrustaceanPacketDraft* draft, CrustaceanKey header) {
	const std::unique_ptr<CrustaceanPacketDraft> sealed(draft);
	sealed->header.write(header.first, header.count);
	sealed->peer->unsent.setWriteBuffer(sealed->last);
	if (sealed->reliable) {
		sealed->peer->reliable.insert(sealed->reliable);
	}
	return sealed->reliable;
}

void crustacean_ping_drop(CrustaceanPingRequest* ping) {
	delete ping;
}
CrustaceanOperation* crustacean_ping_answer(CrustaceanPingRequest* ping) {
	return toOperation(ping->reply.getFuture());
}

int32_t crustacean_transport_is_client() {
	return FlowTransport::isClient();
}
uint64_t crustacean_transport_protocol() {
	return g_network->protocolVersion().versionWithFlags();
}
CrustaceanReignContact crustacean_transport_contact(TransportData* self) {
	return toCrustacean(self->addresses);
}
void crustacean_transport_set_contact(TransportData* self, CrustaceanReignContact contact) {
	self->setAddresses(crustaceanWorkerAddresses(contact));
}
void crustacean_transport_trace_as(CrustaceanAddress address) {
	setTraceLocalAddress(crustaceanWorkerAddress(address));
}
uint32_t crustacean_transport_random_bits() {
	return deterministicRandom()->randomUInt32();
}
CrustaceanOperation* crustacean_transport_in_turn(int32_t priority) {
	return toOperation(orderedDelay(0, TaskPriority(priority)));
}
void crustacean_transport_count(TransportData* self, CrustaceanPacketCounter counter, int64_t amount) {
	counterOf(self, counter) += amount;
}
CrustaceanToken crustacean_transport_random_id() {
	return fromUid(deterministicRandom()->randomUniqueID());
}
void crustacean_transport_audit(int32_t refused, const CrustaceanEvent* event) {
	const UID id(event->id[0], event->id[1]);
	const Severity severity = Severity(event->severity);
	TraceEvent trace = refused ? TraceEvent(severity, "AttemptedRPCToPrivatePrevented"_audit, id)
	                           : TraceEvent(severity, "IncomingConnection"_audit, id);
	crustacean_describe(&trace, event);
}
void crustacean_transport_degrade(TransportData* self) {
	self->degraded->set(true);
}
void crustacean_transport_abort() {
	flushAndExit(FDB_EXIT_ERROR);
}
void crustacean_transport_report_traced(const CrustaceanEvent* event) {
	TraceEvent trace(Severity(event->severity), event->kind, UID(event->id[0], event->id[1]));
	crustacean_describe(&trace, event);
	trace.backtrace();
}
void crustacean_transport_append_history(TransportData* self, CrustaceanKey lines) {
	if (!self->connectionLog) {
		self->connectionLog = g_network->isSimulated() ? Reference<IThreadPool>(new DummyThreadPool())
		                                               : createGenericThreadPool();
		self->connectionLog->addThread(new ConnectionLogWriter(FLOW_KNOBS->CONNECTION_LOG_DIRECTORY));
	}
	self->connectionLog->post(new ConnectionLogWriter::Append(toRef(lines).toString()));
}
CrustaceanOperation* crustacean_transport_connect(CrustaceanAddress address) {
	return toOperation(guarded([&] { return INetworkConnections::net()->connect(crustaceanWorkerAddress(address)); }));
}
CrustaceanOutcome crustacean_transport_listen(CrustaceanAddress address) {
	return attempted([&] {
		return new CrustaceanListening{ INetworkConnections::net()->listen(crustaceanWorkerAddress(address)) };
	});
}
int32_t crustacean_transport_allows(TransportData* self, CrustaceanAddress address) {
	return self->allowList(crustaceanWorkerAddress(address).ip);
}
Peer* crustacean_transport_acquaint(TransportData* self, CrustaceanAddress address) {
	return new Peer(self, crustaceanWorkerAddress(address));
}
void crustacean_transport_keep(TransportData* self, CrustaceanAddress address, Peer* peer) {
	self->peers[crustaceanWorkerAddress(address)] = Reference<Peer>::addRef(peer);
}
void crustacean_transport_forget(TransportData* self, CrustaceanAddress address) {
	self->peers.erase(crustaceanWorkerAddress(address));
}
CrustaceanPingRequest* crustacean_transport_ping(CrustaceanAddress address) {
	auto ping = new CrustaceanPingRequest;
	FlowTransport::transport().sendUnreliable(
	    SerializeSource<CrustaceanPingRequest>(*ping),
	    Endpoint({ crustaceanWorkerAddress(address) }, Endpoint::wellKnownToken(WLTOKEN_PING_PACKET)),
	    true);
	return ping;
}
CrustaceanOutcome crustacean_transport_copy(const ISerializeSource* message,
                                            const CrustaceanToken* content,
                                            uint8_t** start,
                                            size_t* length) {
	return attempted([&] {
		ObjectWriter writer(AssumeVersion(g_network->protocolVersion()));
		if (message) {
			message->serializeObjectWriter(writer);
		} else {
			SerializeSource<UID>(intoUid(*content)).serializeObjectWriter(writer);
		}
		const Standalone<StringRef> copy = writer.toStringRef();
		*start = const_cast<uint8_t*>(copy.begin());
		*length = copy.size();
		return new CrustaceanNetworkBlock{ copy.arena(), *start };
	});
}
CrustaceanService crustacean_transport_serves(NetworkMessageReceiver* receiver, int32_t trusted, uint64_t protocol) {
	if (!trusted && !receiver->isPublic()) {
		return CrustaceanService::Private;
	}
	const PeerCompatibilityPolicy policy = receiver->peerCompatibilityPolicy();
	const uint64_t version = ProtocolVersion(protocol).version();
	const bool compatible = policy.requirement == RequirePeer::Exactly ? version == policy.version.version()
	                                                                   : version >= policy.version.version();
	return compatible ? CrustaceanService::Served : CrustaceanService::Incompatible;
}
CrustaceanOutcome crustacean_transport_receive(NetworkMessageReceiver* receiver, const CrustaceanPacketLetter* letter) {
	const CrustaceanOutcome outcome = attempted([&] {
		ASSERT(deliveryAddress == NetworkAddressList());
		ASSERT(!deliveryTrusted);
		deliveryAddress = crustaceanWorkerAddresses(letter->sender);
		deliveryTrusted = letter->trusted;
		deliveryDeparture = letter->departure ? letter->departure->departed : Never();
		const StringRef data(letter->block->start + letter->begin, letter->end - letter->begin);
		ASSERT(data.size() > 8);
		ArenaObjectReader reader(letter->block->arena, data, AssumeVersion(ProtocolVersion(letter->protocol)));
		receiver->receive(reader);
	});
	deliveryAddress = NetworkAddressList();
	deliveryTrusted = false;
	deliveryDeparture = Future<Void>();
	return outcome;
}
void crustacean_transport_describe(NetworkMessageReceiver* receiver, CrustaceanCollector<CrustaceanKey> text) {
	const std::string name = typeid(*receiver).name();
	text(toCrustacean(StringRef(name)));
}
}

void removeCachedDNS(const std::string& host, const std::string& service) {
	INetworkConnections::net()->removeCachedDNS(host, service);
}

TransportData::TransportData(uint64_t id, int reserved, const IPAllowList* allowed)
  : id(id), degraded(makeReference<AsyncVar<bool>>(false)), allowList(allowed ? *allowed : IPAllowList()) {
	setAddresses(NetworkAddressList());
	const CrustaceanNetworkRules rules = networkRules();
	network = crustacean_network_open(this, &rules, id, reserved);
	announce<MissingEndpointReceiver>(this, WLTOKEN_ENDPOINT_NOT_FOUND, TaskPriority::DefaultEndpoint);
	announce<PingRequestReceiver>(this, WLTOKEN_PING_PACKET, TaskPriority::ReadSocket);
	announce<ForbiddenEndpointReceiver>(this, WLTOKEN_UNAUTHORIZED_ENDPOINT, TaskPriority::ReadSocket);
}
TransportData::~TransportData() {
	crustacean_network_close(network);
}
void TransportData::initMetrics() {
	bytesSent.init("Net2.BytesSent"_sr);
	packetsReceived.init("Net2.CountPacketsReceived"_sr);
	packetsGenerated.init("Net2.CountPacketsGenerated"_sr);
	established.init("Net2.CountConnEstablished"_sr);
	closedWithError.init("Net2.CountConnClosedWithError"_sr);
	closedWithoutError.init("Net2.CountConnClosedWithoutError"_sr);
}
void TransportData::setAddresses(const NetworkAddressList& list) {
	spelledAddress = Standalone<StringRef>(StringRef(list.address.toString()));
	addresses = list;
}

Peer::Peer(TransportData* transport, NetworkAddress const& destination)
  : transport(transport), destination(destination), compatible(true), connected(false), outgoingConnectionIdle(true),
    lastConnectTime(0.0), reconnectionDelay(FLOW_KNOBS->INITIAL_RECONNECTION_TIME), peerReferences(-1),
    bytesReceived(0), bytesSent(0), lastDataPacketSentTime(now()), outstandingReplies(0),
    pingLatencies(destination.isPublic() ? FLOW_KNOBS->PING_SKETCH_ACCURACY : 0.1), lastLoggedTime(0.0),
    lastLoggedBytesReceived(0), lastLoggedBytesSent(0), timeoutCount(0),
    protocolVersion(makeReference<AsyncVar<Optional<ProtocolVersion>>>()), connectOutgoingCount(0),
    connectIncomingCount(0), connectFailedCount(0),
    connectLatencies(destination.isPublic() ? FLOW_KNOBS->PING_SKETCH_ACCURACY : 0.1) {
}
void Peer::discardUnreliablePackets() {
	unsent.discardAll();
	if (!reliable.empty()) {
		unsent.setWriteBuffer(reliable.compact(unsent.getWriteBuffer(), nullptr));
	}
}

FlowTransport::FlowTransport(uint64_t transportId, int maxWellKnownEndpoints, IPAllowList const* allowList)
  : self(new TransportData(transportId, maxWellKnownEndpoints, allowList)) {
	if (g_network->isSimulated()) {
		for (const auto& [name, key] : g_simulator->authKeys) {
			self->publicKeys.emplace(name, key.toPublic());
		}
	}
}
FlowTransport::~FlowTransport() {
	delete self;
}
void FlowTransport::initMetrics() {
	self->initMetrics();
}
NetworkAddressList FlowTransport::getLocalAddresses() const {
	return self->addresses;
}
NetworkAddress FlowTransport::getLocalAddress() const {
	return self->addresses.address;
}
Standalone<StringRef> FlowTransport::getLocalAddressAsString() const {
	return self->spelledAddress;
}
void FlowTransport::setLocalAddress(NetworkAddress const& address) {
	NetworkAddressList addresses = self->addresses;
	addresses.address = address;
	self->setAddresses(addresses);
}
const std::unordered_map<NetworkAddress, Reference<Peer>>& FlowTransport::getAllPeers() const {
	return self->peers;
}
std::map<NetworkAddress, std::pair<uint64_t, double>>* FlowTransport::getIncompatiblePeers() {
	self->strangers.clear();
	crustacean_network_hand_over_strangers(
	    self->network, { &self->strangers, [](void* strangers, CrustaceanStranger stranger) {
		                    static_cast<decltype(self->strangers)*>(strangers)->emplace(
		                        crustaceanWorkerAddress(stranger.address),
		                        std::make_pair(stranger.connection, stranger.since));
	                    } });
	return &self->strangers;
}
Future<Void> FlowTransport::onIncompatibleChanged() {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_network_stranger_noticed(self->network, completion);
	});
}
Future<Void> FlowTransport::bind(NetworkAddress publicAddress, NetworkAddress listenAddress) {
	ASSERT(publicAddress.isPublic());
	NetworkAddressList addresses = self->addresses;
	if (addresses.address == NetworkAddress()) {
		addresses.address = publicAddress;
	} else {
		addresses.secondaryAddress = publicAddress;
	}
	self->setAddresses(addresses);
	TraceEvent("Binding").detail("PublicAddress", publicAddress).detail("ListenAddress", listenAddress);
	const Future<Void> listening = CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_network_listen(self->network, toCrustacean(listenAddress), completion);
	});
	self->listeners.push_back(listening);
	return listening;
}
Endpoint FlowTransport::loadedEndpoint(const UID& token) {
	return Endpoint(deliveryAddress, token);
}
Future<Void> FlowTransport::loadedDisconnect() {
	return deliveryDeparture;
}
void FlowTransport::addPeerReference(const Endpoint& endpoint, bool isStream) {
	const NetworkAddress& address = endpoint.getPrimaryAddress();
	if (isStream && address.isValid() && address.isPublic()) {
		crustacean_network_refer(self->network, toCrustacean(address));
	}
}
void FlowTransport::removePeerReference(const Endpoint& endpoint, bool isStream) {
	const NetworkAddress& address = endpoint.getPrimaryAddress();
	if (isStream && address.isValid() && address.isPublic()) {
		crustacean_network_release(self->network, toCrustacean(address), fromUid(endpoint.token));
	}
}
void FlowTransport::addEndpoint(Endpoint& endpoint, NetworkMessageReceiver* receiver, TaskPriority taskID) {
	const UID token = deterministicRandom()->randomUniqueID();
	const bool isStream = receiver->isStream();
	endpoint.addresses = isStream ? self->addresses : NetworkAddressList();
	endpoint.token = intoUid(crustacean_network_insert(
	    self->network,
	    fromUid(UID(isStream ? token.first() | streamFlag : token.first() & ~streamFlag, token.second())),
	    { receiver, int32_t(taskID) }));
}
void FlowTransport::addEndpoints(std::vector<std::pair<FlowReceiver*, TaskPriority>> const& streams) {
	std::vector<CrustaceanEndpointStream> wanted;
	for (const auto& [receiver, priority] : streams) {
		wanted.push_back({ static_cast<NetworkMessageReceiver*>(receiver), int32_t(priority) });
	}
	std::vector<UID> tokens;
	crustacean_network_insert_adjacent(
	    self->network, { wanted.data(), wanted.size() }, { &tokens, [](void* tokens, CrustaceanToken token) {
		                                                      static_cast<std::vector<UID>*>(tokens)->push_back(
		                                                          intoUid(token));
	                                                      } });
	for (size_t i = 0; i < streams.size(); i++) {
		streams[i].first->setEndpoint(Endpoint(self->addresses, tokens[i]));
	}
}
void FlowTransport::removeEndpoint(const Endpoint& endpoint, NetworkMessageReceiver* receiver) {
	crustacean_network_remove(self->network, fromUid(endpoint.token), receiver);
}
void FlowTransport::addWellKnownEndpoint(Endpoint& endpoint, NetworkMessageReceiver* receiver, TaskPriority taskID) {
	endpoint.addresses = self->addresses;
	ASSERT(receiver->isStream());
	crustacean_network_reserve(self->network, fromUid(endpoint.token), { receiver, int32_t(taskID) });
}
ReliablePacket* FlowTransport::sendReliable(ISerializeSource const& what, const Endpoint& destination) {
	const CrustaceanSent sent = crustacean_network_send(self->network,
	                                                    &what,
	                                                    fromUid(destination.token),
	                                                    toCrustacean(destination.addresses),
	                                                    CrustaceanSendingManner::Reliable);
	return sent.promise;
}
void FlowTransport::cancelReliable(ReliablePacket* packet) {
	if (packet) {
		packet->remove();
	}
}
Reference<Peer> FlowTransport::sendUnreliable(ISerializeSource const& what,
                                              const Endpoint& destination,
                                              bool openConnection) {
	const CrustaceanSent sent =
	    crustacean_network_send(self->network,
	                            &what,
	                            fromUid(destination.token),
	                            toCrustacean(destination.addresses),
	                            openConnection ? CrustaceanSendingManner::Connecting : CrustaceanSendingManner::Connected);
	return sent.peer ? Reference<Peer>::addRef(sent.peer) : Reference<Peer>();
}
Reference<AsyncVar<bool>> FlowTransport::getDegraded() {
	return self->degraded;
}
Optional<Reference<AsyncVar<Optional<ProtocolVersion>> const>> FlowTransport::getPeerProtocolAsyncVar(
    NetworkAddress addr) {
	const auto peer = self->peers.find(addr);
	if (peer == self->peers.end()) {
		return Optional<Reference<AsyncVar<Optional<ProtocolVersion>> const>>();
	}
	return peer->second->protocolVersion;
}
void FlowTransport::resetConnection(NetworkAddress address) {
	crustacean_network_reset(self->network, toCrustacean(address));
}
bool FlowTransport::incompatibleOutgoingConnectionsPresent() {
	return crustacean_network_has_incompatible(self->network);
}
void FlowTransport::createInstance(bool isClient,
                                   uint64_t transportId,
                                   int maxWellKnownEndpoints,
                                   IPAllowList const* allowList) {
	TokenCache::createInstance();
	auto transport = new FlowTransport(transportId, maxWellKnownEndpoints, allowList);
	g_network->setGlobal(INetwork::enFlowTransport, (flowGlobalType)transport);
	g_network->setGlobal(INetwork::enNetworkAddressFunc, (flowGlobalType)&FlowTransport::getGlobalLocalAddress);
	g_network->setGlobal(INetwork::enNetworkAddressesFunc, (flowGlobalType)&FlowTransport::getGlobalLocalAddresses);
	g_network->setGlobal(INetwork::enFailureMonitor, (flowGlobalType) new CrustaceanFailureMonitor(transport->self->network));
	g_network->setGlobal(INetwork::enClientFailureMonitor, isClient ? (flowGlobalType)1 : nullptr);
}
Optional<PublicKey> FlowTransport::getPublicKeyByName(StringRef name) const {
	const auto key = self->publicKeys.find(name);
	return key == self->publicKeys.end() ? Optional<PublicKey>() : Optional<PublicKey>(key->second);
}
NetworkAddress FlowTransport::currentDeliveryPeerAddress() const {
	return deliveryAddress.address;
}
bool FlowTransport::currentDeliveryPeerIsTrusted() const {
	return deliveryTrusted;
}
void FlowTransport::addPublicKey(StringRef name, PublicKey key) {
	self->publicKeys[name] = key;
}
void FlowTransport::removePublicKey(StringRef name) {
	self->publicKeys.erase(name);
}
void FlowTransport::removeAllPublicKeys() {
	self->publicKeys.clear();
}

class CrustaceanKeyFile : NonCopyable {
public:
	CrustaceanKeyFile(std::string const& path, TransportData* transport) : path(path), transport(transport) {}

	const std::string path;
	TransportData* const transport;
	Reference<IAsyncFile> file;
	Standalone<StringRef> text;
};

extern "C" {
void crustacean_authority_file_drop(CrustaceanKeyFile* self) {
	delete self;
}
uint32_t crustacean_authority_file_is_reachable(CrustaceanKeyFile*) {
	return IAsyncFileSystem::filesystem() != nullptr;
}
double crustacean_authority_file_interval(CrustaceanKeyFile*) {
	return FLOW_KNOBS->PUBLIC_KEY_FILE_REFRESH_INTERVAL_SECONDS;
}
int64_t crustacean_authority_file_largest(CrustaceanKeyFile*) {
	return FLOW_KNOBS->PUBLIC_KEY_FILE_MAX_SIZE;
}
CrustaceanOperation* crustacean_authority_file_written(CrustaceanKeyFile* self) {
	return awaited(guarded([&] {
		return map(IAsyncFileSystem::filesystem()->lastWriteTime(self->path),
		           [](std::time_t written) { return int64_t(written); });
	}));
}
CrustaceanOperation* crustacean_authority_file_open(CrustaceanKeyFile* self) {
	return awaited(guarded([&] {
		return store(self->file,
		             IAsyncFileSystem::filesystem()->open(
		                 self->path, IAsyncFile::OPEN_READONLY | IAsyncFile::OPEN_UNCACHED, 0));
	}));
}
CrustaceanOperation* crustacean_authority_file_size(CrustaceanKeyFile* self) {
	return awaited(self->file->size());
}
CrustaceanOperation* crustacean_authority_file_read(CrustaceanKeyFile* self, size_t size) {
	self->text = makeString(size);
	return awaited(success(self->file->read(mutateString(self->text), size, 0)));
}
CrustaceanOutcome crustacean_authority_file_apply(CrustaceanKeyFile* self) {
	return attempted([&] { self->transport->applyPublicKeySet(self->text); });
}
void crustacean_authority_file_report_lost(CrustaceanKeyFile* self) {
	TraceEvent(SevWarnAlways, "AuthzPublicKeySetRefreshStatError").detail("File", self->path);
}
void crustacean_authority_file_report_empty(CrustaceanKeyFile*) {
	TraceEvent(SevWarn, "AuthzPublicKeySetEmpty").suppressFor(60);
}
void crustacean_authority_file_report_failure(CrustaceanKeyFile*, CrustaceanOutcome fault, uint32_t count) {
	TraceEvent(SevWarn, "AuthzPublicKeySetRefreshError"_audit).error(toError(fault)).detail("ErrorCount", count);
}
uint64_t crustacean_authority_file_keep_fresh(CrustaceanKeyFile*, CrustaceanCompletion);
}

void TransportData::applyPublicKeySet(StringRef text) {
	const Optional<JsonWebKeySet> set = crustaceanReadKeys(text, {});
	if (!set.present()) {
		throw pkey_decode_error();
	}
	publicKeys.clear();
	for (const auto& [name, key] : set.get().keys) {
		if (key.isPublic()) {
			publicKeys[name] = key.getPublic();
		}
	}
	const size_t secrets = set.get().keys.size() - publicKeys.size();
	TraceEvent(SevInfo, "AuthzPublicKeySetApply"_audit).detail("NumPublicKeys", publicKeys.size());
	if (secrets) {
		TraceEvent(SevWarnAlways, "AuthzPublicKeySetContainsPrivateKeys").detail("NumPrivateKeys", secrets);
	}
}

void FlowTransport::loadPublicKeyFile(const std::string& path) {
	const int64_t size = fileExists(path) ? fileSize(path) : throw file_not_found();
	if (size > FLOW_KNOBS->PUBLIC_KEY_FILE_MAX_SIZE) {
		throw file_too_large();
	} else if (size > 0) {
		self->applyPublicKeySet(readFileBytes(path, size));
	} else {
		TraceEvent(SevWarn, "AuthzPublicKeySetEmpty").detail("Path", path);
	}
}
void FlowTransport::watchPublicKeyFile(const std::string& path) {
	self->publicKeyFileWatch = CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_authority_file_keep_fresh(new CrustaceanKeyFile(path, self), completion);
	});
}
