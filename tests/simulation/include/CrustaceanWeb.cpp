#include "fdbrpc/HTTP.h"
#include "CrustaceanWeb.h"
#include "fdbclient/ClientKnobs.h"
#include "fdbrpc/simulator.h"
#include "flow/IRateControl.h"
#include "flow/Net2Packet.h"

struct CrustaceanWireKnobs {
	size_t readBytes = FLOW_KNOBS->HTTP_READ_SIZE;
	size_t sendBytes = FLOW_KNOBS->HTTP_SEND_SIZE;
	int64_t connectTries = FLOW_KNOBS->RESTCLIENT_CONNECT_TRIES;
	int32_t verbosity = FLOW_KNOBS->HTTP_VERBOSE_LEVEL;
	int32_t trustsPartialContent = FLOW_KNOBS->HTTP_RESPONSE_SKIP_VERIFY_CHECKSUM_FOR_PARTIAL_CONTENT;
	CrustaceanKey requestId = textOf(FLOW_KNOBS->HTTP_REQUEST_ID_HEADER);
};

struct CrustaceanAddresses {
	const std::vector<NetworkAddress> addresses;
};

struct CrustaceanPosted {
	CrustaceanPosted(StringRef header, StringRef content) {
		if (!content.empty()) {
			PacketWriter(queue.getWriteBuffer(content.size()), nullptr, Unversioned()).serializeBytes(content);
		}
		PacketBuffer* first = PacketBuffer::create();
		PacketWriter writer(first, nullptr, Unversioned());
		writer.serializeBytes(header);
		queue.prependWriteBuffer(first, writer.finish());
	}

	UnsentPacketQueue queue;
};

struct CrustaceanWebRequest {
	CrustaceanKey verb, resource;
	CrustaceanItems<CrustaceanKey> headers;
	CrustaceanKey content;
};

static uint64_t encode(const Reference<IConnection>& connection) {
	return reinterpret_cast<uint64_t>(Reference<IConnection>(connection).extractPtr());
}
static uint64_t encode(const std::vector<NetworkAddress>& addresses) {
	return reinterpret_cast<uint64_t>(new CrustaceanAddresses{ addresses });
}

static int64_t shared(const Reference<IConnection>& connection) {
	return encode(connection);
}

extern "C" {
uint64_t crustacean_web_exchange(IConnection*,
                                 CrustaceanWebRequest,
                                 IRateControl*,
                                 int64_t* sent,
                                 CrustaceanCompletion);

CrustaceanWireKnobs crustacean_web_knobs() {
	return {};
}
int32_t crustacean_web_is_hurried() {
	return g_network->isSimulated() && g_simulator->speedUpSimulation;
}
TraceEvent* crustacean_web_note_begin(const char* kind) {
	return new TraceEvent(SevDebug, kind);
}
void crustacean_web_note_blame(TraceEvent* note, CrustaceanOutcome outcome) {
	note->errorUnsuppressed(toError(outcome));
}
CrustaceanOperation* crustacean_web_connect(CrustaceanKey host, CrustaceanKey service, int32_t isEncrypted) {
	return toOperation(guarded([&] {
		return map(INetworkConnections::net()->connect(
		               toRef(host).toString(), toRef(service).toString(), isEncrypted != 0),
		           &shared);
	}));
}
CrustaceanOperation* crustacean_web_resolve(CrustaceanKey host, CrustaceanKey service) {
	return toOperation(guarded([&] {
		return map(
		    INetworkConnections::net()->resolveTCPEndpoint(toRef(host).toString(), toRef(service).toString()),
		    [](const std::vector<NetworkAddress>& addresses) { return int64_t(encode(addresses)); });
	}));
}
size_t crustacean_web_addresses_count(const CrustaceanAddresses* addresses) {
	return addresses->addresses.size();
}
void crustacean_web_addresses_drop(CrustaceanAddresses* addresses) {
	delete addresses;
}
CrustaceanOperation* crustacean_web_secure(IConnection* tunnel, const CrustaceanAddresses* addresses, size_t chosen) {
	return toOperation(guarded([&] {
		NetworkAddress address = addresses->addresses[chosen];
		address.fromHostname = true;
		address.flags = NetworkAddress::FLAG_TLS;
		auto socket = std::make_shared<boost::asio::ip::tcp::socket>(std::move(tunnel->getSocket()));
		return map(INetworkConnections::net()->connect(address, socket.get()),
		           [socket](const Reference<IConnection>& connection) { return shared(connection); });
	}));
}
void crustacean_wire_release(IConnection* wire) {
	wire->delref();
}
CrustaceanBackupUid crustacean_wire_id(const IConnection* wire) {
	return toCrustacean(wire->getDebugID());
}
Standalone<StringRef>* crustacean_wire_peer(const IConnection* wire) {
	return new Standalone<StringRef>(StringRef(wire->getPeerAddress().toString()));
}
CrustaceanOutcome crustacean_wire_read(IConnection* wire, uint8_t* target, size_t limit) {
	return attempted([&] { return wire->read(target, target + limit); });
}
CrustaceanOperation* crustacean_wire_readable(IConnection* wire) {
	return toOperation(guarded([&] { return wire->onReadable(); }));
}
CrustaceanOperation* crustacean_wire_writable(IConnection* wire) {
	return toOperation(guarded([&] { return wire->onWritable(); }));
}
CrustaceanOperation* crustacean_wire_greet(IConnection* wire) {
	return toOperation(guarded([&] { return wire->connectHandshake(); }));
}
void crustacean_wire_close(IConnection* wire) {
	wire->close();
}
CrustaceanPosted* crustacean_letter_write(CrustaceanKey header, CrustaceanKey content) {
	return new CrustaceanPosted(toRef(header), toRef(content));
}
CrustaceanOutcome crustacean_letter_send(CrustaceanPosted* letter, IConnection* wire, size_t limit) {
	return attempted([&] {
		const int sent = wire->write(letter->queue.getUnsent(), limit);
		letter->queue.sent(sent);
		return sent;
	});
}
int32_t crustacean_letter_is_sent(const CrustaceanPosted* letter) {
	return letter->queue.empty();
}
void crustacean_letter_drop(CrustaceanPosted* letter) {
	delete letter;
}
CrustaceanOperation* crustacean_rate_allow(IRateControl* rate, uint32_t units) {
	return toOperation(rate->getAllowance(units));
}
void crustacean_rate_give_back(IRateControl* rate, int32_t units) {
	rate->returnUnused(units);
}
void crustacean_rate_release(IRateControl* rate) {
	rate->delref();
}
CrustaceanRestKnobs crustacean_rest_knobs() {
	return { FLOW_KNOBS->RESTCLIENT_MAX_CONNECTIONPOOL_SIZE, FLOW_KNOBS->RESTCLIENT_CONNECT_TRIES,
		     FLOW_KNOBS->RESTCLIENT_CONNECT_TIMEOUT,         FLOW_KNOBS->RESTCLIENT_MAX_CONNECTION_LIFE,
		     FLOW_KNOBS->RESTCLIENT_REQUEST_TRIES,           FLOW_KNOBS->RESTCLIENT_REQUEST_TIMEOUT_SEC,
		     FLOW_KNOBS->REST_LOG_LEVEL,                     CLIENT_KNOBS->REST_KMS_ALLOW_NOT_SECURE_CONNECTION };
}
}

static std::string readText(BinaryReader& reader) {
	int32_t length;
	reader >> length;
	return std::string(static_cast<const char*>(reader.readBytes(length)), length);
}

static Reference<HTTP::IncomingResponse> toResponse(const Standalone<StringRef>& encoded) {
	BinaryReader reader(encoded, Unversioned());
	auto response = makeReference<HTTP::IncomingResponse>();
	int32_t code, headers;
	reader >> code >> response->data.contentLen >> headers;
	response->code = code;
	for (int32_t i = 0; i < headers; i++) {
		std::string name = readText(reader);
		response->data.headers[name] = readText(reader);
	}
	response->data.content = readText(reader);
	return response;
}

static std::string contentOf(const UnsentPacketQueue& queue) {
	std::string content;
	for (PacketBuffer* part = queue.getUnsent(); part; part = part->nextPacketBuffer()) {
		content.append(reinterpret_cast<const char*>(part->data()) + part->bytes_sent,
		               part->bytes_written - part->bytes_sent);
	}
	return content;
}

Future<Reference<HTTP::IncomingResponse>> HTTP::doRequest(Reference<IConnection> conn,
                                                          Reference<OutgoingRequest> request,
                                                          Reference<IRateControl> sendRate,
                                                          int64_t* pSent,
                                                          Reference<IRateControl> recvRate) {
	const std::string content = contentOf(*request->data.content);
	const std::vector<CrustaceanKey> headers = pairsOf(request->data.headers);
	return map(CrustaceanActor<Standalone<StringRef>>::run([&](CrustaceanCompletion completion) {
		           return crustacean_web_exchange(conn.extractPtr(),
		                                          { textOf(request->verb),
		                                            textOf(request->resource),
		                                            { headers.data(), headers.size() },
		                                            textOf(content) },
		                                          sendRate.extractPtr(),
		                                          pSent,
		                                          completion);
	           }),
	           &toResponse);
}
