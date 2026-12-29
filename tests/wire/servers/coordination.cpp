#include "fdbclient/ClusterInterface.h"
#include "fdbserver/CoordinationInterface.h"

#include "../harness.h"
#include "areas.h"

namespace {

LeaderInfo leader(uint64_t base) {
	LeaderInfo info(uid(base));
	info.serializedInfo = "serialized"_sr;
	info.forward = true;
	return info;
}

OpenDatabaseRequest::Samples samples(int size) {
	OpenDatabaseRequest::Samples samples;
	samples.count = 70 + size;
	for (int index = 0; index < size; ++index) {
		samples.samples.insert({ NetworkAddress(IPAddress(0x0a000001 + index), 4600 + index, true, true),
		                         numbered("group", index) });
	}
	return samples;
}

}

void coordination() {
	visit("generation", UniqueGeneration(5, uid(1)));

	visit("register_read", awaiting(GenerationRegReadRequest("key"_sr, UniqueGeneration(5, uid(1))), 2));
	each_answer("register_value", [](int size) {
		return GenerationRegReadReply(
		    maybe(size, Value("value"_sr)), UniqueGeneration(6, uid(3)), UniqueGeneration(7, uid(4)));
	});
	visit("register_write",
	      awaiting(GenerationRegWriteRequest(KeyValueRef("key"_sr, "value"_sr), UniqueGeneration(8, uid(5))), 6));
	answer("register_written", UniqueGeneration(9, uid(7)));

	visit("candidacy", awaiting(CandidacyRequest("key"_sr, leader(8), uid(9), uid(10)), 11));
	each("election_result", [](int size) {
		ElectionResultRequest request;
		request.key = "key"_sr;
		request.hostnames = many(size, [](int index) {
			return Hostname("host" + std::to_string(index), std::to_string(4500 + index), index == 1);
		});
		request.coordinators = many(size, address);
		request.knownLeader = uid(12);
		return awaiting(request, 13);
	});
	visit("heartbeat", awaiting(LeaderHeartbeatRequest("key"_sr, leader(14), uid(15)), 16));
	answer("heartbeat_seen", LeaderHeartbeatReply{ true });
	visit("forward", awaiting(ForwardRequest("key"_sr, "description:id@127.0.0.1:4500"_sr), 17));

	each("client_info", [](int size) {
		OpenDatabaseRequest request;
		request.clientCount = 18;
		for (int index = 0; index < size; ++index) {
			request.issues[numbered("issue", index)] = samples(index);
			request.supportedVersions[Standalone<ClientVersionRef>(
			    ClientVersionRef(numbered("7.3.", index), numbered("source", index), numbered("protocol", index)))] =
			    samples(index + 1);
			request.maxProtocolSupported[numbered("maximum", index)] = samples(3 - index);
		}
		request.knownClientInfoID = uid(19);
		return awaiting(request, 20);
	});

	each("encrypt_key_proxy", [](int size) {
		EncryptKeyProxyInterface proxy(locality(size), uid(21));
		open(proxy.waitFailure, 22);
		return proxy;
	});
}
