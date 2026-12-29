#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanIncoming.h"

struct CrustaceanEchoServer;
struct CrustaceanEchoClient;

enum class CrustaceanEchoCall : uint32_t { Request, Report };
struct CrustaceanEchoLoad {
	size_t clients, servers;
	uint32_t requests;
};

extern "C" {
uint64_t crustacean_echo_server_hold(CrustaceanEchoServer*, const uint64_t id[2], CrustaceanCompletion);
uint64_t crustacean_echo_client_hold(CrustaceanEchoClient*, const uint64_t id[2], CrustaceanCompletion);

int32_t crustacean_network_test_is_scripted() {
	return FLOW_KNOBS->NETWORK_TEST_SCRIPT_MODE;
}
double crustacean_network_test_clock() {
	return timer_monotonic();
}
void crustacean_network_test_print(uint32_t toErrors, CrustaceanKey line) {
	fwrite(line.first, 1, line.count, toErrors ? stderr : stdout);
}
}

struct CrustaceanEchoServer : NonCopyable {
	NetworkTestInterface interf{ g_network };
	Optional<NetworkTestRequest> request;
	Future<Void> logging;
};

extern "C" {
void crustacean_echo_server_drop(CrustaceanEchoServer* server) {
	delete server;
}
CrustaceanOperation* crustacean_echo_server_listen(CrustaceanEchoServer* server, CrustaceanEchoCall call) {
	switch (call) {
	case CrustaceanEchoCall::Request:
		return new CrustaceanIncoming<NetworkTestRequest>(server->interf.test.getFuture(), server->request);
	case CrustaceanEchoCall::Report:
		return awaited(server->logging);
	}
	UNREACHABLE();
}
void crustacean_echo_server_reply(CrustaceanEchoServer* server) {
	const NetworkTestRequest request = std::exchange(server->request, {}).get();
	request.reply.send(NetworkTestReply(Value(std::string(request.replySize, '.'))));
}
void crustacean_echo_server_report_in(CrustaceanEchoServer* server, double seconds) {
	server->logging = delay(seconds);
}
}

struct CrustaceanEchoClient : NonCopyable {
	explicit CrustaceanEchoClient(const std::vector<NetworkAddress>& servers)
	  : servers(servers.begin(), servers.end()), payload(FLOW_KNOBS->NETWORK_TEST_REQUEST_SIZE, '.') {}

	const std::vector<NetworkTestInterface> servers;
	const std::string payload;
};

extern "C" {
void crustacean_echo_client_drop(CrustaceanEchoClient* client) {
	delete client;
}
CrustaceanEchoLoad crustacean_echo_client_load(CrustaceanEchoClient* client) {
	return { size_t(FLOW_KNOBS->NETWORK_TEST_CLIENT_COUNT),
		     client->servers.size(),
		     uint32_t(FLOW_KNOBS->NETWORK_TEST_REQUEST_COUNT) };
}
CrustaceanOperation* crustacean_echo_client_ask(CrustaceanEchoClient* client, size_t server) {
	return awaited(success(retryBrokenPromise(
	    client->servers[server].test,
	    NetworkTestRequest(StringRef(client->payload), FLOW_KNOBS->NETWORK_TEST_REPLY_SIZE))));
}
}

Future<Void> networkTestServer() {
	const uint64_t nobody[2] = { 0, 0 };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_echo_server_hold(new CrustaceanEchoServer, nobody, completion);
	});
}
Future<Void> networkTestClient(std::string const& testServers) {
	if (testServers == "nanosleep") {
		networkTestnanosleep();
	}
	const uint64_t nobody[2] = { 0, 0 };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_echo_client_hold(
		    new CrustaceanEchoClient(NetworkAddress::parseList(testServers)), nobody, completion);
	});
}
