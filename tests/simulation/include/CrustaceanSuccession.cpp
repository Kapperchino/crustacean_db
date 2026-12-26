#include "CrustaceanSuccession.h"

struct CrustaceanClientVersion {
	CrustaceanKey client, source, protocol;
};

struct CrustaceanSurveyedClient {
	CrustaceanItems<CrustaceanKey> issues;
	CrustaceanItems<CrustaceanClientVersion> versions;
};

enum class CrustaceanTopic : int32_t { Issue, Supported, NewestProtocol };

struct CrustaceanSamples {
	CrustaceanTopic topic;
	int32_t count;
	CrustaceanKey text;
	CrustaceanClientVersion version;
	CrustaceanItems<size_t> members;
};

static CrustaceanOperation* perhapsStarted(const Optional<Future<Void>>& work) {
	return work.present() ? toOperation(work.get()) : nullptr;
}

extern "C" {
uint64_t crustacean_succession_run(CrustaceanSuccessionDesk*, CrustaceanCompletion);
uint64_t crustacean_relay_run(CrustaceanRelayDesk*, CrustaceanCompletion);
uint64_t crustacean_enquiry_run(CrustaceanEnquiryDesk*, CrustaceanCompletion);
CrustaceanAcquaintance crustacean_proxies_acquaintance(CrustaceanItems<UID>, CrustaceanItems<UID>, size_t most);
void crustacean_connection_written(CrustaceanKey key,
                                   CrustaceanItems<CrustaceanKey> coordinators,
                                   CrustaceanCollector<CrustaceanKey>);
int32_t crustacean_clients_surveyed(CrustaceanItems<CrustaceanSurveyedClient>,
                                    size_t most,
                                    CrustaceanCollector<CrustaceanSamples>);

void crustacean_succession_drop(CrustaceanSuccessionDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_succession_generation(CrustaceanSuccessionDesk* desk) {
	return toOperation(desk->generation());
}
CrustaceanOperation* crustacean_succession_replaced(CrustaceanSuccessionDesk* desk) {
	return perhapsStarted(desk->replaced());
}
void crustacean_succession_restart(CrustaceanSuccessionDesk* desk) {
	desk->restart();
}
void crustacean_relay_drop(CrustaceanRelayDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_relay_receive(CrustaceanRelayDesk* desk) {
	return toOperation(desk->receive());
}
CrustaceanOperation* crustacean_relay_changed(CrustaceanRelayDesk* desk) {
	return toOperation(desk->changed());
}
void crustacean_relay_pass_on(CrustaceanRelayDesk* desk) {
	desk->passOn();
}
void crustacean_enquiry_drop(CrustaceanEnquiryDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_enquiry_ask(CrustaceanEnquiryDesk* desk) {
	return perhapsStarted(desk->ask());
}
CrustaceanOperation* crustacean_enquiry_leader_changed(CrustaceanEnquiryDesk* desk) {
	return toOperation(desk->leaderChanged());
}
}

Future<Void> crustaceanSucceed(CrustaceanSuccessionDesk* desk) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_succession_run(desk, completion); });
}

Future<Void> crustaceanRelay(CrustaceanRelayDesk* desk) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_relay_run(desk, completion); });
}

Future<Void> crustaceanEnquire(CrustaceanEnquiryDesk* desk) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_enquiry_run(desk, completion); });
}

CrustaceanAcquaintance crustaceanAcquaintance(const std::vector<UID>& proxies,
                                              const std::vector<UID>& known,
                                              size_t most) {
	return crustacean_proxies_acquaintance(
	    { proxies.data(), proxies.size() }, { known.data(), known.size() }, most);
}

std::string crustaceanConnectionText(KeyRef key, const std::vector<std::string>& coordinators) {
	std::vector<CrustaceanKey> parts;
	parts.reserve(coordinators.size());
	for (const auto& coordinator : coordinators) {
		parts.push_back(toCrustacean(StringRef(coordinator)));
	}
	std::string text;
	crustacean_connection_written(
	    toCrustacean(key), { parts.data(), parts.size() }, { &text, [](void* text, CrustaceanKey written) {
		                                                    *static_cast<std::string*>(text) =
		                                                        toRef(written).toString();
	                                                    } });
	return text;
}

struct CrustaceanClientSurvey {
	std::vector<std::pair<NetworkAddress, Key>> clients;
	OpenDatabaseRequest request;

	OpenDatabaseRequest::Samples& samplesOf(const CrustaceanSamples& found) {
		switch (found.topic) {
		case CrustaceanTopic::Issue:
			return request.issues[toRef(found.text)];
		case CrustaceanTopic::NewestProtocol:
			return request.maxProtocolSupported[toRef(found.text)];
		default:
			return request.supportedVersions[ClientVersionRef(
			    toRef(found.version.client), toRef(found.version.source), toRef(found.version.protocol))];
		}
	}

	static void add(void* survey, CrustaceanSamples found) {
		auto& self = *static_cast<CrustaceanClientSurvey*>(survey);
		auto& samples = self.samplesOf(found);
		samples.count = found.count;
		for (size_t i = 0; i < found.members.count; ++i) {
			samples.samples.insert(self.clients[found.members.first[i]]);
		}
	}
};

OpenDatabaseRequest crustaceanSurveyed(const std::map<NetworkAddress, ClientStatusInfo>& clients, size_t most) {
	CrustaceanClientSurvey survey;
	std::vector<std::vector<CrustaceanKey>> issues;
	std::vector<std::vector<CrustaceanClientVersion>> versions;
	std::vector<CrustaceanSurveyedClient> asked;
	for (const auto& [address, client] : clients) {
		survey.clients.emplace_back(address, client.traceLogGroup);
		auto& own = issues.emplace_back();
		for (const auto& issue : client.issues) {
			own.push_back(toCrustacean(issue));
		}
		auto& supported = versions.emplace_back();
		for (const auto& version : client.versions) {
			supported.push_back({ toCrustacean(version.clientVersion),
			                      toCrustacean(version.sourceVersion),
			                      toCrustacean(version.protocolVersion) });
		}
		asked.push_back({ { own.data(), own.size() }, { supported.data(), supported.size() } });
	}
	survey.request.clientCount =
	    crustacean_clients_surveyed({ asked.data(), asked.size() }, most, { &survey, CrustaceanClientSurvey::add });
	return survey.request;
}
