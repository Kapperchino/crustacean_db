#include "CrustaceanWorkerRelay.h"
#include "CrustaceanItems.h"
#include "CrustaceanWorkerAddress.h"
#include "fdbserver/Knobs.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

struct CrustaceanWorkerEndpoint {
	uint64_t token[2];
	CrustaceanReignContact contact;
	int32_t reserved;
};
struct CrustaceanWorkerEdition {
	int64_t generation;
	uint64_t controller[2];
};
struct CrustaceanWorkerRoll {
	int64_t generation;
	UID change, master, ratekeeper, distributor, blobManager, blobMigrator, encryptKeyProxy;
};
struct CrustaceanWorkerEndpoints {
	const CrustaceanWorkerEndpoint* first;
	size_t count;
};

namespace {

using Answer = Optional<Standalone<StringRef>>;

CrustaceanWorkerEndpoint toCrustacean(const Endpoint& endpoint) {
	return { { endpoint.token.first(), endpoint.token.second() }, toCrustacean(endpoint.addresses), 0 };
}

Endpoint toEndpoint(const CrustaceanWorkerEndpoint& endpoint) {
	return Endpoint(crustaceanWorkerAddresses(endpoint.contact), UID(endpoint.token[0], endpoint.token[1]));
}

std::vector<CrustaceanWorkerEndpoint> toCrustacean(const std::vector<Endpoint>& endpoints) {
	std::vector<CrustaceanWorkerEndpoint> result;
	for (const auto& endpoint : endpoints) {
		result.push_back(toCrustacean(endpoint));
	}
	return result;
}

Standalone<StringRef> packed(const std::vector<Endpoint>& endpoints) {
	const auto raw = toCrustacean(endpoints);
	return StringRef(reinterpret_cast<const uint8_t*>(raw.data()), raw.size() * sizeof(CrustaceanWorkerEndpoint));
}

std::vector<Endpoint> unpacked(StringRef packed) {
	std::vector<Endpoint> endpoints;
	for (int at = 0; at < packed.size(); at += sizeof(CrustaceanWorkerEndpoint)) {
		CrustaceanWorkerEndpoint raw;
		memcpy(&raw, packed.begin() + at, sizeof(raw));
		endpoints.push_back(toEndpoint(raw));
	}
	return endpoints;
}

template <class Interface>
UID idOf(const Optional<Interface>& interface) {
	return interface.present() ? interface.get().id() : UID();
}

CrustaceanWorkerEdition editionOf(const ServerDBInfo& info) {
	const UID controller = info.clusterInterface.id();
	return { info.infoGeneration, { controller.first(), controller.second() } };
}

} // namespace

class CrustaceanWorkerCourier : NonCopyable {
public:
	explicit CrustaceanWorkerCourier(UpdateServerDBInfoRequest request) : request(request) {}

	Future<Answer> forward(const Endpoint& recipient, CrustaceanWorkerEndpoints followers) {
		RequestStream<UpdateServerDBInfoRequest> stream(recipient);
		request.broadcastInfo.clear();
		std::transform(followers.first,
		               followers.first + followers.count,
		               std::back_inserter(request.broadcastInfo),
		               toEndpoint);
		const Future<ErrorOr<std::vector<Endpoint>>> reply =
		    stream.getReplyUnlessFailedFor(request, SERVER_KNOBS->DBINFO_FAILED_DELAY, 0);
		auto sent = map(holdWhile(stream, reply), [request = request](const ErrorOr<std::vector<Endpoint>>& missed) {
			return missed.present() ? Answer(packed(missed.get())) : Answer();
		});
		resetReply(request);
		return sent;
	}

private:
	UpdateServerDBInfoRequest request;
};

extern "C" {
uint64_t crustacean_worker_relay(CrustaceanWorkerCourier*,
                                 CrustaceanReignItems<CrustaceanWorkerEndpoint> recipients,
                                 const CrustaceanWorkerEndpoint* behind,
                                 int32_t amount,
                                 CrustaceanCompletion);
CrustaceanWorkerReceipt crustacean_worker_receive(const CrustaceanWorkerEdition& received,
                                                  const CrustaceanWorkerEdition& held,
                                                  const UID* controller);
void crustacean_worker_announce(const CrustaceanWorkerRoll&);

CrustaceanOperation* crustacean_worker_courier_forward(CrustaceanWorkerCourier* courier,
                                                       const CrustaceanWorkerEndpoint& recipient,
                                                       CrustaceanWorkerEndpoints followers) {
	return toOperation(guarded([&] { return courier->forward(toEndpoint(recipient), followers); }));
}
void crustacean_worker_courier_destroy(CrustaceanWorkerCourier* courier) {
	delete courier;
}
}

Future<std::vector<Endpoint>> crustaceanWorkerRelay(UpdateServerDBInfoRequest request,
                                                    int amount,
                                                    const Optional<Endpoint>& behind) {
	const auto recipients = toCrustacean(request.broadcastInfo);
	const auto late = behind.present() ? toCrustacean(behind.get()) : CrustaceanWorkerEndpoint{};
	resetReply(request);
	return map(CrustaceanActor<Standalone<StringRef>>::run([&](CrustaceanCompletion completion) {
		           return crustacean_worker_relay(new CrustaceanWorkerCourier(request),
		                                          recipients,
		                                          behind.present() ? &late : nullptr,
		                                          amount,
		                                          completion);
	           }),
	           [](const Standalone<StringRef>& missed) { return unpacked(missed); });
}

CrustaceanWorkerReceipt crustaceanWorkerReceive(const ServerDBInfo& received,
                                                const ServerDBInfo& held,
                                                const Optional<ClusterControllerFullInterface>& controller) {
	const UID known = idOf(controller);
	return crustacean_worker_receive(editionOf(received), editionOf(held), controller.present() ? &known : nullptr);
}

void crustaceanWorkerAnnounce(const ServerDBInfo& info) {
	crustacean_worker_announce({ info.infoGeneration,
	                             info.id,
	                             info.master.id(),
	                             idOf(info.ratekeeper),
	                             idOf(info.distributor),
	                             idOf(info.blobManager),
	                             idOf(info.blobMigrator),
	                             idOf(info.client.encryptKeyProxy) });
}
