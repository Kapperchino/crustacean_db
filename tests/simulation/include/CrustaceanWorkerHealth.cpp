#include "CrustaceanFailure.h"
#include "CrustaceanWorkerHealth.h"
#include "CrustaceanAttempt.h"
#include "CrustaceanWorkerAddress.h"
#include "fdbrpc/FlowTransport.h"
#include "fdbserver/Knobs.h"
#include "flow/actorcompiler.h"

namespace {

class Residents {
public:
	explicit Residents(const ServerDBInfo& info) {
		settleReachable(CrustaceanWorkerPost::Master, info.master);
		settleSingleton(info.distributor);
		settleSingleton(info.ratekeeper);
		settleSingleton(info.consistencyScan);
		settleSingleton(info.blobManager);
		settleSingleton(info.blobMigrator);
		settleSingleton(info.client.encryptKeyProxy);
		for (const auto& resolver : info.resolvers) {
			settle(CrustaceanWorkerPost::Resolver, [&resolver] { return NetworkAddressList{ resolver.address() }; });
		}
		for (const auto& proxy : info.client.grvProxies) {
			settleReachable(CrustaceanWorkerPost::Proxy, proxy);
		}
		for (const auto& proxy : info.client.commitProxies) {
			settleReachable(CrustaceanWorkerPost::Proxy, proxy);
		}
		const auto master = info.master.locality.dcId();
		for (const auto& set : info.logSystemConfig.tLogs) {
			settleLogs(CrustaceanWorkerPost::Log, set, set.tLogs, master);
			settleLogs(CrustaceanWorkerPost::Router, set, set.logRouters, master);
		}
	}

	const std::vector<CrustaceanWorkerResident>& listed() const { return all; }

private:
	void settle(CrustaceanWorkerPost post, CrustaceanWorkerDoor door) {
		doors.push_back(door);
		all.push_back({ &doors.back(), post, false, false, invalidTag.locality });
	}

	template <class Interface>
	void settleReachable(CrustaceanWorkerPost post, const Interface& interface) {
		settle(post, [&interface] { return interface.addresses(); });
	}

	template <class Interface>
	void settleSingleton(const Optional<Interface>& singleton) {
		if (singleton.present()) {
			settle(CrustaceanWorkerPost::Singleton,
			       [&singleton] { return NetworkAddressList{ singleton.get().address() }; });
		}
	}

	void settleLogs(CrustaceanWorkerPost post,
	                const TLogSet& set,
	                const std::vector<OptionalInterface<TLogInterface>>& logs,
	                const Optional<Key>& master) {
		for (const auto& log : logs) {
			if (log.present()) {
				settle(post, [&log] { return log.interf().addresses(); });
				all.back().inMasterDataCenter = log.interf().filteredLocality.dcId() == master;
				all.back().isLocal = set.isLocal;
				all.back().locality = set.locality;
			}
		}
	}

	std::deque<CrustaceanWorkerDoor> doors;
	std::vector<CrustaceanWorkerResident> all;
};

std::vector<CrustaceanWorkerPeer> measuredPeers() {
	std::vector<CrustaceanWorkerPeer> peers;
	for (const auto& [address, peer] : FlowTransport::transport().getAllPeers()) {
		auto& latencies = peer->pingLatencies;
		peers.push_back({ toCrustacean(address),
		                  peer->lastLoggedTime,
		                  peer->lastConnectTime,
		                  peer->timeoutCount,
		                  peer->connectFailedCount,
		                  latencies.getPopulationSize(),
		                  latencies.min(),
		                  latencies.max(),
		                  latencies.mean(),
		                  latencies.median(),
		                  latencies.percentile(SERVER_KNOBS->PEER_LATENCY_DEGRADATION_PERCENTILE),
		                  latencies.percentile(SERVER_KNOBS->PEER_LATENCY_DEGRADATION_PERCENTILE_SATELLITE) });
	}
	return peers;
}

std::vector<CrustaceanAddress> closedPeers() {
	std::vector<CrustaceanAddress> closed;
	if (SERVER_KNOBS->WORKER_HEALTH_REPORT_RECENT_DESTROYED_PEER) {
		for (const auto& address : CrustaceanFailureMonitor::current().recentlyParted()) {
			closed.push_back(toCrustacean(address));
		}
	}
	return closed;
}

std::vector<NetworkAddress> networkAddresses(CrustaceanWorkerAddresses addresses) {
	std::vector<NetworkAddress> result;
	std::transform(addresses.first,
	               addresses.first + addresses.count,
	               std::back_inserter(result),
	               crustaceanWorkerAddress);
	return result;
}

} // namespace

extern "C" {
uint64_t crustacean_worker_watch_peers(CrustaceanWorkerOutlook*, const CrustaceanWorkerLimits&, CrustaceanCompletion);
int32_t crustacean_worker_lives_in(CrustaceanReignItems<CrustaceanWorkerResident>,
                                   const CrustaceanAddress&,
                                   CrustaceanWorkerQuarter);

CrustaceanReignContact crustacean_worker_door_contact(const CrustaceanWorkerDoor* door) {
	return toCrustacean((*door)());
}
CrustaceanWorkerBearings crustacean_worker_outlook_bearings(const CrustaceanWorkerOutlook* outlook) {
	return outlook->bearings();
}
int32_t crustacean_worker_outlook_survey(const CrustaceanWorkerOutlook* outlook,
                                         void* receiver,
                                         void (*receive)(void* receiver, const CrustaceanWorkerRound&)) {
	return crustaceanAttempt([=] { outlook->survey(receiver, receive); });
}
void crustacean_worker_outlook_send(const CrustaceanWorkerOutlook* outlook,
                                    CrustaceanWorkerAddresses degraded,
                                    CrustaceanWorkerAddresses disconnected,
                                    CrustaceanWorkerAddresses recovered) {
	UpdateWorkerHealthRequest request;
	request.degradedPeers = networkAddresses(degraded);
	request.disconnectedPeers = networkAddresses(disconnected);
	request.recoveredPeers = networkAddresses(recovered);
	outlook->send(request);
}
CrustaceanOperation* crustacean_worker_outlook_changed(const CrustaceanWorkerOutlook* outlook) {
	return toOperation(outlook->changed());
}
void crustacean_worker_outlook_destroy(CrustaceanWorkerOutlook* outlook) {
	delete outlook;
}
}

CrustaceanWorkerBearings CrustaceanWorkerOutlook::bearings() const {
	return { int32_t(database->get().recoveryState), extensive->get(), controller->get().present() };
}

void CrustaceanWorkerOutlook::survey(void* receiver,
                                     void (*receive)(void* receiver, const CrustaceanWorkerRound&)) const {
	const Residents residents(database->get());
	const auto peers = measuredPeers();
	const auto closed = closedPeers();
	receive(receiver, { toCrustacean(worker), residents.listed(), peers, closed });
}

void CrustaceanWorkerOutlook::send(UpdateWorkerHealthRequest request) const {
	request.address = FlowTransport::transport().getLocalAddress();
	controller->get().get().updateWorkerHealth.send(request);
}

Future<Void> CrustaceanWorkerOutlook::changed() const {
	return controller->onChange() || database->onChange() || extensive->onChange();
}

bool crustaceanWorkerLivesIn(CrustaceanWorkerQuarter quarter, const NetworkAddress& address, const ServerDBInfo& info) {
	return crustacean_worker_lives_in(Residents(info).listed(), toCrustacean(address), quarter);
}

Future<Void> crustaceanWorkerWatchPeers(CrustaceanWorkerOutlook::Controller controller,
                                        NetworkAddressList worker,
                                        CrustaceanWorkerOutlook::Database database,
                                        Reference<AsyncVar<bool>> extensive) {
	const CrustaceanWorkerLimits limits{ SERVER_KNOBS->WORKER_HEALTH_MONITOR_INTERVAL,
		                                 SERVER_KNOBS->PEER_TIMEOUT_PERCENTAGE_DEGRADATION_THRESHOLD,
		                                 SERVER_KNOBS->PEER_LATENCY_DEGRADATION_PERCENTILE,
		                                 SERVER_KNOBS->PEER_LATENCY_DEGRADATION_THRESHOLD,
		                                 SERVER_KNOBS->PEER_LATENCY_DEGRADATION_PERCENTILE_SATELLITE,
		                                 SERVER_KNOBS->PEER_LATENCY_DEGRADATION_THRESHOLD_SATELLITE,
		                                 SERVER_KNOBS->PEER_LATENCY_CHECK_MIN_POPULATION,
		                                 SERVER_KNOBS->PEER_DEGRADATION_CONNECTION_FAILURE_COUNT,
		                                 SERVER_KNOBS->WORKER_HEALTH_REPORT_RECENT_DESTROYED_PEER };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_worker_watch_peers(
		    new CrustaceanWorkerOutlook(controller, worker, database, extensive), limits, completion);
	});
}
