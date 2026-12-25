#include "CrustaceanBroadcast.h"
#include "fdbserver/ClusterRecovery.actor.h"
#include "flow/genericactors.actor.h"

namespace {

struct Gazette {
	explicit Gazette(ClusterControllerData* cluster) : cluster(*cluster) {}

	static Gazette& of(void* context) { return *static_cast<Gazette*>(context); }

	void listen() {
		revision = cluster.db.serverInfo->onChange();
		subscription = cluster.updateDBInfo.onTrigger();
	}

	void address(const std::vector<Endpoint>& readers) {
		request = UpdateServerDBInfoRequest();
		request.broadcastInfo = readers;
		cluster.updateDBInfoEndpoints.clear();
		cluster.removedDBInfoEndpoints.clear();
	}

	void addressEveryone() {
		std::vector<Endpoint> readers;
		for (const auto& [process, worker] : cluster.id_worker) {
			readers.push_back(worker.details.interf.updateServerDBInfo.getEndpoint());
		}
		address(readers);
	}

	void addressSubscribers() {
		for (const auto& removed : cluster.removedDBInfoEndpoints) {
			cluster.updateDBInfoEndpoints.erase(removed);
		}
		address(std::vector<Endpoint>(cluster.updateDBInfoEndpoints.begin(), cluster.updateDBInfoEndpoints.end()));
	}

	CrustaceanOperation* send() {
		request.serializedDbInfo =
		    BinaryWriter::toValue(cluster.db.serverInfo->get(), AssumeVersion(g_network->protocolVersion()));
		TraceEvent("DBInfoStartBroadcast", cluster.id)
		    .detail("MasterLifetime", cluster.db.serverInfo->get().masterLifetime.toString());
		auto sent = broadcastDBInfoRequest(request, SERVER_KNOBS->DBINFO_SEND_AMOUNT, Optional<Endpoint>(), false);
		return toOperation(map(sent, [this](const std::vector<Endpoint>& notUpdated) -> int64_t {
			missed = notUpdated;
			return missed.size();
		}));
	}

	void resubscribe(const std::vector<Endpoint>& readers) {
		cluster.updateDBInfoEndpoints.insert(readers.begin(), readers.end());
	}

	ClusterControllerData& cluster;
	UpdateServerDBInfoRequest request;
	std::vector<Endpoint> missed;
	Future<Void> revision, subscription;
};

} // namespace

Future<Void> crustaceanBroadcastInfo(ClusterControllerData* cluster) {
	const CrustaceanNewsroom newsroom{
		new Gazette(cluster),
		{ cluster->id.first(), cluster->id.second() },
		[](void* context) { Gazette::of(context).listen(); },
		[](void* context) { return toOperation(Gazette::of(context).revision); },
		[](void* context) { return toOperation(Gazette::of(context).subscription); },
		[](void* context) { Gazette::of(context).addressEveryone(); },
		[](void* context) { Gazette::of(context).addressSubscribers(); },
		[](void* context) { return Gazette::of(context).send(); },
		[](void* context) { Gazette::of(context).resubscribe(Gazette::of(context).missed); },
		[](void* context) { Gazette::of(context).resubscribe(Gazette::of(context).request.broadcastInfo); },
		[](void* context) { Gazette::of(context).cluster.updateDBInfo.trigger(); },
		[](void* context) { delete &Gazette::of(context); },
		SERVER_KNOBS->DBINFO_BATCH_DELAY,
	};
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_run_press(newsroom, completion); });
}
