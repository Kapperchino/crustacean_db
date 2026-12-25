#include "CrustaceanLag.h"
#include "fdbserver/ClusterRecovery.actor.h"
#include "flow/genericactors.actor.h"

void checkOutstandingRequests(ClusterControllerData* self);

namespace {

using ReceiveLandscape = void (*)(void*, const CrustaceanLandscape&);

struct Gauge {
	CrustaceanOperation* measure() {
		reply = brokenPromiseToNever(log.get().getQueuingMetrics.getReply(TLogQueuingMetricsRequest()));
		return toOperation(map(reply, [](const TLogQueuingMetricsReply& metrics) -> int64_t { return metrics.v; }));
	}

	Optional<TLogInterface> log;
	Future<TLogQueuingMetricsReply> reply;
};

struct Surveyor {
	explicit Surveyor(ClusterControllerData* cluster) : cluster(*cluster) {}

	static Surveyor& of(void* context) { return *static_cast<Surveyor*>(context); }

	const std::vector<TLogSet>& logSets() const { return cluster.db.serverInfo->get().logSystemConfig.tLogs; }

	std::vector<CrustaceanSighting> sightings() const {
		std::vector<CrustaceanSighting> sightings;
		for (size_t set = 0; set < logSets().size(); set++) {
			const TLogSet& logSet = logSets()[set];
			const auto& logs = logSet.tLogs;
			const auto present = std::find_if(logs.begin(), logs.end(), [](const auto& log) { return log.present(); });
			if (present != logs.end() && !(logSet.isLocal && logSet.locality == tagLocalitySatellite)) {
				sightings.push_back({ { set, size_t(present - logs.begin()) }, !logSet.isLocal });
			}
		}
		return sightings;
	}

	Optional<TLogInterface> chosen(const CrustaceanLogIndex* index) const {
		return index ? logSets()[index->set].tLogs[index->log].interf() : Optional<TLogInterface>();
	}

	void engage(const CrustaceanLogIndex* here, const CrustaceanLogIndex* there) {
		primary.log.reset();
		remote.log.reset();
		primary.log = chosen(here);
		remote.log = chosen(there);
		if (here && there) {
			change = cluster.db.serverInfo->onChange();
		}
	}

	void publish(int64_t difference) {
		cluster.versionDifferenceUpdated = true;
		cluster.datacenterVersionDifference = difference;
	}

	ClusterControllerData& cluster;
	Gauge primary, remote;
	Future<Void> change;
};

} // namespace

Future<Void> crustaceanTrackLag(ClusterControllerData* cluster) {
	const CrustaceanReignRegions regions{
		new Surveyor(cluster),
		{ cluster->id.first(), cluster->id.second() },
		[](void* context, void* receiver, ReceiveLandscape receive) {
		    const Surveyor& surveyor = Surveyor::of(context);
		    receive(receiver,
		            { int32_t(surveyor.cluster.db.serverInfo->get().recoveryState),
		              surveyor.cluster.db.config.usableRegions == 1,
		              surveyor.sightings() });
		},
		[](void* context) { return toOperation(Surveyor::of(context).cluster.db.serverInfo->onChange()); },
		[](void* context, const CrustaceanLogIndex* primary, const CrustaceanLogIndex* remote) {
		    Surveyor::of(context).engage(primary, remote);
		},
		[](void* context) { return toOperation(Surveyor::of(context).change); },
		[](void* context) { return Surveyor::of(context).primary.measure(); },
		[](void* context) { return Surveyor::of(context).remote.measure(); },
		[](void* context) { Surveyor::of(context).cluster.versionDifferenceUpdated = false; },
		[](void* context, int64_t difference) { Surveyor::of(context).publish(difference); },
		[](void* context) { checkOutstandingRequests(&Surveyor::of(context).cluster); },
		[](void* context) { delete &Surveyor::of(context); },
		SERVER_KNOBS->VERSION_LAG_METRIC_INTERVAL,
		SERVER_KNOBS->CLUSTER_CONTROLLER_LOGGING_DELAY,
		SERVER_KNOBS->MAX_VERSION_DIFFERENCE,
	};
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_track_lag(regions, completion); });
}
