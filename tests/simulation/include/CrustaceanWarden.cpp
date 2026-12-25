#include "CrustaceanWarden.h"
#include "fdbserver/ClusterRecovery.actor.h"

void checkOutstandingRequests(ClusterControllerData*);

namespace {

using Addresses = std::vector<CrustaceanAddress>;

Addresses toCrustacean(const std::vector<NetworkAddress>& addresses) {
	Addresses result;
	for (const auto& address : addresses) {
		result.push_back(toCrustacean(address));
	}
	return result;
}

void append(Addresses& all, const NetworkAddressList& addresses) {
	all.push_back(toCrustacean(addresses.address));
	if (addresses.secondaryAddress.present()) {
		all.push_back(toCrustacean(addresses.secondaryAddress.get()));
	}
}

template <class Interface>
void append(Addresses& all, const std::vector<OptionalInterface<Interface>>& interfaces) {
	for (const auto& optional : interfaces) {
		if (optional.present()) {
			append(all, optional.interf().addresses());
		}
	}
}

template <class Interface>
void append(Addresses& all, const std::vector<Interface>& interfaces) {
	for (const auto& interf : interfaces) {
		append(all, interf.addresses());
	}
}

CrustaceanRounds rounds() {
	const double interval = SERVER_KNOBS->CC_WORKER_HEALTH_CHECKING_INTERVAL;
	return { interval,
		     SERVER_KNOBS->INITIAL_UPDATE_CROSS_DC_INFO_DELAY,
		     SERVER_KNOBS->CHECK_REMOTE_HEALTH_INTERVAL,
		     std::max<int>(interval / FLOW_KNOBS->LOW_PRIORITY_MAX_DELAY, FLOW_KNOBS->LOW_PRIORITY_DELAY_COUNT) };
}

} // namespace

CrustaceanWarden& CrustaceanWarden::of(ClusterControllerData& cluster) {
	if (!cluster.warden) {
		cluster.warden = std::make_shared<CrustaceanWarden>(cluster);
	}
	return *cluster.warden;
}

CrustaceanWarden::CrustaceanWarden(ClusterControllerData& cluster)
  : cluster(cluster), warden(crustacean_warden_create()) {}

CrustaceanWarden::~CrustaceanWarden() {
	crustacean_warden_drop(warden);
}

void CrustaceanWarden::record(const UpdateWorkerHealthRequest& request) {
	const auto degraded = toCrustacean(request.degradedPeers);
	const auto disconnected = toCrustacean(request.disconnectedPeers);
	const auto recovered = toCrustacean(request.recoveredPeers);
	crustacean_warden_record(warden, { toCrustacean(request.address), degraded, disconnected, recovered }, now());
}

void CrustaceanWarden::noteRecovery() {
	crustacean_warden_note_recovery(warden, now());
}

bool CrustaceanWarden::excludes(const NetworkAddressList& server) const {
	Addresses addresses;
	append(addresses, server);
	return crustacean_warden_excludes(warden, addresses);
}

bool CrustaceanWarden::remoteIsHealthy() const {
	const bool assumed = !SERVER_KNOBS->CC_ENABLE_WORKER_HEALTH_MONITOR || machineStartTime() == 0 ||
	                     now() - machineStartTime() < SERVER_KNOBS->INITIAL_UPDATE_CROSS_DC_INFO_DELAY;
	bool healthy = true;
	if (!assumed) {
		survey([&](const CrustaceanSurroundings& surroundings) {
			healthy = crustacean_warden_remote_is_healthy(warden, surroundings);
		});
	}
	return healthy;
}

template <class Visit>
void CrustaceanWarden::survey(Visit visit) const {
	const ServerDBInfo& info = cluster.db.serverInfo->get();
	const Reference<ClusterRecoveryData> recovery = cluster.db.recoveryData;
	const auto system = recovery.isValid() && recovery->logSystem.isValid() ? recovery->logSystem->getLogSystemConfig()
	                                                                        : info.logSystemConfig;
	Addresses core, satelliteLogs, remoteRouters, satellites, remote;
	if (info.master.locality.processId().present()) {
		append(core, info.master.addresses());
	}
	append(core, info.client.grvProxies);
	append(core, info.client.commitProxies);
	append(core, info.resolvers);
	for (const auto& set : system.tLogs) {
		if (set.isLocal) {
			append(set.locality == tagLocalitySatellite ? satelliteLogs : core, set.tLogs);
		} else {
			append(remoteRouters, set.logRouters);
		}
	}
	if (SERVER_KNOBS->GRAY_FAILURE_ENABLE_TLOG_RECOVERY_MONITORING && recovery.isValid() &&
	    recovery->recoveryState < RecoveryState::ACCEPTING_COMMITS) {
		append(core, recovery->primaryRecruitment.tLogs);
		append(satelliteLogs, recovery->primaryRecruitment.satelliteTLogs);
	}
	for (const auto& set : info.logSystemConfig.tLogs) {
		if (set.isLocal && set.locality == tagLocalitySatellite) {
			append(satellites, set.tLogs);
		} else if (!set.isLocal && set.locality != tagLocalitySatellite) {
			append(remote, set.tLogs);
			append(remote, set.logRouters);
		}
	}
	const auto controller = cluster.id_worker.find(cluster.clusterControllerProcessId);
	const bool withdrawn = controller != cluster.id_worker.end() && controller->second.priorityInfo.isExcluded;
	visit(CrustaceanSurroundings{
	    core, satelliteLogs, remoteRouters, satellites, remote, cluster.db.config.usableRegions, withdrawn });
}

CrustaceanLimits CrustaceanWarden::limits() const {
	const double upTime = now() - machineStartTime();
	return { SERVER_KNOBS->CC_DEGRADED_LINK_EXPIRATION_INTERVAL,
		     SERVER_KNOBS->CC_MIN_DEGRADATION_INTERVAL,
		     SERVER_KNOBS->CC_TRACKING_HEALTH_RECOVERY_INTERVAL,
		     upTime,
		     SERVER_KNOBS->CC_DEGRADED_PEER_DEGREE_TO_EXCLUDE_MIN,
		     SERVER_KNOBS->CC_DEGRADED_PEER_DEGREE_TO_EXCLUDE,
		     SERVER_KNOBS->CC_ENABLE_ENTIRE_SATELLITE_MONITORING,
		     SERVER_KNOBS->CC_SATELLITE_DEGRADATION_MIN_COMPLAINER,
		     SERVER_KNOBS->CC_SATELLITE_DEGRADATION_MIN_BAD_SERVER,
		     SERVER_KNOBS->CC_ENABLE_REMOTE_LOG_ROUTER_MONITORING,
		     SERVER_KNOBS->CC_MAX_EXCLUSION_DUE_TO_HEALTH,
		     SERVER_KNOBS->CC_FAILOVER_DUE_TO_HEALTH_MIN_DEGRADATION,
		     SERVER_KNOBS->CC_FAILOVER_DUE_TO_HEALTH_MAX_DEGRADATION,
		     SERVER_KNOBS->CC_MAX_HEALTH_RECOVERY_COUNT,
		     SERVER_KNOBS->CC_INVALIDATE_EXCLUDED_PROCESSES,
		     SERVER_KNOBS->CC_HEALTH_TRIGGER_RECOVERY,
		     SERVER_KNOBS->CC_HEALTH_TRIGGER_FAILOVER &&
		         upTime > SERVER_KNOBS->INITIAL_UPDATE_CROSS_DC_INFO_DELAY };
}

void CrustaceanWarden::failOver() {
	const auto& regions = cluster.db.config.regions;
	const auto remote =
	    regions[0].dcId == cluster.clusterControllerDcId.get() ? regions[1].dcId : regions[0].dcId;
	cluster.desiredDcIds.set(std::vector<Optional<Key>>{ remote, cluster.clusterControllerDcId });
}

CrustaceanReignStation CrustaceanWarden::station() {
	return { this,
		     [](void* self) -> int32_t {
			     return !static_cast<CrustaceanWarden*>(self)->cluster.goodRecruitmentTime.isReady();
		     },
		     [](void* context, void* receiver, void (*receive)(void*, const CrustaceanBriefing&)) {
			     const auto self = static_cast<CrustaceanWarden*>(context);
			     self->survey([&](const CrustaceanSurroundings& surroundings) {
				     receive(receiver, { surroundings, self->limits() });
			     });
		     },
		     [](void* self) { checkOutstandingRequests(&static_cast<CrustaceanWarden*>(self)->cluster); },
		     [](void* self) { static_cast<CrustaceanWarden*>(self)->cluster.db.forceMasterFailure.trigger(); },
		     [](void* self) {
			     return crustaceanAttempt([&] { static_cast<CrustaceanWarden*>(self)->failOver(); });
		     } };
}

Future<Void> CrustaceanWarden::watchWorkers() {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_warden_watch_workers(warden, station(), rounds(), completion);
	});
}

Future<Void> CrustaceanWarden::watchRemote() {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_warden_watch_remote(warden, station(), rounds(), completion);
	});
}
