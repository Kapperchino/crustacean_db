#include "CrustaceanRecruitment.h"
#include "CrustaceanLabels.h"
#include "CrustaceanWarden.h"
#include "fdbserver/ClusterRecovery.actor.h"
#include "fdbserver/SingletonRoles.h"

namespace {

uint64_t succeed(const CrustaceanOutcome& outcome) {
	if (outcome.state == CrustaceanState::Failed) {
		ASSERT(outcome.code != error_code_internal_error);
		throw toError(outcome);
	}
	return outcome.value;
}

std::vector<CrustaceanCount> toCounts(const CrustaceanRecruitment::Counts& counts) {
	std::vector<CrustaceanCount> result;
	for (const auto& [process, count] : counts) {
		result.push_back({ toLabel(process), count });
	}
	return result;
}

} // namespace

CrustaceanRecruitment::CrustaceanRecruitment(ClusterControllerData& cluster, const DatabaseConfiguration& configuration)
  : cluster(cluster), configuration(configuration) {
	for (const auto& region : configuration.regions) {
		regions.push_back(describe(region));
	}
}

void CrustaceanRecruitment::muster() {
	for (const auto& [process, info] : cluster.id_worker) {
		infos.push_back(&info);
		workers.push_back(describe(process, info));
	}
}

CrustaceanWorker CrustaceanRecruitment::describe(const Label& process, const WorkerInfo& info) {
	const auto& details = info.details;
	const auto addressList = details.interf.addresses();
	auto& locality = localities.emplace_back();
	for (const auto& [name, value] : details.interf.locality._data) {
		locality.push_back({ toCrustacean(name), toLabel(value) });
	}
	const UID id = details.interf.id();
	const auto reach = cluster.workerAvailable(info, true) ? 2 : cluster.workerAvailable(info, false) ? 1 : 0;
	const auto standing = configuration.isExcludedServer(addressList, details.interf.locality) ? 2
	                      : CrustaceanWarden::of(cluster).excludes(addressList)                      ? 1
	                                                                                           : 0;
#ifdef CRUSTACEAN_SHADOW
	for (int role = 0; role <= int(ProcessClass::NoRole); role++) {
		ASSERT(crustacean_fitness(details.processClass.classType(), role) ==
		       int(details.processClass.machineClassFitness(ProcessClass::ClusterRole(role))));
	}
#endif
	return { toLabel(process),
		     { id.first(), id.second() },
		     locality,
		     toCrustacean(addressList),
		     int32_t(details.processClass.classType()),
		     reach,
		     details.recoveredDiskFiles,
		     details.degraded,
		     standing,
		     cluster.isLongLivedStateless(process),
		     info.priorityInfo.isExcluded };
}

CrustaceanReignRegion CrustaceanRecruitment::describe(const RegionInfo& region) {
	auto& places = satellites.emplace_back();
	for (const auto& satellite : region.satellites) {
		places.push_back(
		    { toLabel(Label(satellite.dcId)), satellite.priority, satellite.satelliteDesiredTLogCount });
	}
	return { toLabel(Label(region.dcId)),
		     region.priority,
		     configuration.getDesiredSatelliteLogs(region.dcId),
		     { region.satelliteTLogReplicationFactor,
		       region.satelliteTLogUsableDcs,
		       text(region.satelliteTLogPolicy) },
		     { region.satelliteTLogReplicationFactorFallback,
		       region.satelliteTLogUsableDcsFallback,
		       text(region.satelliteTLogPolicyFallback) },
		     places };
}

CrustaceanReignLogSet CrustaceanRecruitment::describe(const TLogSet& set) {
	auto& logs = labels.emplace_back();
	auto& routers = labels.emplace_back();
	auto& backups = labels.emplace_back();
	for (const auto& log : set.tLogs) {
		logs.push_back(keep(log.present() ? log.interf().filteredLocality.processId() : Label()));
	}
	for (const auto& router : set.logRouters) {
		routers.push_back(keep(router.present() ? router.interf().filteredLocality.processId() : Label()));
	}
	for (const auto& backup : set.backupWorkers) {
		backups.push_back(keep(backup.present() ? backup.interf().locality.processId() : Label()));
	}
	const auto place = !set.isLocal ? 2 : set.locality == tagLocalitySatellite ? 1 : 0;
	return { place, text(set.tLogPolicy), logs, routers, backups };
}

CrustaceanScene CrustaceanRecruitment::scene() {
	const auto lag = !cluster.versionDifferenceUpdated                                           ? 0
	                 : cluster.datacenterVersionDifference < SERVER_KNOBS->MAX_VERSION_DIFFERENCE ? 1
	                                                                                              : 2;
	return { { cluster.id.first(), cluster.id.second() },
		     workers,
		     toLabel(cluster.clusterControllerProcessId),
		     toLabel(cluster.clusterControllerDcId),
		     toLabel(cluster.masterProcessId),
		     lag,
		     cluster.datacenterVersionDifference,
		     !cluster.goodRecruitmentTime.isReady(),
		     !cluster.goodRemoteRecruitmentTime.isReady(),
		     { { configuration.tLogReplicationFactor, configuration.getDesiredLogs(), text(configuration.tLogPolicy) },
		       { configuration.getRemoteTLogReplicationFactor(),
		         configuration.getDesiredRemoteLogs(),
		         text(configuration.getRemoteTLogPolicy()) },
		       text(configuration.storagePolicy),
		       configuration.getDesiredCommitProxies(),
		       configuration.getDesiredGrvProxies(),
		       configuration.getDesiredResolvers(),
		       configuration.desiredLogRouterCount,
		       configuration.backupWorkerEnabled,
		       configuration.usableRegions,
		       regions },
		     { SERVER_KNOBS->EXPECTED_TLOG_FITNESS,
		       SERVER_KNOBS->EXPECTED_LOG_ROUTER_FITNESS,
		       SERVER_KNOBS->EXPECTED_COMMIT_PROXY_FITNESS,
		       SERVER_KNOBS->EXPECTED_GRV_PROXY_FITNESS,
		       SERVER_KNOBS->EXPECTED_RESOLVER_FITNESS,
		       SERVER_KNOBS->POLICY_RATING_TESTS,
		       SERVER_KNOBS->POLICY_GENERATIONS },
		     this,
		     [](void* self, CrustaceanReignItems<CrustaceanKey> dataCenters) {
			     std::vector<Optional<Key>> order;
			     for (size_t i = 0; i < dataCenters.count; i++) {
				     order.push_back(toOptional(dataCenters.first[i]));
			     }
			     static_cast<CrustaceanRecruitment*>(self)->cluster.desiredDcIds.set(order);
		     },
		     [](void* context, CrustaceanPost post, size_t index) {
			     auto self = static_cast<CrustaceanRecruitment*>(context);
			     self->posts[size_t(post)].push_back(self->worker(index).interf);
		     } };
}

CrustaceanKey CrustaceanRecruitment::text(const std::string& contents) {
	return toCrustacean(StringRef(texts.emplace_back(contents)));
}

CrustaceanKey CrustaceanRecruitment::text(const Reference<IReplicationPolicy>& policy) {
	return policy.isValid() ? text(policy->info()) : CrustaceanKey{ nullptr, 0 };
}

CrustaceanKey CrustaceanRecruitment::keep(const Label& label) {
	return toLabel(kept.emplace_back(label));
}

std::vector<CrustaceanKey> CrustaceanRecruitment::preferred() const {
	return toLabels(cluster.desiredDcIds.get());
}

std::vector<int32_t> CrustaceanRecruitment::barriers(const std::vector<AddressExclusion>& exclusions) const {
	const std::set<AddressExclusion> excluded(exclusions.begin(), exclusions.end());
	std::vector<int32_t> result;
	for (const auto& info : infos) {
		const auto addressList = info->details.interf.addresses();
		const auto secondary = addressList.secondaryAddress;
		const int primaryBarrier = addressExcluded(excluded, addressList.address) ? 2 : 0;
		const int secondaryBarrier = secondary.present() && addressExcluded(excluded, secondary.get()) ? 1 : 0;
		result.push_back(primaryBarrier + secondaryBarrier);
	}
	return result;
}

const WorkerDetails& CrustaceanRecruitment::worker(uint64_t index) const {
	return infos[index]->details;
}

std::vector<WorkerInterface> CrustaceanRecruitment::hired(CrustaceanPost post) const {
	return posts[size_t(post)];
}

RecruitFromConfigurationReply CrustaceanRecruitment::place(const RecruitFromConfigurationRequest& request) {
	muster();
	const auto fallback = succeed(crustacean_place(scene(), { request.recruitSeedServers, request.maxOldLogRouters }));
	RecruitFromConfigurationReply reply;
	reply.dcId = regions.empty() ? Optional<Key>() : cluster.clusterControllerDcId;
	reply.satelliteFallback = fallback;
	reply.storageServers = hired(CrustaceanPost::Storage);
	reply.tLogs = hired(CrustaceanPost::Log);
	reply.satelliteTLogs = hired(CrustaceanPost::SatelliteLog);
	reply.oldLogRouters = hired(CrustaceanPost::OldLogRouter);
	reply.commitProxies = hired(CrustaceanPost::CommitProxy);
	reply.grvProxies = hired(CrustaceanPost::GrvProxy);
	reply.resolvers = hired(CrustaceanPost::Resolver);
	reply.backupWorkers = hired(CrustaceanPost::Backup);
	return reply;
}

RecruitRemoteFromConfigurationReply CrustaceanRecruitment::placeRemote(
    const RecruitRemoteFromConfigurationRequest& request) {
	muster();
	if (request.dbgId.present()) {
		TraceEvent(SevDebug, "FindRemoteWorkersForConf", request.dbgId.get())
		    .detail("RemoteDcId", request.dcId)
		    .detail("Configuration", request.configuration.toString())
		    .detail("Policy", request.configuration.getRemoteTLogPolicy()->name());
	}
	std::vector<std::array<uint64_t, 2>> passedOver;
	for (const auto& id : request.exclusionWorkerIds) {
		passedOver.push_back({ id.first(), id.second() });
	}
	succeed(crustacean_place_remote(scene(), { toLabel(request.dcId), request.logRouterCount, passedOver }));
	RecruitRemoteFromConfigurationReply reply;
	reply.remoteTLogs = hired(CrustaceanPost::Log);
	reply.logRouters = hired(CrustaceanPost::LogRouter);
	reply.dbgId = request.dbgId;
	if (request.dbgId.present()) {
		TraceEvent(SevDebug, "FindRemoteWorkersForConf_ReturnResult", request.dbgId.get())
		    .detail("RemoteDcId", request.dcId)
		    .detail("ResultRemoteLogs", reply.remoteTLogs.size());
	}
	return reply;
}

WorkerFitnessInfo CrustaceanRecruitment::recruit(const Label& dataCenter,
                                                 ProcessClass::ClusterRole role,
                                                 ProcessClass::Fitness unacceptable,
                                                 Counts& used,
                                                 const Counts& sharing,
                                                 bool steady) {
	muster();
	const auto usedCounts = toCounts(used);
	const auto sharingRanks = toCounts(sharing);
	const auto lead = crustacean_recruit(
	    scene(), { toLabel(dataCenter), role, unacceptable, steady, usedCounts, sharingRanks });
	const auto& details = worker(succeed(lead.outcome));
	used[details.interf.locality.processId()]++;
	return WorkerFitnessInfo(details, ProcessClass::Fitness(lead.fitness), lead.used);
}

ProcessClass::Fitness CrustaceanRecruitment::bestFitness(ProcessClass::ClusterRole role) {
	muster();
	return ProcessClass::Fitness(crustacean_best_fitness(workers, role, toLabel(cluster.clusterControllerDcId)));
}

WorkerDetails CrustaceanRecruitment::storageHost(const RecruitStorageRequest& request) {
	muster();
	const auto zones = toLabels(request.excludeMachines);
	const auto dataCenters = toLabels(request.includeDCs);
	const auto blocked = barriers(request.excludeAddresses);
	return worker(
	    succeed(crustacean_storage_host(workers, { zones, dataCenters, blocked, request.criticalRecruitment })));
}

WorkerDetails CrustaceanRecruitment::blobHost(const RecruitBlobWorkerRequest& request) {
	muster();
	const auto blocked = barriers(request.excludeAddresses);
	return worker(succeed(crustacean_blob_host(workers, toLabel(cluster.clusterControllerDcId), blocked)));
}

bool CrustaceanRecruitment::betterMasterExists() {
	const ServerDBInfo info = cluster.db.serverInfo->get();
	const bool established = info.recoveryState >= RecoveryState::ACCEPTING_COMMITS;
	if (established) {
		cluster.id_worker.try_emplace(cluster.clusterControllerProcessId);
		muster();
	}
	std::vector<CrustaceanReignLogSet> logSets;
	for (const auto& set : info.logSystemConfig.tLogs) {
		logSets.push_back(describe(set));
	}
	std::vector<CrustaceanKey> commitProxies, grvProxies, resolvers;
	for (const auto& proxy : info.client.commitProxies) {
		commitProxies.push_back(toLabel(proxy.processId));
	}
	for (const auto& proxy : info.client.grvProxies) {
		grvProxies.push_back(toLabel(proxy.processId));
	}
	for (const auto& resolver : info.resolvers) {
		resolvers.push_back(keep(resolver.locality.processId()));
	}
	const auto order = preferred();
	return succeed(crustacean_judge(scene(),
	                                { int32_t(info.recoveryState),
	                                  keep(info.master.locality.processId()),
	                                  established && configuration.isExcludedServer(info.master.addresses(),
	                                                                                info.master.locality),
	                                  CrustaceanWarden::of(cluster).remoteIsHealthy(),
	                                  logSets,
	                                  commitProxies,
	                                  grvProxies,
	                                  resolvers },
	                                order));
}

void CrustaceanRecruitment::relieveStall() {
	if (configuration.regions.size() > 1) {
		muster();
	}
	const auto order = preferred();
	succeed(crustacean_relieve_stall(scene(), int32_t(cluster.db.serverInfo->get().recoveryState), order));
}

template <class Interface>
CrustaceanChair CrustaceanRecruitment::describe(CrustaceanOffice office,
                                                const Optional<Interface>& holder,
                                                const Optional<UID>& recruit) {
	const UID held = holder.present() ? holder.get().id() : UID();
	const UID recruited = recruit.present() ? recruit.get() : UID();
	return { office,
		     holder.present(),
		     recruit.present(),
		     keep(holder.present() ? holder.get().locality.processId() : Label()),
		     { held.first(), held.second() },
		     { recruited.first(), recruited.second() } };
}

void CrustaceanRecruitment::replace(CrustaceanOffice office) {
	const ServerDBInfo& info = cluster.db.serverInfo->get();
	switch (office) {
	case CrustaceanOffice::Ratekeeper:
		return RatekeeperSingleton(info.ratekeeper).recruit(cluster);
	case CrustaceanOffice::DataDistributor:
		return DataDistributorSingleton(info.distributor).recruit(cluster);
	case CrustaceanOffice::ConsistencyScan:
		return ConsistencyScanSingleton(info.consistencyScan).recruit(cluster);
	case CrustaceanOffice::BlobManager:
		return BlobManagerSingleton(info.blobManager).recruit(cluster);
	case CrustaceanOffice::BlobMigrator:
		return BlobMigratorSingleton(info.blobMigrator).recruit(cluster);
	case CrustaceanOffice::EncryptKeyProxy:
		return EncryptKeyProxySingleton(info.client.encryptKeyProxy).recruit(cluster);
	}
}

void CrustaceanRecruitment::reshuffleSingletons() {
	muster();
	const ServerDBInfo info = cluster.db.serverInfo->get();
	std::vector<CrustaceanKey> staff;
	for (const auto& set : info.logSystemConfig.tLogs) {
		for (const auto& log : set.tLogs) {
			if (log.present()) {
				staff.push_back(keep(log.interf().filteredLocality.processId()));
			}
		}
	}
	for (const auto& proxy : info.client.commitProxies) {
		staff.push_back(toLabel(proxy.processId));
	}
	for (const auto& proxy : info.client.grvProxies) {
		staff.push_back(toLabel(proxy.processId));
	}
	for (const auto& resolver : info.resolvers) {
		staff.push_back(keep(resolver.locality.processId()));
	}
	std::vector<CrustaceanChair> chairs = {
		describe(CrustaceanOffice::Ratekeeper, info.ratekeeper, cluster.recruitingRatekeeperID),
		describe(CrustaceanOffice::DataDistributor, info.distributor, cluster.recruitingDistributorID),
		describe(CrustaceanOffice::ConsistencyScan, info.consistencyScan, cluster.recruitingConsistencyScanID)
	};
	if (cluster.db.blobGranulesEnabled.get()) {
		chairs.push_back(describe(CrustaceanOffice::BlobManager, info.blobManager, cluster.recruitingBlobManagerID));
		if (cluster.db.blobRestoreEnabled.get()) {
			chairs.push_back(
			    describe(CrustaceanOffice::BlobMigrator, info.blobMigrator, cluster.recruitingBlobMigratorID));
		}
	}
	if (configuration.encryptionAtRestMode.isEncryptionEnabled() || SERVER_KNOBS->ENABLE_REST_KMS_COMMUNICATION) {
		chairs.push_back(describe(
		    CrustaceanOffice::EncryptKeyProxy, info.client.encryptKeyProxy, cluster.recruitingEncryptKeyProxyID));
	}
	succeed(crustacean_reshuffle(
	    scene(), { staff, chairs, this, [](void* self, CrustaceanOffice office) {
		              static_cast<CrustaceanRecruitment*>(self)->replace(office);
	              } }));
}
