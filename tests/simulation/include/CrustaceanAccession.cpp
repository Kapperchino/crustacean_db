#include "CrustaceanAccession.h"
#include "fdbclient/Tenant.h"
#include "fdbclient/TenantManagement.actor.h"
#include "fdbserver/ClusterRecovery.actor.h"

void checkOutstandingRequests(ClusterControllerData*);

namespace {

struct Chancery {
	static Chancery& of(void* context) { return *static_cast<Chancery*>(context); }

	void acknowledge() {
		request.reply.send(Void());
		TraceEvent("MasterRegistrationReceived", cluster.id)
		    .detail("MasterId", request.id)
		    .detail("Master", request.mi.toString())
		    .detail("Tlogs", describe(request.logSystemConfig.tLogs))
		    .detail("Resolvers", request.resolvers.size())
		    .detail("RecoveryState", (int)request.recoveryState)
		    .detail("RegistrationCount", request.registrationCount)
		    .detail("CommitProxies", request.commitProxies.size())
		    .detail("GrvProxies", request.grvProxies.size())
		    .detail("RecoveryCount", request.recoveryCount)
		    .detail("Stalled", request.recoveryStalled)
		    .detail("OldestBackupEpoch", request.logSystemConfig.oldestBackupEpoch);
	}

	CrustaceanReignTenure known() const {
		const UID master = db.serverInfo->get().master.id();
		return { { master.first(), master.second() }, db.masterRegistrationCount };
	}

	void turnAway() const {
		TraceEvent("MasterRegistrationNotFound", cluster.id)
		    .detail("MasterId", request.id)
		    .detail("ExistingId", db.serverInfo->get().master.id())
		    .detail("RegCount", request.registrationCount)
		    .detail("ExistingRegCount", db.masterRegistrationCount);
	}

	void countGenerations() {
		const bool recovered = request.recoveryState == RecoveryState::FULLY_RECOVERED;
		db.unfinishedRecoveries = recovered ? 0 : db.unfinishedRecoveries;
		db.logGenerations = recovered ? 0 : request.logSystemConfig.oldTLogs.size();
	}

	void record() {
		db.masterRegistrationCount = request.registrationCount;
		db.recoveryStalled = request.recoveryStalled;
	}

	void configure(bool committed) {
		db.config = request.configuration.get();
		if (committed) {
			cluster.gotFullyRecoveredConfig = true;
			db.fullyRecoveredConfig = request.configuration.get();
			for (auto& [process, worker] : cluster.id_worker) {
				reviewExclusion(worker);
			}
		}
	}

	void draft() { info = db.serverInfo->get(); }

	void reviewExclusion(WorkerInfo& worker) const {
		const auto& interf = worker.details.interf;
		const bool excluded = db.fullyRecoveredConfig.isExcludedServer(interf.addresses(), interf.locality);
		if (worker.priorityInfo.isExcluded != excluded) {
			worker.priorityInfo.isExcluded = excluded;
			if (!worker.reply.isSet()) {
				worker.reply.send(RegisterWorkerReply(worker.details.processClass, worker.priorityInfo));
			}
		}
	}

	bool stageDiffers() const { return info.recoveryState != request.recoveryState; }
	void amendStage() { info.recoveryState = request.recoveryState; }

	bool priorLogServersDiffer() const { return info.priorCommittedLogServers != request.priorCommittedLogServers; }
	void amendPriorLogServers() { info.priorCommittedLogServers = request.priorCommittedLogServers; }

	bool clientsDiffer() const {
		const ClientDBInfo& client = db.clientInfo->get();
		return client.commitProxies != request.commitProxies || client.grvProxies != request.grvProxies ||
		       client.tenantMode != db.config.tenantMode ||
		       client.clusterId != db.serverInfo->get().client.clusterId || client.clusterType != db.clusterType ||
		       client.metaclusterName != db.metaclusterName;
	}

	void announceClients() const {
		const ClientDBInfo& client = db.clientInfo->get();
		TraceEvent("PublishNewClientInfo", cluster.id)
		    .detail("Master", info.master.id())
		    .detail("GrvProxies", client.grvProxies)
		    .detail("ReqGrvProxies", request.grvProxies)
		    .detail("CommitProxies", client.commitProxies)
		    .detail("GlobalConfigHistorySize", client.history.size())
		    .detail("ReqCPs", request.commitProxies)
		    .detail("TenantMode", client.tenantMode.toString())
		    .detail("ReqTenantMode", db.config.tenantMode.toString())
		    .detail("ClusterId", db.serverInfo->get().client.clusterId)
		    .detail("ClientClusterId", client.clusterId)
		    .detail("ClusterType", client.clusterType)
		    .detail("ReqClusterType", db.clusterType)
		    .detail("MetaclusterName", client.metaclusterName)
		    .detail("ReqMetaclusterName", db.metaclusterName);
	}

	void amendClients() {
		announceClients();
		ClientDBInfo client;
		client.encryptKeyProxy = db.serverInfo->get().client.encryptKeyProxy;
		client.id = deterministicRandom()->randomUniqueID();
		client.commitProxies = request.commitProxies;
		client.grvProxies = request.grvProxies;
		client.history = db.clientInfo->get().history;
		client.tenantMode = TenantAPI::tenantModeForClusterType(db.clusterType, db.config.tenantMode);
		client.clusterId = db.serverInfo->get().client.clusterId;
		client.clusterType = db.clusterType;
		client.metaclusterName = db.metaclusterName;
		db.clientInfo->set(client);
		info.client = db.clientInfo->get();
	}

	bool logSystemDiffers() const { return !info.logSystemConfig.isEqual(request.logSystemConfig); }
	void amendLogSystem() { info.logSystemConfig = request.logSystemConfig; }

	bool resolversDiffer() const { return info.resolvers != request.resolvers; }
	void amendResolvers() { info.resolvers = request.resolvers; }

	bool recoveryCountDiffers() const { return info.recoveryCount != request.recoveryCount; }
	void amendRecoveryCount() { info.recoveryCount = request.recoveryCount; }

	struct Field {
		bool (Chancery::*differs)() const;
		void (Chancery::*amend)();
	};

	static constexpr Field fields[] = {
		{ &Chancery::stageDiffers, &Chancery::amendStage },
		{ &Chancery::priorLogServersDiffer, &Chancery::amendPriorLogServers },
		{ &Chancery::clientsDiffer, &Chancery::amendClients },
		{ &Chancery::logSystemDiffers, &Chancery::amendLogSystem },
		{ &Chancery::resolversDiffer, &Chancery::amendResolvers },
		{ &Chancery::recoveryCountDiffers, &Chancery::amendRecoveryCount },
	};

	void publish() {
		info.id = deterministicRandom()->randomUniqueID();
		info.infoGeneration = ++db.dbInfoCount;
		db.serverInfo->set(info);
	}

	ClusterControllerData& cluster;
	ClusterControllerData::DBInfo& db;
	const RegisterMasterRequest& request;
	ServerDBInfo info{};
};

} // namespace

void crustaceanRegisterMaster(ClusterControllerData* cluster, const RegisterMasterRequest& request) {
	Chancery chancery{ *cluster, cluster->db, request };
	const CrustaceanChancery raw{
		&chancery,
		[](void* context) { Chancery::of(context).acknowledge(); },
		[](void* context) { return Chancery::of(context).known(); },
		[](void* context) { Chancery::of(context).turnAway(); },
		[](void* context) { Chancery::of(context).countGenerations(); },
		[](void* context) { Chancery::of(context).record(); },
		[](void* context, int32_t committed) { Chancery::of(context).configure(committed); },
		[](void* context) { Chancery::of(context).draft(); },
		[](void* context, int32_t field) -> int32_t {
		    const Chancery& chancery = Chancery::of(context);
		    return (chancery.*Chancery::fields[field].differs)();
		},
		[](void* context, int32_t field) {
		    Chancery& chancery = Chancery::of(context);
		    (chancery.*Chancery::fields[field].amend)();
		},
		[](void* context) { Chancery::of(context).publish(); },
		[](void* context) { checkOutstandingRequests(&Chancery::of(context).cluster); },
	};
	demand(crustacean_register_master(raw,
	                                  { { { request.id.first(), request.id.second() }, request.registrationCount },
	                                    int32_t(request.recoveryState),
	                                    request.logSystemConfig.oldTLogs.size(),
	                                    request.configuration.present() }));
}
