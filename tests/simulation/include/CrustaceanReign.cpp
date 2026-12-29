#include "CrustaceanReign.h"
#include "CrustaceanMastership.h"
#include "CrustaceanClusterRecovery.h"
#include "CrustaceanWarden.h"
#include "fdbclient/Tenant.h"
#include "fdbclient/TenantManagement.actor.h"
#include "fdbserver/WaitFailure.h"
#include "flow/genericactors.actor.h"

namespace {

struct Palace {
	Palace(ClusterControllerData* cluster, ClusterControllerData::DBInfo* db, const ServerCoordinators& coordinators)
	  : cluster(*cluster), db(*db), coordinators(coordinators) {}

	static Palace& of(void* context) { return *static_cast<Palace*>(context); }

	CrustaceanOperation* recruit() {
		TraceEvent("CCWDB", cluster.id).log();
		successor = MasterInterface();
		actors = Future<Void>();
		TraceEvent("CCWDB", cluster.id).detail("Recruiting", "Master");
		return toOperation(crustaceanRecruitMaster(&cluster, &db, &successor));
	}

	void proclaim() const {
		const ServerDBInfo& former = db.serverInfo->get();
		ServerDBInfo info;
		info.master = master;
		info.id = deterministicRandom()->randomUniqueID();
		info.infoGeneration = ++db.dbInfoCount;
		info.masterLifetime = former.masterLifetime;
		++info.masterLifetime;
		info.clusterInterface = former.clusterInterface;
		info.distributor = former.distributor;
		info.ratekeeper = former.ratekeeper;
		info.blobManager = former.blobManager;
		info.blobMigrator = former.blobMigrator;
		info.consistencyScan = former.consistencyScan;
		info.latencyBandConfig = former.latencyBandConfig;
		info.myLocality = former.myLocality;
		info.client = ClientDBInfo();
		info.client.encryptKeyProxy = former.client.encryptKeyProxy;
		info.client.tenantMode = TenantAPI::tenantModeForClusterType(db.clusterType, db.config.tenantMode);
		info.client.clusterId = former.client.clusterId;
		info.client.clusterType = db.clusterType;
		info.client.metaclusterName = db.metaclusterName;
		TraceEvent("CCWDB", cluster.id)
		    .detail("NewMaster", info.master.id().toString())
		    .detail("Lifetime", info.masterLifetime.toString())
		    .detail("ChangeID", info.id);
		db.serverInfo->set(info);
	}

	void enthrone() {
		master = successor;
		db.masterRegistrationCount = 0;
		db.recoveryStalled = false;
		proclaim();
		respite = delay(SERVER_KNOBS->MASTER_SPIN_DELAY);
		TraceEvent("CCWDB", cluster.id).detail("Watching", master.id());
		const ServerDBInfo& info = db.serverInfo->get();
		db.recoveryData = makeReference<ClusterRecoveryData>(&cluster,
		                                                     db.serverInfo,
		                                                     info.master,
		                                                     info.masterLifetime,
		                                                     coordinators,
		                                                     info.clusterInterface,
		                                                     ""_sr,
		                                                     addActor,
		                                                     db.forceRecovery);
		actors = actorCollection(db.recoveryData->addActor.getFuture());
		recovery = crustaceanRecover(db.recoveryData);
	}

	CrustaceanOperation* dispatch() {
		auto requests = db.serverInfo->get().clusterInterface.notifyBackupWorkerDone.getFuture();
		return toOperation(map(waitAndForward(requests), [this](const BackupWorkerDoneRequest& received) {
			request = received;
			return Void();
		}));
	}

	void acknowledge() {
		auto& data = *db.recoveryData;
		if (data.logSystem.isValid() && data.logSystem->removeBackupWorker(request)) {
			data.registrationTrigger.trigger();
		}
		++data.backupWorkerDoneRequests;
		request.reply.send(Void());
		TraceEvent(SevDebug, "BackupWorkerDoneRequest", cluster.id).log();
		request = BackupWorkerDoneRequest();
	}

	void noteLoss() const {
		TraceEvent(SevWarn, "DetectedFailedRecovery", cluster.id).detail("OldMaster", master.id());
	}

	void noteFailure(int32_t code) const {
		TraceEvent("CCWDB", cluster.id).errorUnsuppressed(Error::fromCode(code)).detail("Master", master.id());
	}

	CrustaceanOperation* settleActors() const {
		return toOperation(db.recoveryData.isValid() ? delay(0.0) : Future<Void>(Void()));
	}

	void clearActors() {
		while (!addActor.isEmpty()) {
			addActor.getFuture().pop();
		}
	}

	void dismissRequests() const {
		if (cluster.outstandingRemoteRequestChecker.isValid()) {
			cluster.outstandingRemoteRequestChecker.cancel();
		}
		if (cluster.outstandingRequestChecker.isValid()) {
			cluster.outstandingRequestChecker.cancel();
		}
	}

	ClusterControllerData& cluster;
	ClusterControllerData::DBInfo& db;
	ServerCoordinators coordinators;
	MasterInterface master;
	PromiseStream<Future<Void>> addActor;
	Future<Void> recovery;
	MasterInterface successor;
	Future<Void> actors, respite;
	BackupWorkerDoneRequest request;
};

} // namespace

Future<Void> crustaceanReign(ClusterControllerData* cluster,
                             ClusterControllerData::DBInfo* db,
                             ServerCoordinators coordinators) {
	const CrustaceanPalace palace{
		new Palace(cluster, db, coordinators),
		{ cluster->id.first(), cluster->id.second() },
		[](void* context) { return Palace::of(context).recruit(); },
		[](void* context) { return crustaceanAttempt([&] { Palace::of(context).enthrone(); }); },
		[](void* context) { CrustaceanWarden::of(Palace::of(context).cluster).noteRecovery(); },
		[](void* context) { return toOperation(Palace::of(context).recovery); },
		[](void* context) -> int32_t { return Palace::of(context).db.masterRegistrationCount != 0; },
		[](void* context, double reaction, double slope) {
		    const Palace& palace = Palace::of(context);
		    return toOperation(waitFailureClient(palace.master.waitFailure, reaction, slope) ||
		                       palace.db.forceMasterFailure.onTrigger());
		},
		[](void* context) { return toOperation(Palace::of(context).db.serverInfo->onChange()); },
		[](void* context) { return Palace::of(context).dispatch(); },
		[](void* context) { return crustaceanAttempt([&] { Palace::of(context).acknowledge(); }); },
		[](void* context) { return toOperation(Palace::of(context).actors); },
		[](void* context) -> int32_t { return Palace::of(context).cluster.shouldCommitSuicide; },
		[](void* context) { Palace::of(context).noteLoss(); },
		[](void* context, int32_t code) { Palace::of(context).noteFailure(code); },
		[](void* context) { Palace::of(context).recovery.cancel(); },
		[](void* context) { return Palace::of(context).settleActors(); },
		[](void* context) { Palace::of(context).clearActors(); },
		[](void* context) { return toOperation(Palace::of(context).respite); },
		[](void* context) { Palace::of(context).dismissRequests(); },
		[](void* context) { delete &Palace::of(context); },
		{ SERVER_KNOBS->MASTER_FAILURE_REACTION_TIME,
		  SERVER_KNOBS->MASTER_FAILURE_SLOPE_DURING_RECOVERY,
		  double(SERVER_KNOBS->SECONDS_BEFORE_NO_FAILURE_DELAY),
		  SERVER_KNOBS->ATTEMPT_RECRUITMENT_DELAY },
	};
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_endure(palace, completion); });
}
