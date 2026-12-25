#include "CrustaceanMastership.h"
#include "fdbserver/ClusterRecovery.actor.h"
#include "flow/genericactors.actor.h"

namespace {

struct Court {
	static Court& of(void* context) { return *static_cast<Court*>(context); }

	CrustaceanNominee nominate() {
		try {
			std::map<Optional<Standalone<StringRef>>, int> used;
			used[cluster.clusterControllerProcessId]++;
			nominee = cluster
			              .getWorkerForRoleInDatacenter(cluster.clusterControllerDcId,
			                                            ProcessClass::Master,
			                                            ProcessClass::NeverAssign,
			                                            db.config,
			                                            used)
			              .worker;
			return { error_code_success,
				     nominee.processClass.machineClassFitness(ProcessClass::Master),
				     nominee.interf.locality.processId() == cluster.clusterControllerProcessId };
		} catch (Error& e) {
			return { e.code(), 0, 0 };
		}
	}

	CrustaceanOperation* summon() {
		RecruitMasterRequest request;
		request.lifetime = db.serverInfo->get().masterLifetime;
		request.forceRecovery = db.forceRecovery;
		cluster.masterProcessId = nominee.interf.locality.processId();
		cluster.db.unfinishedRecoveries++;
		reply = nominee.interf.master.tryGetReply(request);
		return toOperation(
		    map(reply, [](const ErrorOr<MasterInterface>& reply) -> int64_t { return reply.present(); }));
	}

	void crown() const {
		master = reply.get().get();
		TraceEvent("RecruitNewMaster", cluster.id).detail("Recruited", master.id());
		TraceEvent("RecruitedMasterWorker", cluster.id)
		    .detail("Address", master.address())
		    .trackLatest(cluster.recruitedMasterWorkerEventHolder->trackingKey);
	}

	ClusterControllerData& cluster;
	ClusterControllerData::DBInfo& db;
	MasterInterface& master;
	WorkerDetails nominee;
	Future<ErrorOr<MasterInterface>> reply;
};

} // namespace

Future<Void> crustaceanRecruitMaster(ClusterControllerData* cluster,
                                     ClusterControllerData::DBInfo* db,
                                     MasterInterface* master) {
	const CrustaceanThrone throne{
		new Court{ *cluster, *db, *master },
		{ cluster->id.first(), cluster->id.second() },
		[](void* context) -> int32_t { return !Court::of(context).cluster.goodRecruitmentTime.isReady(); },
		[](void* context) { return Court::of(context).nominate(); },
		[](void* context) { return Court::of(context).summon(); },
		[](void* context) { return toOperation(Court::of(context).db.forceMasterFailure.onTrigger()); },
		[](void* context) { Court::of(context).crown(); },
		[](void* context) { delete &Court::of(context); },
		SERVER_KNOBS->EXPECTED_MASTER_FITNESS,
		SERVER_KNOBS->ATTEMPT_RECRUITMENT_DELAY,
		SERVER_KNOBS->MASTER_SPIN_DELAY,
	};
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_settle_mastership(throne, completion); });
}
