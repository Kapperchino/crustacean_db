#include "CrustaceanReview.h"
#include "CrustaceanDocket.h"
#include "fdbserver/ClusterRecovery.actor.h"

void checkBetterSingletons(ClusterControllerData* self);

namespace {

ClusterControllerData& clusterOf(void* context) {
	return *static_cast<ClusterControllerData*>(context);
}

void reviewBlobWorkers(ClusterControllerData* cluster) {
	if (cluster->db.blobGranulesEnabled.get()) {
		crustaceanClearBlobWorkers(cluster);
	}
}

void reviewStall(ClusterControllerData* cluster) {
	cluster->checkRecoveryStalled();
}

void reviewMaster(ClusterControllerData* cluster) {
	if (cluster->betterMasterExists()) {
		cluster->db.forceMasterFailure.trigger();
		TraceEvent("MasterRegistrationKill", cluster->id)
		    .detail("MasterId", cluster->db.serverInfo->get().master.id());
	}
}

int32_t perform(void* context, int32_t duty) {
	static constexpr void (*duties[])(ClusterControllerData*) = {
		crustaceanClearPrimary, crustaceanClearStorage, reviewBlobWorkers,      checkBetterSingletons,
		reviewStall,            reviewMaster,           crustaceanClearRemote,
	};
	try {
		duties[duty](&clusterOf(context));
		return error_code_success;
	} catch (Error& e) {
		return e.code();
	}
}

} // namespace

Future<Void> crustaceanReview(ClusterControllerData* cluster) {
	const CrustaceanAgenda agenda{
		cluster,
		[](void* context) { return clusterOf(context).lastRecruitTime; },
		[](void* context) -> int32_t { return !clusterOf(context).goodRecruitmentTime.isReady(); },
		[](void* context) { return toOperation(clusterOf(context).goodRecruitmentTime); },
		perform,
		SERVER_KNOBS->CHECK_OUTSTANDING_INTERVAL,
		SERVER_KNOBS->SINGLETON_RECRUIT_BME_DELAY,
	};
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_review(agenda, completion); });
}

Future<Void> crustaceanReviewRemote(ClusterControllerData* cluster) {
	const CrustaceanAgenda agenda{
		cluster,
		[](void*) { return 0.0; },
		[](void* context) -> int32_t { return !clusterOf(context).goodRemoteRecruitmentTime.isReady(); },
		[](void* context) { return toOperation(clusterOf(context).goodRemoteRecruitmentTime); },
		perform,
		SERVER_KNOBS->CHECK_OUTSTANDING_INTERVAL,
		0.0,
	};
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_review_remote(agenda, completion); });
}
