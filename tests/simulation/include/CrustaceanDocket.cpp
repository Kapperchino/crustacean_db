#include "CrustaceanDocket.h"
#include "fdbserver/ClusterRecovery.actor.h"

namespace {

enum Case : int32_t { Expired, Premature, Open };

struct Recruits {
	static int32_t question(const ClusterControllerData&, size_t) { return Open; }
	static void expire(ClusterControllerData&, size_t) {}

	template <class Info>
	static void announce(const char* recruitment, Info& info) {
		if (info.dbgId.present()) {
			TraceEvent(recruitment, info.dbgId.get()).detail("Request", info.req.configuration.toString());
		}
		info.waitForCompletion.trigger();
	}
};

struct Primary : Recruits {
	static constexpr int32_t kind = 0;
	static constexpr auto requests = &ClusterControllerData::outstandingRecruitmentRequests;
	static void grant(ClusterControllerData& cluster, size_t index) {
		Reference<RecruitWorkersInfo> info = (cluster.*requests)[index];
		info->rep = cluster.findWorkersForConfiguration(info->req);
		announce("CheckOutstandingRecruitment", *info);
	}
	static void postpone(const ClusterControllerData& cluster, size_t, const Error& e) {
		TraceEvent(SevWarn, "RecruitTLogMatchingSetNotAvailable", cluster.id).error(e);
	}
};

struct Remote : Recruits {
	static constexpr int32_t kind = 1;
	static constexpr auto requests = &ClusterControllerData::outstandingRemoteRecruitmentRequests;
	static void grant(ClusterControllerData& cluster, size_t index) {
		Reference<RecruitRemoteWorkersInfo> info = (cluster.*requests)[index];
		info->rep = cluster.findRemoteWorkersForConfiguration(info->req);
		announce("CheckOutstandingRemoteRecruitment", *info);
	}
	static void postpone(const ClusterControllerData& cluster, size_t, const Error& e) {
		TraceEvent(SevWarn, "RecruitRemoteTLogMatchingSetNotAvailable", cluster.id).error(e);
	}
};

struct Storage {
	static constexpr int32_t kind = 2;
	static constexpr auto requests = &ClusterControllerData::outstandingStorageRequests;
	static int32_t question(ClusterControllerData& cluster, size_t index) {
		const auto& [request, deadline] = (cluster.*requests)[index];
		const bool premature = !cluster.gotProcessClasses && !request.criticalRecruitment;
		return deadline < now() ? Expired : premature ? Premature : Open;
	}
	static void expire(ClusterControllerData& cluster, size_t index) {
		(cluster.*requests)[index].first.reply.sendError(timed_out());
	}
	static void grant(ClusterControllerData& cluster, size_t index) {
		auto& request = (cluster.*requests)[index].first;
		const WorkerDetails worker = cluster.getStorageWorker(request);
		RecruitStorageReply reply;
		reply.worker = worker.interf;
		reply.processClass = worker.processClass;
		request.reply.send(reply);
	}
	static void postpone(const ClusterControllerData& cluster, size_t index, const Error& e) {
		TraceEvent(SevWarn, "RecruitStorageNotAvailable", cluster.id)
		    .errorUnsuppressed(e)
		    .suppressFor(1.0)
		    .detail("OutstandingReq", index)
		    .detail("IsCriticalRecruitment", (cluster.*requests)[index].first.criticalRecruitment);
	}
};

struct BlobWorkers {
	static constexpr int32_t kind = 3;
	static constexpr auto requests = &ClusterControllerData::outstandingBlobWorkerRequests;
	static int32_t question(ClusterControllerData& cluster, size_t index) {
		const bool expired = (cluster.*requests)[index].second < now();
		return expired ? Expired : cluster.gotProcessClasses ? Open : Premature;
	}
	static void expire(ClusterControllerData& cluster, size_t index) {
		(cluster.*requests)[index].first.reply.sendError(timed_out());
	}
	static void grant(ClusterControllerData& cluster, size_t index) {
		auto& request = (cluster.*requests)[index].first;
		const WorkerDetails worker = cluster.getBlobWorker(request);
		RecruitBlobWorkerReply reply;
		reply.worker = worker.interf;
		reply.processClass = worker.processClass;
		request.reply.send(reply);
	}
	static void postpone(const ClusterControllerData& cluster, size_t index, const Error& e) {
		TraceEvent(SevWarn, "RecruitBlobWorkerNotAvailable", cluster.id)
		    .errorUnsuppressed(e)
		    .suppressFor(1.0)
		    .detail("OutstandingReq", index);
	}
};

ClusterControllerData& clusterOf(void* context) {
	return *static_cast<ClusterControllerData*>(context);
}

template <class Requests>
int32_t grant(void* context, size_t index) {
	try {
		Requests::grant(clusterOf(context), index);
		return error_code_success;
	} catch (Error& e) {
		return e.code();
	}
}

template <class Requests>
void clear(ClusterControllerData* cluster) {
	const int32_t code = crustacean_clear_docket({
	    cluster,
	    { cluster->id.first(), cluster->id.second() },
	    Requests::kind,
	    [](void* context) { return (clusterOf(context).*Requests::requests).size(); },
	    [](void* context, size_t index) { return Requests::question(clusterOf(context), index); },
	    [](void* context, size_t index) { Requests::expire(clusterOf(context), index); },
	    grant<Requests>,
	    [](void* context, size_t index, int32_t code) {
		    Requests::postpone(clusterOf(context), index, Error::fromCode(code));
	    },
	    [](void* context, size_t index) { swapAndPop(&(clusterOf(context).*Requests::requests), index); },
	});
	if (code != error_code_success) {
		throw Error::fromCode(code);
	}
}

} // namespace

void crustaceanClearPrimary(ClusterControllerData* cluster) {
	clear<Primary>(cluster);
}
void crustaceanClearRemote(ClusterControllerData* cluster) {
	clear<Remote>(cluster);
}
void crustaceanClearStorage(ClusterControllerData* cluster) {
	clear<Storage>(cluster);
}
void crustaceanClearBlobWorkers(ClusterControllerData* cluster) {
	clear<BlobWorkers>(cluster);
}
