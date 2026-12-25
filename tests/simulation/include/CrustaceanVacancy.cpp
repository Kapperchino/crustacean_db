#include "CrustaceanVacancy.h"
#include "fdbserver/ClusterRecovery.actor.h"
#include "flow/genericactors.actor.h"

namespace {

struct Primary {
	static constexpr auto unavailable = "RecruitFromConfigurationNotAvailable";
	static constexpr auto retrying = "RecruitFromConfigurationRetry";
	static constexpr auto failed = "RecruitFromConfigurationError";

	void fill() const { request->rep = cluster->findWorkersForConfiguration(request->req); }
	bool patient() const { return !cluster->goodRecruitmentTime.isReady(); }
	void queue() const { cluster->outstandingRecruitmentRequests.push_back(request); }

	ClusterControllerData* cluster;
	Reference<RecruitWorkersInfo> request;
};

struct Remote {
	static constexpr auto unavailable = "RecruitRemoteFromConfigurationNotAvailable";
	static constexpr auto retrying = "RecruitRemoteFromConfigurationRetry";
	static constexpr auto failed = "RecruitRemoteFromConfigurationError";

	void fill() const { request->rep = cluster->findRemoteWorkersForConfiguration(request->req); }
	bool patient() const { return !cluster->goodRemoteRecruitmentTime.isReady(); }
	void queue() const { cluster->outstandingRemoteRecruitmentRequests.push_back(request); }

	ClusterControllerData* cluster;
	Reference<RecruitRemoteWorkersInfo> request;
};

template <class Post>
int32_t attempt(void* context) {
	const Post& post = *static_cast<Post*>(context);
	try {
		post.fill();
		return error_code_success;
	} catch (Error& e) {
		if (e.code() != error_code_no_more_servers && e.code() != error_code_operation_failed) {
			TraceEvent(SevError, Post::failed, post.cluster->id).error(e);
		}
		return e.code();
	}
}

template <class Post>
CrustaceanOperation* queue(void* context) {
	const Post& post = *static_cast<Post*>(context);
	post.queue();
	TraceEvent(SevWarn, Post::unavailable, post.cluster->id).error(no_more_servers());
	return toOperation(post.request->waitForCompletion.onTrigger());
}

template <class Post>
void noteRetry(void* context, int32_t code) {
	const Post& post = *static_cast<Post*>(context);
	TraceEvent(Post::retrying, post.cluster->id)
	    .error(Error::fromCode(code))
	    .detail("GoodRecruitmentTimeReady", !post.patient());
}

template <class Post>
Future<Void> fill(Post post) {
	const double interlude = SERVER_KNOBS->ATTEMPT_RECRUITMENT_DELAY;
	const CrustaceanSearch vacancy{
		new Post(post),
		attempt<Post>,
		[](void* context) -> int32_t { return static_cast<Post*>(context)->patient(); },
		queue<Post>,
		noteRetry<Post>,
		[](void* context) { delete static_cast<Post*>(context); },
		interlude,
		std::max<int>(interlude / FLOW_KNOBS->LOW_PRIORITY_MAX_DELAY, FLOW_KNOBS->LOW_PRIORITY_DELAY_COUNT)
	};
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_fill_vacancy(vacancy, completion); });
}

} // namespace

Future<Void> crustaceanRecruit(ClusterControllerData* cluster, Reference<RecruitWorkersInfo> request) {
	return fill(Primary{ cluster, request });
}

Future<RecruitRemoteFromConfigurationReply> crustaceanRecruitRemote(ClusterControllerData* cluster,
                                                                   Reference<RecruitRemoteWorkersInfo> request) {
	return map(fill(Remote{ cluster, request }), [request](Void) { return request->rep; });
}
