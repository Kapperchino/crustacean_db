#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanGrvProxy.h"
#include "CrustaceanIncoming.h"

enum class CrustaceanGrvSummons : uint32_t { News, Failure };

struct CrustaceanGrvEnrolment {
	uint64_t recruited, published;
	int32_t listed;
};

struct CrustaceanGrvOffice : NonCopyable {
	struct Room {
		Room(const GrvProxyInterface& proxy, const MasterInterface& master, Reference<AsyncVar<ServerDBInfo> const> db)
		  : data(proxy.id(), master, proxy.getConsistentReadVersion, db),
		    onError(actorCollection(addActor.getFuture())) {}

		CrustaceanGrvProxy data;
		PromiseStream<Future<Void>> addActor;
		Future<Void> onError;
		GetHealthMetricsReply healthMetrics;
		GetHealthMetricsReply detailedHealthMetrics;
		Future<Void> news;
	};

	CrustaceanGrvOffice(const GrvProxyInterface& proxy,
	                    const InitializeGrvProxyRequest& request,
	                    const Reference<AsyncVar<ServerDBInfo> const>& db)
	  : proxy(proxy), request(request), db(db) {}

	bool isOurs() { return request.masterLifetime.isEqual(db->get().masterLifetime); }
	void followNews() {
		room->news = db->onChange();
	}
	void openLogSystem() {
		room->data.logSystem = ILogSystem::fromServerDBInfo(proxy.id(), db->get(), false, room->addActor);
	}

	const GrvProxyInterface proxy;
	InitializeGrvProxyRequest request;
	const Reference<AsyncVar<ServerDBInfo> const> db;
	std::unique_ptr<Room> room;
};

struct CrustaceanGrvHealthDesk : NonCopyable {
	CrustaceanGrvHealthDesk(const GrvProxyInterface& proxy,
	                        const GetHealthMetricsReply* summary,
	                        const GetHealthMetricsReply* detailed)
	  : proxy(proxy), summary(summary), detailed(detailed) {}

	const GrvProxyInterface proxy;
	const GetHealthMetricsReply* const summary;
	const GetHealthMetricsReply* const detailed;
	Optional<GetHealthMetricsRequest> request;
};

extern "C" {
uint64_t crustacean_grv_office_hold(CrustaceanGrvOffice*, CrustaceanCompletion);
uint64_t crustacean_grv_health_report(CrustaceanGrvHealthDesk*, CrustaceanCompletion);

void crustacean_grv_health_drop(CrustaceanGrvHealthDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_grv_health_request(CrustaceanGrvHealthDesk* desk) {
	return new CrustaceanIncoming<GetHealthMetricsRequest>(
	    desk->proxy.getHealthMetrics.getFuture(),
	    desk->request,
	    [](const GetHealthMetricsRequest& request) -> uint64_t { return request.detailed; });
}
void crustacean_grv_health_reply(CrustaceanGrvHealthDesk* desk, int32_t detailed) {
	desk->request.get().reply.send(detailed ? *desk->detailed : *desk->summary);
}

void crustacean_grv_office_drop(CrustaceanGrvOffice* office) {
	delete office;
}
void crustacean_grv_office_enter(CrustaceanGrvOffice* office) {
	const GrvProxyInterface& proxy = office->proxy;
	office->room = std::make_unique<CrustaceanGrvOffice::Room>(proxy, office->request.master, office->db);
	office->room->addActor.send(waitFailureServer(proxy.waitFailure.getFuture()));
	office->room->addActor.send(traceRole(Role::GRV_PROXY, proxy.id()));
	TraceEvent("GrvProxyServerCore", proxy.id())
	    .detail("MasterId", office->request.master.id())
	    .detail("MasterLifetime", office->request.masterLifetime.toString())
	    .detail("RecoveryCount", office->db->get().recoveryCount);
}
void crustacean_grv_office_leave(CrustaceanGrvOffice* office) {
	office->room.reset();
}
int32_t crustacean_grv_office_is_ready(CrustaceanGrvOffice* office) {
	return office->isOurs() && office->db->get().recoveryState >= RecoveryState::ACCEPTING_COMMITS;
}
CrustaceanOperation* crustacean_grv_office_news(CrustaceanGrvOffice* office) {
	return awaited(office->db->onChange());
}
CrustaceanOutcome crustacean_grv_office_open(CrustaceanGrvOffice* office) {
	return attempted([&] {
		CrustaceanGrvOffice::Room& room = *office->room;
		office->followNews();
		office->openLogSystem();
		room.data.updateLatencyBandConfig(office->db->get().latencyBandConfig);
		room.addActor.send(transactionStarter(office->proxy,
		                                      office->db,
		                                      room.addActor,
		                                      &room.data,
		                                      &room.healthMetrics,
		                                      &room.detailedHealthMetrics));
		room.addActor.send(CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_grv_health_report(
			    new CrustaceanGrvHealthDesk(office->proxy, &room.healthMetrics, &room.detailedHealthMetrics),
			    completion);
		}));
		room.addActor.send(globalConfigRequestServer(&room.data, office->proxy));
		if (SERVER_KNOBS->REQUIRED_MIN_RECOVERY_DURATION > 0) {
			room.addActor.send(lastCommitUpdater(&room.data, room.addActor));
		}
	});
}
CrustaceanOperation* crustacean_grv_office_listen(CrustaceanGrvOffice* office, CrustaceanGrvSummons summons) {
	return awaited(summons == CrustaceanGrvSummons::News ? office->room->news : office->room->onError);
}
CrustaceanOutcome crustacean_grv_office_adopt_news(CrustaceanGrvOffice* office) {
	return attempted([&] {
		office->followNews();
		if (office->isOurs() && office->db->get().recoveryState >= RecoveryState::RECOVERY_TRANSACTION) {
			office->openLogSystem();
		}
		office->room->data.updateLatencyBandConfig(office->db->get().latencyBandConfig);
	});
}
CrustaceanGrvEnrolment crustacean_grv_office_enrolment(CrustaceanGrvOffice* office) {
	const ServerDBInfo& info = office->db->get();
	const auto& proxies = info.client.grvProxies;
	return { office->request.recoveryCount,
		     info.recoveryCount,
		     std::count(proxies.begin(), proxies.end(), office->proxy) != 0 };
}
void crustacean_grv_office_report_end(CrustaceanGrvOffice* office, CrustaceanOutcome fault) {
	TraceEvent("GrvProxyTerminated", office->proxy.id()).errorUnsuppressed(toError(fault));
}
}

Future<Void> grvProxyServer(GrvProxyInterface const& proxy,
                            InitializeGrvProxyRequest const& request,
                            Reference<AsyncVar<ServerDBInfo> const> const& db) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_grv_office_hold(new CrustaceanGrvOffice(proxy, request, db), completion);
	});
}
