#pragma once
#include "CrustaceanDatabase.h"
#include "CrustaceanGrvProxy.h"
#include "CrustaceanIncoming.h"

enum class CrustaceanDistributorMove : int32_t { Idle, AskAtOnce, Ask, AskLater, Fail };
enum class CrustaceanGrvDistributorCall : uint32_t { News, Due, Reply };
struct CrustaceanGrvSettingsTiming {
	double longestMigration, longestRefresh, refreshInterval;
	size_t mostRows;
};
struct CrustaceanGrvSetting {
	CrustaceanKey key, value;
};

struct CrustaceanGrvDistributorDesk : NonCopyable {
	CrustaceanGrvDistributorDesk(int64_t* midShardSize, const Reference<AsyncVar<ServerDBInfo> const>& db)
	  : midShardSize(midShardSize), db(db) {}

	int64_t* const midShardSize;
	const Reference<AsyncVar<ServerDBInfo> const> db;
	Future<Void> due = Never();
	Future<GetDataDistributorMetricsReply> reply = Never();

	CrustaceanOperation* listen(CrustaceanGrvDistributorCall call) const {
		switch (call) {
		case CrustaceanGrvDistributorCall::News:
			return awaited(db->onChange());
		case CrustaceanGrvDistributorCall::Due:
			return awaited(due);
		case CrustaceanGrvDistributorCall::Reply:
			return awaited(success(reply));
		}
		UNREACHABLE();
	}

	void make(CrustaceanDistributorMove move) {
		switch (move) {
		case CrustaceanDistributorMove::AskAtOnce:
			due = Void();
			reply = Never();
			break;
		case CrustaceanDistributorMove::Ask:
			due = Never();
			reply = brokenPromiseToNever(db->get().distributor.get().dataDistributorMetrics.getReply(
			    GetDataDistributorMetricsRequest(normalKeys, CLIENT_KNOBS->TOO_MANY, true)));
			break;
		case CrustaceanDistributorMove::AskLater:
			due = delay(CLIENT_KNOBS->MID_SHARD_SIZE_MAX_STALENESS);
			reply = Never();
			break;
		case CrustaceanDistributorMove::Idle:
		case CrustaceanDistributorMove::Fail:
			due = Never();
			reply = Never();
		}
	}
};

struct CrustaceanGrvSettingsDesk : NonCopyable {
	explicit CrustaceanGrvSettingsDesk(const GrvProxyInterface& proxy) : proxy(proxy) {}

	const GrvProxyInterface proxy;
	RangeResult settings;
	Optional<GlobalConfigRefreshRequest> request;

	GlobalConfigRefreshRequest taken() {
		return std::exchange(request, Optional<GlobalConfigRefreshRequest>()).get();
	}
};

extern "C" {
uint64_t crustacean_grv_distributor_follow(CrustaceanGrvDistributorDesk*, CrustaceanCompletion);
uint64_t crustacean_grv_settings_hold(CrustaceanGrvSettingsDesk*,
                                      DatabaseContext*,
                                      CrustaceanGrvSettingsTiming,
                                      CrustaceanCompletion);

void crustacean_grv_distributor_drop(CrustaceanGrvDistributorDesk* desk) {
	delete desk;
}
int32_t crustacean_grv_distributor_is_present(CrustaceanGrvDistributorDesk* desk) {
	return desk->db->get().distributor.present();
}
CrustaceanOperation* crustacean_grv_distributor_listen(CrustaceanGrvDistributorDesk* desk,
                                                       CrustaceanGrvDistributorCall call) {
	return desk->listen(call);
}
void crustacean_grv_distributor_report_news(CrustaceanGrvDistributorDesk* desk) {
	const ServerDBInfo& info = desk->db->get();
	if (info.distributor.present()) {
		TraceEvent("DataDistributorChanged", info.id).detail("DDID", info.distributor.get().id());
	} else {
		TraceEvent("DataDistributorDied", info.id);
	}
}
void crustacean_grv_distributor_report_failure(CrustaceanGrvDistributorDesk*, CrustaceanOutcome fault) {
	TraceEvent("DDMidShardSizeUpdateFail").error(toError(fault));
}
CrustaceanOutcome crustacean_grv_distributor_keep_size(CrustaceanGrvDistributorDesk* desk) {
	return attempted([&] {
		const auto& size = desk->reply.get().midShardSize;
		ASSERT(size.present());
		*desk->midShardSize = size.get();
	});
}
void crustacean_grv_distributor_make(CrustaceanGrvDistributorDesk* desk, CrustaceanDistributorMove move) {
	desk->make(move);
}

void crustacean_grv_settings_drop(CrustaceanGrvSettingsDesk* desk) {
	delete desk;
}
CrustaceanOperation* crustacean_grv_settings_request(CrustaceanGrvSettingsDesk* desk) {
	return new CrustaceanIncoming<GlobalConfigRefreshRequest>(
	    desk->proxy.refreshGlobalConfig.getFuture(),
	    desk->request,
	    [](const GlobalConfigRefreshRequest& request) -> uint64_t { return request.lastKnown; });
}
void crustacean_grv_settings_keep(CrustaceanGrvSettingsDesk* desk, CrustaceanItems<CrustaceanGrvSetting> settings) {
	RangeResult kept;
	for (size_t i = 0; i < settings.count; i++) {
		const CrustaceanGrvSetting& setting = settings.first[i];
		kept.push_back_deep(kept.arena(), KeyValueRef(toRef(setting.key), toRef(setting.value)));
	}
	desk->settings = kept;
}
void crustacean_grv_settings_serve(CrustaceanGrvSettingsDesk* desk, int64_t version) {
	desk->taken().reply.send(GlobalConfigRefreshReply{ desk->settings.arena(), version, desk->settings });
}
void crustacean_grv_settings_refuse(CrustaceanGrvSettingsDesk* desk, CrustaceanOutcome fault) {
	desk->taken().reply.sendError(toError(fault));
}
}

static Future<Void> monitorDDMetricsChanges(int64_t* midShardSize, Reference<AsyncVar<ServerDBInfo> const> db) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_grv_distributor_follow(new CrustaceanGrvDistributorDesk(midShardSize, db), completion);
	});
}
static Future<Void> globalConfigRequestServer(CrustaceanGrvProxy* data, const GrvProxyInterface& proxy) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_grv_settings_hold(new CrustaceanGrvSettingsDesk(proxy),
		                                    toCrustacean(data->cx),
		                                    { SERVER_KNOBS->GLOBAL_CONFIG_MIGRATE_TIMEOUT,
		                                      SERVER_KNOBS->GLOBAL_CONFIG_REFRESH_TIMEOUT,
		                                      SERVER_KNOBS->GLOBAL_CONFIG_REFRESH_INTERVAL,
		                                      size_t(CLIENT_KNOBS->TOO_MANY) },
		                                    completion);
	});
}
