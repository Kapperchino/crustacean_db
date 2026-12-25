#pragma once
#include "CrustaceanFlow.h"
#include "fdbserver/ClusterController.actor.h"

struct CrustaceanSearch {
	void* context;
	int32_t (*attempt)(void* context);
	int32_t (*patient)(void* context);
	CrustaceanOperation* (*queue)(void* context);
	void (*noteRetry)(void* context, int32_t code);
	void (*release)(void* context);
	double interlude;
	int32_t laps;
};

extern "C" {
uint64_t crustacean_fill_vacancy(CrustaceanSearch, CrustaceanCompletion);
}

Future<Void> crustaceanRecruit(ClusterControllerData*, Reference<RecruitWorkersInfo>);
Future<RecruitRemoteFromConfigurationReply> crustaceanRecruitRemote(ClusterControllerData*,
                                                                   Reference<RecruitRemoteWorkersInfo>);
