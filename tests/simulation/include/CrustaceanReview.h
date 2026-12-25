#pragma once
#include "CrustaceanFlow.h"
#include "fdbserver/ClusterController.actor.h"

struct CrustaceanAgenda {
	void* context;
	double (*lastRecruitment)(void* context);
	int32_t (*patient)(void* context);
	CrustaceanOperation* (*goodTime)(void* context);
	int32_t (*perform)(void* context, int32_t duty);
	double interval, quiet;
};

extern "C" {
uint64_t crustacean_review(CrustaceanAgenda, CrustaceanCompletion);
uint64_t crustacean_review_remote(CrustaceanAgenda, CrustaceanCompletion);
}

Future<Void> crustaceanReview(ClusterControllerData*);
Future<Void> crustaceanReviewRemote(ClusterControllerData*);
