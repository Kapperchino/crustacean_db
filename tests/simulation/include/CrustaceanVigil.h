#pragma once
#include "CrustaceanAttempt.h"
#include "CrustaceanDatabase.h"
#include "fdbserver/ClusterController.actor.h"

struct CrustaceanCluster {
	ClusterControllerData* cluster;
	uint64_t id[2];
	DatabaseContext *server, *broadcast;
	uint64_t protocol;
	size_t rowLimit;
};

enum class CrustaceanVigilDuty : int32_t {
	Time,
	Classes,
	LatencyBands,
	StorageServers,
	Settings,
	Granules,
	Restores,
	Identity,
	Census,
};

struct CrustaceanRhythm {
	int64_t interval, moments;
};

class CrustaceanAppeals;
class CrustaceanEnquiries;

extern "C" {
uint64_t crustacean_keep_vigil(CrustaceanCluster, CrustaceanVigilDuty, CrustaceanRhythm, CrustaceanCompletion);
uint64_t crustacean_claim_epoch(CrustaceanCluster, CrustaceanCompletion);
uint64_t crustacean_answer_appeals(CrustaceanCluster, CrustaceanAppeals*, double patience, CrustaceanCompletion);
uint64_t crustacean_answer_enquiries(CrustaceanEnquiries*, CrustaceanCompletion);
}

Future<Void> crustaceanKeepVigil(ClusterControllerData*, CrustaceanVigilDuty);
Future<int64_t> crustaceanClaimEpoch(ClusterControllerData*);
Future<Void> crustaceanAnswerAppeals(ClusterControllerData*, const ClusterControllerFullInterface&);
Future<Void> crustaceanAnswerEnquiries(ClusterControllerData*, const ClusterControllerFullInterface&);
