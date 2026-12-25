#pragma once
#include "CrustaceanAttempt.h"
#include "fdbserver/ClusterController.actor.h"

struct CrustaceanGovernment {
	int32_t registered, stage;
};
struct CrustaceanPatterns {
	int32_t required, laps;
	double settling, interlude, throttle;
};
struct CrustaceanStewardship {
	void* context;
	void (*note)(void* context, int32_t milestone, int32_t code);
	CrustaceanOperation* (*charter)(void* context);
	CrustaceanGovernment (*government)(void* context);
	CrustaceanOperation* (*governmentChange)(void* context);
	int32_t (*holder)(void* context);
	int32_t (*replaceable)(void* context);
	CrustaceanOperation* (*mandateChange)(void* context);
	int32_t (*licensed)(void* context);
	CrustaceanOperation* (*licenseChange)(void* context);
	CrustaceanOperation* (*revocation)(void* context);
	int32_t (*nominate)(void* context);
	CrustaceanOperation* (*groundwork)(void* context);
	CrustaceanOperation* (*appoint)(void* context);
	int32_t (*accept)(void* context);
	int32_t (*dismiss)(void* context);
	int32_t (*proclaim)(void* context);
	void (*reconsider)(void* context);
	void (*adjourn)(void* context);
	CrustaceanOperation* (*failure)(void* context);
	int32_t (*bury)(void* context);
	int32_t (*disband)(void* context);
	void (*release)(void* context);
	CrustaceanPatterns patterns;
};

extern "C" {
uint64_t crustacean_keep_office(CrustaceanStewardship, CrustaceanCompletion);
}

Future<Void> crustaceanKeepDataDistributor(ClusterControllerData*);
Future<Void> crustaceanKeepRatekeeper(ClusterControllerData*);
Future<Void> crustaceanKeepConsistencyScan(ClusterControllerData*);
Future<Void> crustaceanKeepEncryptKeyProxy(ClusterControllerData*);
Future<Void> crustaceanKeepBlobManager(ClusterControllerData*);
Future<Void> crustaceanKeepBlobMigrator(ClusterControllerData*);
