#pragma once
#include "CrustaceanItems.h"
#include "fdbserver/ClusterController.actor.h"

struct CrustaceanLogIndex {
	size_t set, log;
};
struct CrustaceanSighting {
	CrustaceanLogIndex index;
	int32_t remote;
};
struct CrustaceanLandscape {
	int32_t stage, singleRegion;
	CrustaceanReignItems<CrustaceanSighting> logs;
};
struct CrustaceanReignRegions {
	void* context;
	uint64_t id[2];
	void (*landscape)(void* context, void* receiver, void (*receive)(void* receiver, const CrustaceanLandscape&));
	CrustaceanOperation* (*change)(void* context);
	void (*engage)(void* context, const CrustaceanLogIndex* primary, const CrustaceanLogIndex* remote);
	CrustaceanOperation* (*upheaval)(void* context);
	CrustaceanOperation* (*measurePrimary)(void* context);
	CrustaceanOperation* (*measureRemote)(void* context);
	void (*forget)(void* context);
	void (*publish)(void* context, int64_t difference);
	void (*reconsider)(void* context);
	void (*release)(void* context);
	double interval, silence;
	int64_t tolerated;
};

extern "C" {
uint64_t crustacean_track_lag(CrustaceanReignRegions, CrustaceanCompletion);
}

Future<Void> crustaceanTrackLag(ClusterControllerData*);
