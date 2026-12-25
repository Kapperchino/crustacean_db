#pragma once
#include "CrustaceanFlow.h"
#include "fdbserver/ClusterController.actor.h"

struct CrustaceanNewsroom {
	void* context;
	uint64_t id[2];
	void (*listen)(void* context);
	CrustaceanOperation* (*revision)(void* context);
	CrustaceanOperation* (*subscription)(void* context);
	void (*addressEveryone)(void* context);
	void (*addressSubscribers)(void* context);
	CrustaceanOperation* (*send)(void* context);
	void (*resubscribeMissed)(void* context);
	void (*resubscribeWhole)(void* context);
	void (*remind)(void* context);
	void (*release)(void* context);
	double gathering;
};

extern "C" {
uint64_t crustacean_run_press(CrustaceanNewsroom, CrustaceanCompletion);
}

Future<Void> crustaceanBroadcastInfo(ClusterControllerData*);
