#pragma once
#include "CrustaceanAttempt.h"
#include "fdbserver/ClusterController.actor.h"

struct CrustaceanReignAttendant {
	void* context;
	CrustaceanOperation* (*failure)(void* context);
	void (*enter)(void* context);
	int32_t (*available)(void* context);
	CrustaceanOperation* (*presenceChange)(void* context);
	void (*welcomeBack)(void* context);
	void (*strikeOff)(void* context);
	void (*release)(void* context);
};
struct CrustaceanReboots {
	int32_t known;
	int32_t count;
};
struct CrustaceanRegister {
	void* context;
	int32_t (*noteReboot)(void* context);
	CrustaceanReboots (*forgetReboot)(void* context);
	void (*reconsider)(void* context);
	void (*release)(void* context);
	double memory;
};

extern "C" {
uint64_t crustacean_attend(CrustaceanReignAttendant, CrustaceanCompletion);
uint64_t crustacean_track_reboot(CrustaceanRegister, CrustaceanCompletion);
}

Future<Void> crustaceanAttend(const WorkerInterface&, ProcessClass startingClass, ClusterControllerData*);
