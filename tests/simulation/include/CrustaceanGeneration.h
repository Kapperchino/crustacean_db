#pragma once
#include "CrustaceanAttempt.h"
#include "fdbserver/ClusterRecovery.actor.h"

enum class CrustaceanFinality : int32_t { Interim, Final };

struct CrustaceanArchive {
	void* context;
	uint64_t id[2];
	CrustaceanOperation* (*load)(void* context);
	int32_t (*enlist)(void* context);
	int32_t (*restore)(void* context);
	int32_t (*closed)(void* context);
	void (*close)(void* context);
	CrustaceanOperation* (*store)(void* context);
	void (*adopt)(void* context);
	void (*reopen)(void* context);
	CrustaceanOperation* (*reread)(void* context);
	void (*reenlist)(void* context);
	void (*complete)(void* context);
	void (*release)(void* context);
};
struct CrustaceanSentry {
	void* context;
	uint64_t id[2];
	CrustaceanOperation* (*conflict)(void* context);
	CrustaceanOperation* (*switched)(void* context);
	int32_t (*completed)(void* context);
	void (*release)(void* context);
};

extern "C" {
uint64_t crustacean_read_generation(CrustaceanArchive, CrustaceanCompletion);
uint64_t crustacean_write_generation(CrustaceanArchive, CrustaceanFinality, CrustaceanCompletion);
uint64_t crustacean_guard_generation(CrustaceanSentry, CrustaceanCompletion);
}

Future<Void> crustaceanReadGeneration(ReusableCoordinatedState&);
Future<Void> crustaceanWriteGeneration(ReusableCoordinatedState&, const DBCoreState&, CrustaceanFinality);
