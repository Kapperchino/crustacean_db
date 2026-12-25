#pragma once
#include "CrustaceanFlow.h"
#include "fdbserver/ClusterController.actor.h"

struct CrustaceanDocket {
	void* context;
	uint64_t id[2];
	int32_t kind;
	size_t (*pending)(void* context);
	int32_t (*question)(void* context, size_t index);
	void (*expire)(void* context, size_t index);
	int32_t (*grant)(void* context, size_t index);
	void (*postpone)(void* context, size_t index, int32_t code);
	void (*strike)(void* context, size_t index);
};

extern "C" int32_t crustacean_clear_docket(CrustaceanDocket);

void crustaceanClearPrimary(ClusterControllerData*);
void crustaceanClearRemote(ClusterControllerData*);
void crustaceanClearStorage(ClusterControllerData*);
void crustaceanClearBlobWorkers(ClusterControllerData*);
