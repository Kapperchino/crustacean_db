#pragma once
#include "CrustaceanFlow.h"
#include "fdbserver/WorkerInterface.actor.h"
#include <string>

struct CrustaceanWorkerPriority {
	int32_t readable;
	uint8_t classFitness, excluded, dataCenterFitness;
};

Future<UID> crustaceanWorkerProcessId(const std::string& folder);
Future<Void> crustaceanWorkerKeepClusterId(const std::string& folder, UID id);
UID crustaceanWorkerReadId(const std::string& contents);
CrustaceanWorkerPriority crustaceanWorkerReadPriority(const std::string& path, const std::string& contents);
std::string crustaceanWorkerWritePriority(const ClusterControllerPriorityInfo&);
Future<SWVersion> crustaceanWorkerCompatible(const std::string& folder, ProtocolVersion current);
Future<Void> crustaceanWorkerRecordVersion(const std::string& folder, SWVersion);
Future<Void> crustaceanWorkerCheckVersion(const std::string& folder, UID process);
