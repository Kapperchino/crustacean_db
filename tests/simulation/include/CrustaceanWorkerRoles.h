#pragma once
#include "CrustaceanFlow.h"
#include "fdbserver/WorkerInterface.actor.h"
#include <map>
#include <string>

struct CrustaceanWorkerVerdict {
	Error error;
	bool expected, stopsWorker;
};

void crustaceanWorkerRoleBegins(const Role&,
                                UID id,
                                UID worker,
                                const std::map<std::string, std::string>& traits,
                                const std::string& origination);
void crustaceanWorkerRoleEnds(const Role&, UID id, const std::string& reason, bool expected, const Error&);
std::string crustaceanWorkerRoles();
std::string crustaceanWorkerRolesWithIds();

Future<Void> crustaceanWorkerSupervise(Future<Void> work, Future<Void> store, Future<Void> closed, UID id);
CrustaceanWorkerVerdict crustaceanWorkerVerdict(const Role&, const Error&);

extern "C" int32_t crustacean_worker_disk_timed_out();
