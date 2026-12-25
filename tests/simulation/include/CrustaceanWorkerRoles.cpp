#include "CrustaceanWorkerRoles.h"
#include "CrustaceanWorkerText.h"
#include "fdbserver/Knobs.h"

struct CrustaceanWorkerTrait {
	const char* name;
	CrustaceanKey value;
};
struct CrustaceanWorkerBeginning {
	CrustaceanKey role;
	uint64_t id[2], worker[2];
	CrustaceanKey origination;
	const CrustaceanWorkerTrait* traits;
	size_t count;
};
struct CrustaceanWorkerEnding {
	CrustaceanKey role;
	uint64_t id[2];
	CrustaceanKey reason;
	int32_t expected;
	CrustaceanOutcome fault;
};
struct CrustaceanWorkerCharge {
	uint64_t id[2];
	CrustaceanOperation* work;
	CrustaceanOperation* store;
	CrustaceanOperation* closed;
	double longestDelay;
};
struct CrustaceanWorkerJudgement {
	CrustaceanOutcome fault;
	int32_t expected, stopsWorker;
};

extern "C" {
void crustacean_worker_role_begin(const CrustaceanWorkerBeginning&);
void crustacean_worker_role_end(const CrustaceanWorkerEnding&);
void crustacean_worker_roles(void* names, CrustaceanWorkerNames);
void crustacean_worker_roles_with_ids(void* names, CrustaceanWorkerNames);
uint64_t crustacean_worker_supervise(CrustaceanWorkerCharge, CrustaceanCompletion);
CrustaceanWorkerJudgement crustacean_worker_judge(CrustaceanKey role,
                                                  CrustaceanOutcome fault,
                                                  int32_t storageReboots);
}

void crustaceanWorkerRoleBegins(const Role& role,
                                UID id,
                                UID worker,
                                const std::map<std::string, std::string>& traits,
                                const std::string& origination) {
	std::vector<CrustaceanWorkerTrait> listed;
	for (const auto& [name, value] : traits) {
		listed.push_back({ name.c_str(), crustaceanWorkerKey(value) });
	}
	crustacean_worker_role_begin({ crustaceanWorkerKey(role.roleName),
	                               { id.first(), id.second() },
	                               { worker.first(), worker.second() },
	                               crustaceanWorkerKey(origination),
	                               listed.data(),
	                               listed.size() });
}

void crustaceanWorkerRoleEnds(const Role& role, UID id, const std::string& reason, bool expected, const Error& error) {
	CrustaceanOutcome nothing{ 0, CrustaceanState::Ready, 0, 0 };
	crustacean_worker_role_end({ crustaceanWorkerKey(role.roleName),
	                             { id.first(), id.second() },
	                             crustaceanWorkerKey(reason),
	                             expected,
	                             error.code() == invalid_error_code ? nothing : failed(error) });
}

std::string crustaceanWorkerRoles() {
	std::string names;
	crustacean_worker_roles(&names, crustaceanWorkerName);
	return names;
}

std::string crustaceanWorkerRolesWithIds() {
	std::string names;
	crustacean_worker_roles_with_ids(&names, crustaceanWorkerName);
	return names;
}

Future<Void> crustaceanWorkerSupervise(Future<Void> work, Future<Void> store, Future<Void> closed, UID id) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_worker_supervise({ { id.first(), id.second() },
		                                     toOperation(work),
		                                     toOperation(store),
		                                     toOperation(closed),
		                                     FLOW_KNOBS->MAX_BUGGIFIED_DELAY },
		                                   completion);
	});
}

CrustaceanWorkerVerdict crustaceanWorkerVerdict(const Role& role, const Error& error) {
	auto judged = crustacean_worker_judge(
	    crustaceanWorkerKey(role.roleName), failed(error), SERVER_KNOBS->STORAGE_SERVER_REBOOT_ON_IO_TIMEOUT);
	return { toError(judged.fault), judged.expected != 0, judged.stopsWorker != 0 };
}
