#include "CrustaceanWorkerSnapshots.h"
#include "CrustaceanWorkerText.h"
#include "fdbserver/FDBExecHelper.actor.h"
#include "fdbserver/Knobs.h"
#include "flow/CodeProbe.h"
#include "flow/genericactors.actor.h"
#include "flow/actorcompiler.h"

struct CrustaceanWorkerSnapshot {
	UID id;
	CrustaceanKey role;
};
enum class CrustaceanWorkerReception : int32_t { Finished, Ongoing, Started };

extern "C" {
CrustaceanWorkerAlbum* crustacean_worker_snapshots_new(CrustaceanKey data, CrustaceanKey coordination, double gap);
void crustacean_worker_snapshots_drop(CrustaceanWorkerAlbum*);
CrustaceanWorkerReception crustacean_worker_snapshots_receive(const CrustaceanWorkerAlbum&,
                                                              const CrustaceanWorkerSnapshot&,
                                                              CrustaceanKey payload,
                                                              WorkerSnapRequest*);
uint64_t crustacean_worker_snapshots_take(const CrustaceanWorkerAlbum&,
                                          const CrustaceanWorkerSnapshot&,
                                          CrustaceanCompletion);
}

namespace {

Future<int> copied(CrustaceanKey payload, UID id, CrustaceanKey folder, CrustaceanKey role) {
	auto command = std::make_shared<ExecCmdValueString>(toRef(payload));
	return holdWhile(command, execHelper(command.get(), id, crustaceanWorkerText(folder), crustaceanWorkerText(role)));
}

} // namespace

extern "C" {
CrustaceanOperation* crustacean_worker_snapshot_copy(uint64_t first,
                                                     uint64_t second,
                                                     CrustaceanKey role,
                                                     CrustaceanKey payload,
                                                     CrustaceanKey folder) {
	return toOperation(guarded([&] { return copied(payload, UID(first, second), folder, role); }));
}
void crustacean_worker_snapshot_print_versions() {
	printStorageVersionInfo();
}
void crustacean_worker_snapshot_reply(WorkerSnapRequest* caller, CrustaceanOutcome outcome) {
	if (outcome.state == CrustaceanState::Failed) {
		caller->reply.sendError(toError(outcome));
	} else {
		caller->reply.send(Void());
	}
}
void crustacean_worker_snapshot_forget(WorkerSnapRequest* caller) {
	delete caller;
}
}

CrustaceanWorkerSnapshots::CrustaceanWorkerSnapshots(const std::string& folder, const std::string& coordFolder)
  : album(crustacean_worker_snapshots_new(crustaceanWorkerKey(folder),
                                          crustaceanWorkerKey(coordFolder),
                                          SERVER_KNOBS->SNAP_MINIMUM_TIME_GAP)) {}

CrustaceanWorkerSnapshots::~CrustaceanWorkerSnapshots() {
	crustacean_worker_snapshots_drop(album);
}

Future<Void> CrustaceanWorkerSnapshots::receive(const WorkerSnapRequest& request) {
	const CrustaceanWorkerSnapshot snapshot{ request.snapUID, toCrustacean(request.role) };
	switch (crustacean_worker_snapshots_receive(
	    *album, snapshot, toCrustacean(request.snapPayload), new WorkerSnapRequest(request))) {
	case CrustaceanWorkerReception::Finished:
		CODE_PROBE(true, "Worker received a duplicate finished snapshot request", probe::decoration::rare);
		return Future<Void>();
	case CrustaceanWorkerReception::Ongoing:
		CODE_PROBE(true, "Worker received a duplicate ongoing snapshot request", probe::decoration::rare);
		return Future<Void>();
	case CrustaceanWorkerReception::Started:
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_worker_snapshots_take(*album, snapshot, completion);
		});
	}
	UNREACHABLE();
}
