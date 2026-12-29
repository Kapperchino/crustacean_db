#include "CrustaceanFlow.h"
#include "CrustaceanSequencer.h"
#include "fdbserver/WorkerInterface.actor.h"
#include "flow/ActorCollection.h"

enum class CrustaceanMasterSummons : uint32_t { News, Failure };

struct CrustaceanMasterOffice : NonCopyable {
	CrustaceanMasterOffice(const MasterInterface& interf,
	                       const Reference<AsyncVar<ServerDBInfo> const>& db,
	                       const Reference<AsyncVar<Optional<ClusterControllerFullInterface>> const>& controller,
	                       const ServerCoordinators& coordinators,
	                       const LifetimeToken& lifetime,
	                       bool forceRecovery)
	  : interf(interf), db(db), controller(controller), coordinators(coordinators), lifetime(lifetime),
	    forceRecovery(forceRecovery), deadline(delay(SERVER_KNOBS->CC_INTERFACE_TIMEOUT)) {}

	const MasterInterface interf;
	const Reference<AsyncVar<ServerDBInfo> const> db;
	const Reference<AsyncVar<Optional<ClusterControllerFullInterface>> const> controller;
	const ServerCoordinators coordinators;
	const LifetimeToken lifetime;
	const bool forceRecovery;

	const Future<Void> deadline;
	Future<Void> news = Void();
	PromiseStream<Future<Void>> addActor;
	Reference<CrustaceanMaster> master;
	Future<Void> collection;
};

extern "C" {
uint64_t crustacean_master_office_hold(CrustaceanMasterOffice*, const uint64_t master[2], CrustaceanCompletion);

void crustacean_master_office_drop(CrustaceanMasterOffice* office) {
	delete office;
}
int32_t crustacean_master_office_agrees(CrustaceanMasterOffice* office) {
	const auto& controller = office->controller->get();
	return controller.present() && office->db->get().clusterInterface == controller.get();
}
CrustaceanOperation* crustacean_master_office_controller_news(CrustaceanMasterOffice* office) {
	return awaited(office->controller->onChange() || office->db->onChange() || office->deadline);
}
int32_t crustacean_master_office_is_overdue(CrustaceanMasterOffice* office) {
	return office->deadline.isReady();
}
void crustacean_master_office_report_overdue(CrustaceanMasterOffice* office) {
	const auto& controller = office->controller->get();
	TraceEvent("MasterTerminated", office->interf.id())
	    .detail("Reason", "Timeout")
	    .detail("CCInterface", controller.present() ? controller.get().id() : UID())
	    .detail("DBInfoInterface", office->db->get().clusterInterface.id());
}
void crustacean_master_office_enter(CrustaceanMasterOffice* office) {
	PromiseStream<Future<Void>>& addActor = office->addActor;
	office->master = makeReference<CrustaceanMaster>(office->db,
	                                                 office->interf,
	                                                 office->coordinators,
	                                                 office->db->get().clusterInterface,
	                                                 ""_sr,
	                                                 addActor,
	                                                 office->forceRecovery);
	office->collection = actorCollection(addActor.getFuture());
	addActor.send(traceRole(Role::MASTER, office->interf.id()));
	addActor.send(provideVersions(office->master));
	addActor.send(serveLiveCommittedVersion(office->master));
	addActor.send(updateRecoveryData(office->master));
	TraceEvent("MasterLifetime", office->master->dbgid).detail("LifetimeToken", office->lifetime.toString());
}
CrustaceanOperation* crustacean_master_office_listen(CrustaceanMasterOffice* office, CrustaceanMasterSummons summons) {
	return awaited(summons == CrustaceanMasterSummons::News ? office->news : office->collection);
}
void crustacean_master_office_follow_news(CrustaceanMasterOffice* office) {
	office->news = office->db->onChange();
}
int32_t crustacean_master_office_is_current(CrustaceanMasterOffice* office) {
	const ServerDBInfo& info = office->db->get();
	return office->lifetime.isStillValid(info.masterLifetime, office->interf.id() == info.master.id());
}
void crustacean_master_office_report_replaced(CrustaceanMasterOffice* office) {
	TraceEvent("MasterTerminated", office->interf.id())
	    .detail("Reason", "LifetimeToken")
	    .detail("MyToken", office->lifetime.toString())
	    .detail("CurrentToken", office->db->get().masterLifetime.toString());
}
void crustacean_master_office_forget_queued(CrustaceanMasterOffice* office) {
	while (!office->addActor.isEmpty()) {
		office->addActor.getFuture().pop();
	}
}
void crustacean_master_office_report_end(CrustaceanMasterOffice* office, CrustaceanOutcome fault) {
	TraceEvent("MasterTerminated", office->interf.id()).error(toError(fault));
}
}

Future<Void> masterServer(MasterInterface const& interf,
                          Reference<AsyncVar<ServerDBInfo> const> const& db,
                          Reference<AsyncVar<Optional<ClusterControllerFullInterface>> const> const& controller,
                          ServerCoordinators const& coordinators,
                          LifetimeToken const& lifetime,
                          bool const& forceRecovery) {
	const uint64_t id[2] = { interf.id().first(), interf.id().second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_master_office_hold(
		    new CrustaceanMasterOffice(interf, db, controller, coordinators, lifetime, forceRecovery), id, completion);
	});
}
