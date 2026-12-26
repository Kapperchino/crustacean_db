#include "CrustaceanMetacluster.h"

extern "C" {
uint64_t crustacean_metacluster_manage(CrustaceanMetaclusterDesk*, CrustaceanCompletion);
uint64_t crustacean_metacluster_reach(CrustaceanMetaclusterDesk*,
                                      CrustaceanMetaclusterReception disconnected,
                                      CrustaceanMetaclusterReception mismatched,
                                      CrustaceanCompletion);
uint64_t crustacean_metacluster_choose(CrustaceanMetaclusterDesk*,
                                       CrustaceanBackupTransaction*,
                                       CrustaceanKey clusterName,
                                       CrustaceanCompletion);
void crustacean_metacluster_leave(CrustaceanMetaclusterDesk*);

void crustacean_metacluster_drop(CrustaceanMetaclusterDesk* desk) {
	delete desk;
}
CrustaceanBackupTransaction* crustacean_metacluster_begin(CrustaceanMetaclusterDesk* desk,
                                                          CrustaceanMetaclusterSide side) {
	return desk->begin(side);
}
CrustaceanMetaclusterStanding crustacean_metacluster_standing(CrustaceanMetaclusterDesk* desk) {
	return desk->standing();
}
void crustacean_metacluster_keep(CrustaceanMetaclusterDesk* desk, const CrustaceanMetaclusterStanding* standing) {
	desk->keep(*standing);
}
CrustaceanOperation* crustacean_metacluster_open(CrustaceanMetaclusterDesk* desk) {
	return toOperation(guarded([&] { return desk->open(); }));
}
CrustaceanOperation* crustacean_metacluster_work(CrustaceanMetaclusterDesk* desk) {
	return toOperation(guarded([&] { return desk->work(); }));
}
}

Future<Void> crustaceanManage(CrustaceanMetaclusterDesk* desk) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion completion) { return crustacean_metacluster_manage(desk, completion); });
}

Future<Void> crustaceanReach(CrustaceanMetaclusterDesk* desk,
                             CrustaceanMetaclusterReception disconnected,
                             CrustaceanMetaclusterReception mismatched) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_metacluster_reach(desk, disconnected, mismatched, completion);
	});
}

Future<Void> crustaceanChoose(CrustaceanMetaclusterDesk* desk,
                              CrustaceanBackupTransaction* transaction,
                              KeyRef clusterName) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_metacluster_choose(desk, transaction, toCrustacean(clusterName), completion);
	});
}

void crustaceanLeave(CrustaceanMetaclusterDesk* desk) {
	crustacean_metacluster_leave(desk);
}
