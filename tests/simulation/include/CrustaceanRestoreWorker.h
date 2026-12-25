#pragma once
#include "CrustaceanRestore.h"
#include "fdbclient/Knobs.h"

struct CrustaceanCandidate {
	CrustaceanBackupUid id;
	DatabaseContext* database;
	CrustaceanKey interface;
	int64_t rowLimit;
};

extern "C" {
uint64_t crustacean_candidate_wait_for_orders(CrustaceanCandidate, CrustaceanCompletion);
uint64_t crustacean_candidate_stand(CrustaceanCandidate,
                                    double delaySeconds,
                                    RestoreWorkerInterface* leader,
                                    CrustaceanCompletion);
uint64_t crustacean_candidate_gather(CrustaceanCandidate, int64_t minimum, CrustaceanRoster*, CrustaceanCompletion);
uint64_t crustacean_candidate_retire(CrustaceanCandidate, CrustaceanCompletion);
}

class CrustaceanEnlistment : NonCopyable {
public:
	CrustaceanEnlistment(const Database& database, UID id, const Value& interface = Value())
	  : interface(interface), candidate{ toCrustacean(id),
		                                 toCrustacean(database),
		                                 toCrustacean(this->interface),
		                                 CLIENT_KNOBS->TOO_MANY } {}
	CrustaceanEnlistment(const Database& database, const RestoreWorkerInterface& worker)
	  : CrustaceanEnlistment(database, worker.id(), restoreWorkerInterfaceValue(worker)) {}

	Future<Void> waitForOrders() const {
		return CrustaceanActor<Void>::run(
		    [&](auto completion) { return crustacean_candidate_wait_for_orders(candidate, completion); });
	}
	Future<int> stand(double delaySeconds, RestoreWorkerInterface* leader) const {
		return CrustaceanActor<int>::run([&](auto completion) {
			return crustacean_candidate_stand(candidate, delaySeconds, leader, completion);
		});
	}
	Future<Void> gather(int64_t minimum, CrustaceanRoster* roster) const {
		return CrustaceanActor<Void>::run(
		    [&](auto completion) { return crustacean_candidate_gather(candidate, minimum, roster, completion); });
	}
	Future<Void> retire() const {
		return CrustaceanActor<Void>::run(
		    [&](auto completion) { return crustacean_candidate_retire(candidate, completion); });
	}

private:
	const Value interface;
	const CrustaceanCandidate candidate;
};
