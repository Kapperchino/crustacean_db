#pragma once
#include "CrustaceanTracking.h"
#include "fdbserver/DataDistributorInterface.h"
#include "fdbserver/MoveKeys.actor.h"
#include "fdbserver/ServerDBInfo.h"

struct CrustaceanStudio {
	Reference<AsyncVar<ServerDBInfo> const> db;
	DDEnabledState* distribution;
};
struct CrustaceanLedger;

extern "C" {
CrustaceanLedger* crustacean_ledger_open(CrustaceanStudio*);
void crustacean_ledger_close(CrustaceanLedger*);
uint64_t crustacean_ledger_request(CrustaceanLedger*,
                                   CrustaceanId snapshot,
                                   CrustaceanKey payload,
                                   CrustaceanMoveRequest*,
                                   CrustaceanCompletion);
uint64_t crustacean_caches_watch(DatabaseContext*, CrustaceanCompletion);
}

class CrustaceanSnapshots : NonCopyable {
public:
	CrustaceanSnapshots(Reference<AsyncVar<ServerDBInfo> const> const& db, DDEnabledState* distribution)
	  : ledger(crustacean_ledger_open(new CrustaceanStudio{ db, distribution })) {}
	~CrustaceanSnapshots() { crustacean_ledger_close(ledger); }

	Future<Void> handle(const DistributorSnapRequest& request) {
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion c) {
			return crustacean_ledger_request(
			    ledger, toCrustacean(request.snapUID), toCrustacean(request.snapPayload), toRequest(request), c);
		});
	}

private:
	CrustaceanLedger* ledger;
};

inline Future<Void> cacheServerWatcher(Database* db) {
	return CrustaceanActor<Void>::run(
	    [&](CrustaceanCompletion c) { return crustacean_caches_watch(db->getPtr(), c); });
}
