#pragma once
#include "CrustaceanMoves.h"
#include "CrustaceanTracking.h"
#include "fdbclient/Audit.h"
#include "fdbserver/DDSharedContext.h"
#include "fdbserver/DDTxnProcessor.h"

struct CrustaceanMoveOffice {
	UID id;
	Database cx;
	Reference<IDDTxnProcessor> db;
	Reference<DDSharedContext> context;
	PromiseStream<Future<Void>> background;
};
struct CrustaceanScrubRules {
	int32_t tasks;
	int32_t retries;
	int32_t bytesPerSecond;
	int32_t verbose;
	int32_t kept;
	int32_t regionRows;
	int32_t regionBytes;
	uint64_t release;
};
struct CrustaceanScrubOrder {
	int32_t kind;
	int32_t engine;
	CrustaceanSpan keys;
};
struct CrustaceanDesk;

extern "C" {
const CrustaceanDesk* crustacean_desk_open(CrustaceanMoveOffice*, const CrustaceanScrubRules*);
void crustacean_desk_close(const CrustaceanDesk*);
void crustacean_desk_hold(const CrustaceanDesk*, CrustaceanLease);
int32_t crustacean_desk_claim(const CrustaceanDesk*);
uint64_t crustacean_desk_resume(const CrustaceanDesk*, CrustaceanCompletion);
uint64_t crustacean_desk_request(const CrustaceanDesk*,
                                 const CrustaceanScrubOrder*,
                                 CrustaceanMoveRequest*,
                                 CrustaceanCompletion);
uint64_t crustacean_desk_cancel(const CrustaceanDesk*,
                                int32_t kind,
                                CrustaceanId audit,
                                CrustaceanMoveRequest*,
                                CrustaceanCompletion);
}

class CrustaceanAudits : NonCopyable {
public:
	CrustaceanAudits(UID id,
	                 Reference<IDDTxnProcessor> db,
	                 Reference<DDSharedContext> context,
	                 PromiseStream<Future<Void>> background);
	~CrustaceanAudits() { crustacean_desk_close(desk); }

	void hold(const MoveKeysLock& lock) { crustacean_desk_hold(desk, toCrustacean(lock)); }
	void resumeOnce();
	Future<Void> handle(const TriggerAuditRequest&);

private:
	PromiseStream<Future<Void>> background;
	const CrustaceanDesk* desk;
};
