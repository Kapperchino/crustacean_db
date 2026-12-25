#pragma once
#include "CrustaceanMoveTransaction.h"
#include "CrustaceanShards.h"
#include "fdbclient/StorageServerInterface.h"
#include "fdbserver/MoveKeys.actor.h"

struct CrustaceanWork;

struct CrustaceanMover {
	Database cx;
	UID id;
	const DDEnabledState* ddEnabledState = nullptr;
	FlowLock* locks[3] = {};
	std::map<UID, StorageServerInterface> ownTwins;
	std::map<UID, StorageServerInterface>* twins = &ownTwins;
	Promise<Void> complete;
	PromiseStream<Future<Void>> helpers;
};

struct CrustaceanMoveRules {
	int32_t tagged;
	int32_t rangeRows;
	int32_t rangeBytes;
	int32_t shardRows;
	int32_t shardBytes;
	int32_t auditRows;
	int32_t auditBytes;
	int32_t auditRetries;
	int32_t auditsBefore;
	int32_t auditsAfter;
	int32_t encodedLocations;
	double addedSources;
	double readyPause;
	double readyTimeout;
	double twinPatience;
	double removalPause;
	int32_t tagSkips;
	int32_t mirroredTwins;
	int32_t sourceRows;
	double enabledPause;
	double leasePause;
	int32_t moveSeverity;
};

struct CrustaceanLease {
	CrustaceanId previousOwner;
	CrustaceanId owner;
	CrustaceanId previousWrite;
};

struct CrustaceanBooking {
	CrustaceanId id;
	CrustaceanSpan keys;
	CrustaceanMoveIds team;
	CrustaceanMoveIds healthy;
	CrustaceanLease lease;
	int32_t remote;
	int32_t cancelRivals;
};

struct CrustaceanRecruit {
	CrustaceanId id;
	CrustaceanId pair;
	CrustaceanKey datacenter;
	CrustaceanMoveKeys bans;
	CrustaceanMoveKeys bansByPlace;
	CrustaceanKey listing;
};

struct CrustaceanEnrolled {
	int64_t version;
	int32_t locality;
	int32_t tag;
};

struct CrustaceanPair {
	CrustaceanKey key, value;
};

struct CrustaceanPairs {
	const CrustaceanPair* first;
	size_t count;
};

struct CrustaceanFounder {
	CrustaceanId id;
	CrustaceanKey datacenter;
	CrustaceanKey listing;
	CrustaceanPairs entries;
};

struct CrustaceanFounders {
	const CrustaceanFounder* first;
	size_t count;
};

extern "C" {
uint64_t crustacean_move_work_start(CrustaceanWork*, CrustaceanCompletion);
uint64_t crustacean_move_start(CrustaceanMover*, const CrustaceanBooking*, CrustaceanCompletion);
uint64_t crustacean_move_finish(CrustaceanMover*, const CrustaceanBooking*, CrustaceanCompletion);
uint64_t crustacean_move_transfer(CrustaceanMover*, const CrustaceanBooking*, CrustaceanCompletion);
uint64_t crustacean_move_clean_up(CrustaceanMover*,
                                  CrustaceanId,
                                  CrustaceanSpan keys,
                                  CrustaceanLease,
                                  int32_t hasHelpers,
                                  CrustaceanCompletion);
uint64_t crustacean_lease_read(CrustaceanMover*, CrustaceanLease*, CrustaceanCompletion);
uint64_t crustacean_lease_take(CrustaceanMover*, CrustaceanLease*, CrustaceanCompletion);
uint64_t crustacean_lease_check(CrustaceanMover*, CrustaceanMoveTransaction*, CrustaceanLease, CrustaceanCompletion);
uint64_t crustacean_server_enroll(CrustaceanMover*,
                                  const CrustaceanRecruit*,
                                  CrustaceanEnrolled*,
                                  CrustaceanCompletion);
uint64_t crustacean_server_dismiss(CrustaceanMover*,
                                   CrustaceanId server,
                                   CrustaceanId pair,
                                   CrustaceanLease,
                                   CrustaceanCompletion);
uint64_t crustacean_server_forfeit(CrustaceanMover*,
                                   CrustaceanId server,
                                   CrustaceanMoveIds heirs,
                                   CrustaceanLease,
                                   CrustaceanCompletion);
uint64_t crustacean_server_vacancy(CrustaceanMoveTransaction*, CrustaceanId server, CrustaceanCompletion);
void crustacean_founding_writes(CrustaceanFounders,
                                int32_t tagged,
                                CrustaceanId change,
                                CrustaceanId shard,
                                void* context,
                                void (*visit)(void* context, CrustaceanPair));
}

inline UID toId(const CrustaceanId& id) {
	return UID(id.part[0], id.part[1]);
}
inline std::vector<UID> toIds(const CrustaceanMoveIds& ids) {
	return std::vector<UID>(ids.first, ids.first + ids.count);
}
inline CrustaceanLease toCrustacean(const MoveKeysLock& lock) {
	return { toCrustacean(lock.prevOwner), toCrustacean(lock.myOwner), toCrustacean(lock.prevWrite) };
}

inline MoveKeysLock toMoveKeysLock(const CrustaceanLease& lease) {
	MoveKeysLock lock;
	lock.prevOwner = toId(lease.previousOwner);
	lock.myOwner = toId(lease.owner);
	lock.prevWrite = toId(lease.previousWrite);
	return lock;
}

inline CrustaceanMover* openMover(const Database& cx,
                                  const UID& id,
                                  const DDEnabledState* ddEnabledState = nullptr) {
	auto mover = new CrustaceanMover();
	mover->cx = cx;
	mover->id = id;
	mover->ddEnabledState = ddEnabledState;
	return mover;
}
