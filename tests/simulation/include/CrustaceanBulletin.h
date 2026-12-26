#pragma once
#include "CrustaceanGuard.h"
#include "fdbserver/DDTxnProcessor.h"
#include "fdbserver/ExclusionTracker.actor.h"

enum class CrustaceanBulletinRoll : int32_t { Known, Excluded, Failed };
enum class CrustaceanBulletinAcquaintance : int32_t { Foreign, Unchanged, Changed, Recruiting, Unknown };
enum class CrustaceanBulletinInquiry : int32_t { ByServers, ByWorth };
struct CrustaceanBulletinRolls {
	size_t known, excluded, failed;
};
struct CrustaceanBulletinEnrolment {
	CrustaceanTeamAnswer excluded, failed;
	CrustaceanBan ban;
};
struct CrustaceanBulletinGate {
	void* context;
	CrustaceanServer distributor;
	CrustaceanTeamAnswer primary;
	void (*release)(void*);
	CrustaceanOperation* (*changed)(void*);
	CrustaceanBulletinRolls (*open)(void*);
	CrustaceanBulletinEnrolment (*enrolment)(void*, CrustaceanBulletinRoll, size_t);
	void (*ban)(void*, CrustaceanBulletinRoll, size_t, CrustaceanBan);
	void (*recruitAgain)(void*);
};
struct CrustaceanBulletinRefuge {
	void* context;
	CrustaceanServer distributor;
	DatabaseContext* database;
	double versionsPerSecond;
	void (*release)(void*);
	void (*shelteredZone)(void*, CrustaceanCollector<CrustaceanKey>);
	void (*shelter)(void*, CrustaceanKey);
	void (*endShelter)(void*);
};
struct CrustaceanBulletinRegistrar {
	void* context;
	CrustaceanServer distributor;
	CrustaceanTeamAnswer primary;
	void (*release)(void*);
	void (*datacenter)(void*, CrustaceanCollector<CrustaceanKey>);
	int32_t (*replicas)(void*);
	CrustaceanOperation* (*prepared)(void*);
	CrustaceanOperation* (*calm)(void*);
	CrustaceanOperation* (*update)(void*, int32_t);
};
struct CrustaceanBulletinDirectory {
	void* context;
	CrustaceanServer distributor;
	double interval;
	void (*release)(void*);
	CrustaceanOperation* (*fetch)(void*);
	CrustaceanOperation* (*removed)(void*);
	size_t (*servers)(void*);
	CrustaceanBulletinAcquaintance (*acquaintance)(void*, size_t);
	void (*announceChange)(void*, size_t);
	void (*admit)(void*, size_t);
	void (*close)(void*);
};
struct CrustaceanBulletinObituary {
	void* context;
	CrustaceanServer distributor;
	double delay;
	void (*release)(void*);
	void (*identity)(void*, CrustaceanCollector<CrustaceanKey>);
	void (*description)(void*, CrustaceanCollector<CrustaceanKey>);
	void (*shards)(void*, CrustaceanCollector<CrustaceanSpan>);
	CrustaceanOperation* (*measure)(void*, CrustaceanSpan);
};
struct CrustaceanBulletinSiren {
	void* context;
	CrustaceanServer distributor;
	double patience;
	void (*release)(void*);
	CrustaceanTeamAnswer (*lacksHealthyTeams)(void*);
	CrustaceanOperation* (*changed)(void*);
	CrustaceanOperation* (*build)(void*);
};
struct CrustaceanBulletinCounter {
	void* context;
	void (*release)(void*);
	CrustaceanOperation* (*next)(void*);
	CrustaceanBulletinInquiry (*inquiry)(void*);
	void (*answerByServers)(void*);
	void (*seek)(void*);
};

extern "C" {
uint64_t crustacean_bulletin_keep_gate(CrustaceanBulletinGate, CrustaceanCompletion);
uint64_t crustacean_bulletin_watch_zone(CrustaceanBulletinRefuge, CrustaceanCompletion);
uint64_t crustacean_bulletin_update_replicas(CrustaceanBulletinRegistrar, CrustaceanCompletion);
uint64_t crustacean_bulletin_follow_directory(CrustaceanBulletinDirectory, CrustaceanCompletion);
uint64_t crustacean_bulletin_mourn(CrustaceanBulletinObituary, CrustaceanCompletion);
uint64_t crustacean_bulletin_keep_teams_healthy(CrustaceanBulletinSiren, CrustaceanCompletion);
uint64_t crustacean_bulletin_serve_teams(CrustaceanBulletinCounter, CrustaceanCompletion);
}

struct CrustaceanBulletinGateContext {
	DDTeamCollection* collection;
	ExclusionTracker tracker;
	std::vector<AddressExclusion> known, excluded, failed;
};
struct CrustaceanBulletinRegistrarContext {
	DDTeamCollection* collection;
	Optional<Key> datacenter;
	std::vector<Future<Void>> updates;
};
struct CrustaceanBulletinDirectoryContext {
	DDTeamCollection* collection;
	FutureStream<Void> removals;
	const DDEnabledState* enabled;
	Future<ServerWorkerInfos> fetched;
};
struct CrustaceanBulletinObituaryContext {
	DDTeamCollection* collection;
	Reference<TCTeamInfo> team;
};
struct CrustaceanBulletinCounterContext {
	DDTeamCollection* collection;
	TeamCollectionInterface interface;
	Future<GetTeamRequest> request;
};
