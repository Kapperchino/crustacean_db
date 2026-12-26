#pragma once
#include "CrustaceanDatabase.h"
#include "CrustaceanFlow.h"
#include "CrustaceanMetadata.h"
#include "CrustaceanRoster.h"
#include "fdbserver/DataDistribution.actor.h"

struct CrustaceanWiggleFound {
	CrustaceanServer server;
	CrustaceanTeamAnswer isPresent;
};
enum class CrustaceanWiggleStanding : int32_t { Unknown, Unsuited, Suited };
enum class CrustaceanWiggleCourse : int32_t { Stopped, Underway };
struct CrustaceanWiggleTempo {
	double delay, checkDelay, smallLoad, leastBalance;
	int64_t mostLightServers;
	CrustaceanTeamAnswer twinsComeFirst;
	CrustaceanTolerance tolerance;
};
struct CrustaceanWiggleCensus {
	size_t servers, machines;
	int32_t teamSize, twinTarget;
	CrustaceanTeamAnswer twinsComplete;
};
struct CrustaceanWiggleTeams {
	int32_t healthy, stuck, count;
};
struct CrustaceanWiggleQueue {
	void* context;
	void (*release)(void*);
	CrustaceanWiggleFound (*next)(void*);
	CrustaceanOperation* (*rest)(void*);
	CrustaceanWiggleStanding (*standing)(void*, CrustaceanServer);
	CrustaceanTeamAnswer (*isEmpty)(void*);
	void (*reportUnsuited)(void*);
};
struct CrustaceanWiggleGarden {
	void* context;
	CrustaceanServer distributor;
	DatabaseContext* database;
	CrustaceanTeamAnswer primary;
	void (*release)(void*);
	CrustaceanWiggleTempo (*tempo)();
	int32_t (*migration)(void*);
	CrustaceanTeamAnswer (*isChecked)();
	CrustaceanWiggleFound (*wiggling)(void*);
	void (*setWiggling)(void*, CrustaceanWiggleFound);
	CrustaceanPause (*pause)(void*);
	void (*setPause)(void*, CrustaceanPause);
	CrustaceanOperation* (*pauseChanged)(void*);
	CrustaceanWiggleCourse (*course)(void*);
	CrustaceanOperation* (*courseChanged)(void*);
	void (*mark)(void*, CrustaceanPause);
	CrustaceanWiggleCensus (*census)(void*);
	CrustaceanWiggleTeams (*teams)(void*);
	CrustaceanOperation* (*unhealthyMoves)(void*);
	CrustaceanOperation* (*averageShard)(void*);
	int32_t (*lightServers)(void*, int64_t);
	double (*balance)(void*, int64_t);
	CrustaceanTeamAnswer (*hasRoom)(void*);
	CrustaceanWiggleQueue (*queue)(void*);
	void (*row)(void*, CrustaceanServer, CrustaceanCollector<CrustaceanKey>);
	void (*announce)(void*, CrustaceanServer);
	CrustaceanOperation* (*announced)(void*);
	void (*requestNext)(void*);
	CrustaceanOperation* (*nextRequested)(void*);
	CrustaceanOperation* (*addDelay)(void*, double);
	CrustaceanOperation* (*clearDelay)(void*);
	CrustaceanOperation* (*stored)(void*);
	CrustaceanWiggleStanding (*standing)(void*, CrustaceanServer);
	CrustaceanOperation* (*erase)(void*, CrustaceanServer);
	CrustaceanOperation* (*calm)(void*);
	CrustaceanOperation* (*begin)(void*);
	CrustaceanOperation* (*exclude)(void*, CrustaceanServer);
	void (*includeAll)(void*);
	void (*recruitAgain)(void*);
	CrustaceanOperation* (*conclude)(void*, CrustaceanServer);
};
struct CrustaceanWiggleGardener {
	void* context;
	CrustaceanServer distributor;
	DatabaseContext* database;
	CrustaceanTeamAnswer primary;
	void (*release)(void*);
	void (*open)(void*);
	CrustaceanWiggleCourse (*course)(void*);
	void (*setCourse)(void*, CrustaceanWiggleCourse);
	CrustaceanOperation* (*restoreStats)(void*);
	CrustaceanOperation* (*resetStats)(void*);
	void (*launch)(void*);
	CrustaceanOperation* (*dismiss)(void*);
	void (*standDown)(void*);
};

extern "C" {
uint64_t crustacean_wiggle_next(CrustaceanWiggleQueue, CrustaceanCompletion);
uint64_t crustacean_wiggle_choose(CrustaceanWiggleGarden, CrustaceanCompletion);
uint64_t crustacean_wiggle_run(CrustaceanWiggleGarden, CrustaceanCompletion);
uint64_t crustacean_wiggle_follow(CrustaceanWiggleGardener, CrustaceanCompletion);
}

using CrustaceanWiggleLocality = std::vector<std::pair<Optional<Value>, Optional<Value>>>;
using CrustaceanWiggleMap = KeyBackedObjectMap<UID, StorageWiggleValue, decltype(IncludeVersion())>;

inline uint64_t encode(const StorageWiggleValue& value) {
	const CrustaceanServer server = crustaceanServer(value.id);
	return encode(Standalone<StringRef>(StringRef(reinterpret_cast<const uint8_t*>(&server), sizeof(server))));
}
inline uint64_t encode(const std::vector<std::pair<UID, StorageWiggleValue>>& stored) {
	return stored.empty() ? 0 : encode(StorageWiggleValue(stored.front().first));
}
inline UID crustaceanWiggled(const Standalone<StringRef>& text) {
	CrustaceanServer server;
	ASSERT(text.size() == sizeof(server));
	memcpy(&server, text.begin(), sizeof(server));
	return UID(server.high, server.low);
}
inline CrustaceanWiggleFound crustaceanFound(const Optional<UID>& server) {
	return { crustaceanServer(server.orDefault(UID())), crustaceanAnswer(server.present()) };
}

struct CrustaceanWiggleQueueContext {
	Reference<StorageWiggler> wiggler;
	CrustaceanWiggleLocality locality;
	DDTeamCollection* collection;
};
struct CrustaceanWiggleContext {
	DDTeamCollection* collection;
	AsyncVar<bool>* stopped;
	PromiseStream<Void> finished;
	FutureStream<Void> finishes;
	CrustaceanWiggleMap wiggling;
	CrustaceanWiggleLocality locality;
	Promise<int64_t> averageShard;
};
struct CrustaceanWiggleGardenerContext {
	DDTeamCollection* collection;
	PromiseStream<Void> finished;
	SignalableActorCollection wiggles{};
};
template <class Context>
void crustaceanDropped(void* context) {
	delete static_cast<Context*>(context);
}
