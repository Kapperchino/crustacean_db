#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "fdbclient/FDBTypes.h"

enum class CrustaceanFeedEntry : int32_t { Known, Missing };

struct CrustaceanFeedDelivery {
	int64_t first, last, leastOfServer;
	int32_t hasMutations, isLatest;
};

struct CrustaceanFeedUse {
	double since;
	int32_t isActive;
};

class CrustaceanFeedProgressDesk {
public:
	virtual ~CrustaceanFeedProgressDesk() {}
	virtual Version end() = 0;
	virtual Version returned() = 0;
	virtual Version mostSeen() = 0;
	virtual bool isCaughtUp() = 0;
	virtual bool isConsumed() = 0;
	virtual Future<Void> serversReach(Version) = 0;
	virtual Optional<Future<Void>> serversDrained() = 0;
	virtual Future<Void> returns(Version) = 0;
	virtual Future<Void> consumed() = 0;
	virtual Future<Void> restarted() = 0;
	virtual Future<Void> standingChanged() = 0;
	virtual void advance(Version) = 0;
};

class CrustaceanFeedRelayDesk {
public:
	virtual ~CrustaceanFeedRelayDesk() {}
	virtual Future<Void> failed() = 0;
	virtual bool isCurrent() = 0;
	virtual bool isConsumed() = 0;
	virtual Future<Void> consumed() = 0;
	virtual Version returned() = 0;
	virtual Version next() = 0;
	virtual void advance(Version) = 0;
	virtual CrustaceanOperation* hear() = 0;
	virtual CrustaceanFeedDelivery adopt() = 0;
	virtual void deliver() = 0;
	virtual void catchUp() = 0;
	virtual Version serverVersion() = 0;
	virtual void raiseServer(Version) = 0;
};

class CrustaceanFeedFollowDesk {
public:
	virtual ~CrustaceanFeedFollowDesk() {}
	virtual Version begin() = 0;
	virtual void startOver() = 0;
	virtual Future<Void> findRange() = 0;
	virtual Future<Void> locate() = 0;
	virtual size_t settlePlaces() = 0;
	virtual std::vector<int32_t> failedReplicas(size_t place) = 0;
	virtual void choose(size_t place, size_t replica) = 0;
	virtual Optional<Future<Void>> stumble() = 0;
	virtual Future<Void> awaitReplica(size_t place) = 0;
	virtual Future<Void> read() = 0;
	virtual void letGo() = 0;
	virtual void countFatal() = 0;
	virtual void endMutations(const Error&) = 0;
	virtual void endProgress(const Error&) = 0;
	virtual void fallBehind() = 0;
	virtual void forget() = 0;
	virtual void lamentRetry(const Error&, bool isMoving) = 0;
	virtual void lamentEnd(const Error&) = 0;
};

class CrustaceanFeedRegistryDesk {
public:
	virtual ~CrustaceanFeedRegistryDesk() {}
	virtual bool isCached() = 0;
	virtual void prepare() = 0;
	virtual Future<Version> readVersion() = 0;
	virtual void reset() = 0;
	virtual Future<Void> read() = 0;
	virtual CrustaceanFeedEntry entry() = 0;
	virtual void complain() = 0;
	virtual void keep() = 0;
	virtual Future<Void> recover(const Error&) = 0;
};

class CrustaceanFeedRecordDesk {
public:
	virtual ~CrustaceanFeedRecordDesk() {}
	virtual void prepare() = 0;
	virtual Future<Void> read() = 0;
	virtual CrustaceanFeedEntry entry() = 0;
	virtual Version popped() = 0;
	virtual void complain() = 0;
	virtual void write() = 0;
	virtual Future<Void> commit() = 0;
	virtual Future<Void> recover(const Error&) = 0;
};

class CrustaceanFeedPoppingDesk {
public:
	virtual ~CrustaceanFeedPoppingDesk() {}
	virtual void popCached() = 0;
	virtual Future<Void> findRange() = 0;
	virtual Future<int64_t> locate() = 0;
	virtual bool isEveryoneReachable() = 0;
	virtual Future<Void> ask() = 0;
	virtual Future<Void> popByTransaction() = 0;
	virtual void forget() = 0;
};

class CrustaceanFeedOverlapDesk {
public:
	virtual ~CrustaceanFeedOverlapDesk() {}
	virtual Future<int64_t> locate() = 0;
	virtual void complain() = 0;
	virtual Future<Void> ask() = 0;
	virtual void forget() = 0;
};

class CrustaceanFeedPaceDesk {
public:
	virtual ~CrustaceanFeedPaceDesk() {}
	virtual Version version() = 0;
	virtual Version desired() = 0;
	virtual Future<Void> reaches(Version) = 0;
	virtual Future<Void> desires(Version) = 0;
	virtual Future<Version> ask(Version) = 0;
	virtual void advance(Version) = 0;
};

class CrustaceanFeedFlushDesk {
public:
	virtual ~CrustaceanFeedFlushDesk() {}
	virtual bool isWanted() = 0;
	virtual Future<Void> changed() = 0;
	virtual void begin() = 0;
	virtual Future<Void> commit() = 0;
};

class CrustaceanFeedShelfDesk {
public:
	virtual ~CrustaceanFeedShelfDesk() {}
	virtual Future<Void> filled() = 0;
	virtual std::vector<CrustaceanFeedUse> uses() = 0;
	virtual void discard(size_t position) = 0;
};

class CrustaceanFeedFillingDesk {
public:
	virtual ~CrustaceanFeedFillingDesk() {}
	virtual Future<Void> read() = 0;
	virtual bool shelve() = 0;
};

Future<Void> crustaceanReachFeed(CrustaceanFeedProgressDesk*, Version version);
Future<Void> crustaceanRelayFeed(CrustaceanFeedRelayDesk*);
Future<Void> crustaceanFollowFeed(CrustaceanFeedFollowDesk*, double shortestPause);
Future<Void> crustaceanFindFeedRange(CrustaceanFeedRegistryDesk*, Version begin, double rest);
Future<Void> crustaceanPopFeedRecord(CrustaceanFeedRecordDesk*, Version version);
Future<Void> crustaceanPopFeed(CrustaceanFeedPoppingDesk*, double patience);
Future<Void> crustaceanFindOverlapping(CrustaceanFeedOverlapDesk*, int64_t mostPlaces, double rest);
Future<Void> crustaceanKeepFeedPace(CrustaceanFeedPaceDesk*, double batch, double rest);
Future<Void> crustaceanFlushFeedCache(CrustaceanFeedFlushDesk*);
Future<Void> crustaceanTidyFeedCache(CrustaceanFeedShelfDesk*, double expiry);
Future<Void> crustaceanFillFeedCache(CrustaceanFeedFillingDesk*);
