#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "fdbclient/FDBTypes.h"
#include <utility>
#include <vector>

enum class CrustaceanCacheMark : int32_t { Cached, Uncached, Strange };

class CrustaceanUpkeepRelabelingDesk {
public:
	virtual ~CrustaceanUpkeepRelabelingDesk() {}
	virtual void letGo() = 0;
	virtual Future<Void> triggered() = 0;
	virtual void renew() = 0;
	virtual Future<Void> read() = 0;
	virtual std::vector<std::pair<KeyRef, CrustaceanCacheMark>> borders() = 0;
	virtual void relabel(KeyRangeRef span) = 0;
	virtual void forgetServers() = 0;
	virtual Future<Void> recover(const Error&) = 0;
	virtual void complain(const Error&) = 0;
};

class CrustaceanUpkeepFollowingDesk {
public:
	virtual ~CrustaceanUpkeepFollowingDesk() {}
	virtual Future<Void> triggered() = 0;
	virtual Future<Void> refresh() = 0;
	virtual Future<Void> adopt() = 0;
	virtual void relax() = 0;
	virtual Future<Void> recover(const Error&) = 0;
	virtual Future<Void> backOff() = 0;
	virtual void complain(const Error&) = 0;
};

class CrustaceanUpkeepQuarantineDesk {
public:
	virtual ~CrustaceanUpkeepQuarantineDesk() {}
	virtual CrustaceanOperation* hear() = 0;
	virtual bool suspect() = 0;
	virtual void begin() = 0;
	virtual void write() = 0;
	virtual Future<Void> commit() = 0;
	virtual Future<Void> recover(const Error&) = 0;
	virtual void giveUp() = 0;
	virtual void letGo() = 0;
};

class CrustaceanUpkeepGreetingDesk {
public:
	virtual ~CrustaceanUpkeepGreetingDesk() {}
	virtual bool coordinator() = 0;
	virtual Future<Void> changed() = 0;
	virtual Optional<Future<Void>> resolve() = 0;
	virtual void connect() = 0;
	virtual Future<Void> answered() = 0;
	virtual bool answer() = 0;
	virtual Future<Void> packetSeen() = 0;
	virtual bool packet() = 0;
};

Future<Void> crustaceanRelabelCaches(CrustaceanUpkeepRelabelingDesk*);
Future<Void> crustaceanFollowCaches(CrustaceanUpkeepFollowingDesk*);
Future<Void> crustaceanQuarantineTwins(CrustaceanUpkeepQuarantineDesk*);
Future<Void> crustaceanGreetCluster(CrustaceanUpkeepGreetingDesk*);
