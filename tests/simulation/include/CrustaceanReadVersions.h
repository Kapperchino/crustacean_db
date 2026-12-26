#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "fdbclient/FDBTypes.h"

enum class CrustaceanReach : int32_t { Key, Range };

struct CrustaceanGrvContact {
	double confirmed, contacted, delay;
};

class CrustaceanGrvLocatingDesk {
public:
	virtual ~CrustaceanGrvLocatingDesk() {}
	virtual Future<Void> backOff() = 0;
	virtual void countRequest() = 0;
	virtual Future<Void> proxiesChanged() = 0;
	virtual Future<Void> ask() = 0;
	virtual size_t accept() = 0;
	virtual void remember(size_t shard) = 0;
	virtual void conclude() = 0;
	virtual void lamentOverload(const Error&) = 0;
};

class CrustaceanGrvWarmingDesk {
public:
	virtual ~CrustaceanGrvWarmingDesk() {}
	virtual Future<Void> start() = 0;
	virtual Future<Void> locate() = 0;
	virtual bool remainder() = 0;
	virtual int64_t mostRanges() = 0;
	virtual void advance() = 0;
	virtual void beginReading() = 0;
	virtual Future<Void> readVersion() = 0;
	virtual Future<Void> recover(const Error&) = 0;
};

class CrustaceanGrvConsultingDesk {
public:
	virtual ~CrustaceanGrvConsultingDesk() {}
	virtual void begin() = 0;
	virtual void prepare() = 0;
	virtual Future<Void> proxiesChanged() = 0;
	virtual Future<Void> ask() = 0;
	virtual bool accept() = 0;
	virtual void complain(const Error&) = 0;
};

class CrustaceanGrvGatheringDesk {
public:
	virtual ~CrustaceanGrvGatheringDesk() {}
	virtual CrustaceanOperation* hear() = 0;
	virtual CrustaceanOperation* latency() = 0;
	virtual Future<Void> collected() = 0;
	virtual size_t take() = 0;
	virtual void countFull() = 0;
	virtual void countExpired() = 0;
	virtual void sample(double latency) = 0;
	virtual void dispatch() = 0;
};

class CrustaceanGrvArrivalDesk {
public:
	virtual ~CrustaceanGrvArrivalDesk() {}
	virtual Future<Void> reply() = 0;
	virtual void note() = 0;
	virtual bool isLockedOut() = 0;
	virtual void countCompleted() = 0;
	virtual bool isThrottled() = 0;
	virtual void countThrottled() = 0;
	virtual void publish() = 0;
};

class CrustaceanGrvRenewingDesk {
public:
	virtual ~CrustaceanGrvRenewingDesk() {}
	virtual bool isOff() = 0;
	virtual Future<Void> refresh() = 0;
	virtual double confirmed() = 0;
	virtual double contacted() = 0;
	virtual void describe(const CrustaceanGrvContact& contact, double now) = 0;
	virtual Future<Void> readVersion() = 0;
	virtual void renewed(double asked, double delay) = 0;
	virtual void lament(const Error&) = 0;
	virtual Future<Void> recover(const Error&) = 0;
	virtual Future<Void> backOff() = 0;
	virtual void fail(const Error&) = 0;
};

Future<Void> crustaceanLocate(CrustaceanGrvLocatingDesk*, CrustaceanReach reach);
Future<Void> crustaceanWarm(CrustaceanGrvWarmingDesk*, int64_t rangesPerRequest);
Future<Void> crustaceanConsult(CrustaceanGrvConsultingDesk*, bool complainsAlways);
Future<Void> crustaceanGather(CrustaceanGrvGatheringDesk*, size_t mostRequests, double longest);
Future<Void> crustaceanArrive(CrustaceanGrvArrivalDesk*);
Future<Void> crustaceanRenew(CrustaceanGrvRenewingDesk*, double longestLag, double longestSilence);
