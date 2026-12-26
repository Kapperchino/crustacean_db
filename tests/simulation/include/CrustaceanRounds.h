#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"

struct CrustaceanSpell {
	double total;
	double longest;
};

enum class CrustaceanProxyGeneration : int32_t { Same, Provisional, Recovered };

enum class CrustaceanMutationEffort : int32_t { Free, Write, ClearByShards, ClearByBytes };

class CrustaceanRoundsPatrolDesk {
public:
	virtual ~CrustaceanRoundsPatrolDesk() {}
	virtual void log(double elapsed) = 0;
};

class CrustaceanRoundsGaugeDesk {
public:
	virtual ~CrustaceanRoundsGaugeDesk() {}
	virtual CrustaceanSpell spell() = 0;
	virtual void settle(double busyness) = 0;
};

class CrustaceanRoundsLookoutDesk {
public:
	virtual ~CrustaceanRoundsLookoutDesk() {}
	virtual Future<Void> changed() = 0;
	virtual Future<Void> failed() = 0;
	virtual CrustaceanProxyGeneration generation() = 0;
	virtual double doubt() = 0;
	virtual void probe() = 0;
	virtual void adopt() = 0;
};

class CrustaceanRoundsRetriedDesk {
public:
	virtual ~CrustaceanRoundsRetriedDesk() {}
	virtual void begin() = 0;
	virtual void prepare() = 0;
	virtual Future<Void> read() = 0;
	virtual Future<Void> commit() = 0;
	virtual void conclude() = 0;
	virtual void complain(const Error&) = 0;
	virtual Future<Void> recover(const Error&) = 0;
};

class CrustaceanRoundsVigilDesk {
public:
	virtual ~CrustaceanRoundsVigilDesk() {}
	virtual Future<Void> overwritten() = 0;
	virtual Future<Void> armed() = 0;
	virtual Future<Void> tenant() = 0;
	virtual Future<Void> fired() = 0;
	virtual Future<Void> clusterChanged() = 0;
	virtual void restart() = 0;
	virtual void letGo() = 0;
};

class CrustaceanRoundsCostingDesk {
public:
	virtual ~CrustaceanRoundsCostingDesk() {}
	virtual size_t mutations() = 0;
	virtual CrustaceanMutationEffort effort(size_t place) = 0;
	virtual void countWrite(size_t place) = 0;
	virtual void beginClear(size_t place) = 0;
	virtual Future<Void> tenant() = 0;
	virtual Future<Void> weigh() = 0;
	virtual void countBytes(size_t place) = 0;
	virtual Future<Void> locate() = 0;
	virtual void countShards(size_t place) = 0;
	virtual void conclude() = 0;
};

class CrustaceanRoundsChartingDesk {
public:
	virtual ~CrustaceanRoundsChartingDesk() {}
	virtual void begin() = 0;
	virtual Future<Void> askTags() = 0;
	virtual size_t ranges() = 0;
	virtual Future<Void> askShards(size_t place) = 0;
	virtual void noteShards() = 0;
	virtual void conclude() = 0;
};

Future<Void> crustaceanPatrol(CrustaceanRoundsPatrolDesk*, double interval);
Future<Void> crustaceanMeasureBusyness(CrustaceanRoundsGaugeDesk*, double interval, double start, double full);
Future<Void> crustaceanLookOut(CrustaceanRoundsLookoutDesk*);
Future<Void> crustaceanPersevere(CrustaceanRoundsRetriedDesk*);
Future<Void> crustaceanKeepVigil(CrustaceanRoundsVigilDesk*);
Future<Void> crustaceanEstimateCost(CrustaceanRoundsCostingDesk*);
Future<Void> crustaceanChart(CrustaceanRoundsChartingDesk*);
