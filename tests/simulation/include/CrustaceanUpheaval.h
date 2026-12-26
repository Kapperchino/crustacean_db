#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "fdbclient/FDBTypes.h"

class CrustaceanUpheavalShardDesk {
public:
	virtual ~CrustaceanUpheavalShardDesk() {}
	virtual Future<Void> askAll() = 0;
	virtual size_t replicas() = 0;
	virtual void outcome(size_t place) = 0;
	virtual void complain(size_t place, const Error&) = 0;
	virtual void settle(size_t place) = 0;
};

class CrustaceanUpheavalSweepDesk {
public:
	virtual ~CrustaceanUpheavalSweepDesk() {}
	virtual void begin() = 0;
	virtual Future<Void> locate() = 0;
	virtual void askAll() = 0;
	virtual Future<Void> clusterChanged() = 0;
	virtual Future<Void> answered() = 0;
	virtual void forget() = 0;
	virtual void lamentSilence() = 0;
	virtual void complain(const Error&) = 0;
	virtual void conclude() = 0;
};

class CrustaceanUpheavalExclusionDesk {
public:
	virtual ~CrustaceanUpheavalExclusionDesk() {}
	virtual Future<Void> askDistributor() = 0;
	virtual void askCoordinators() = 0;
	virtual Future<Void> quorum() = 0;
	virtual void lamentSilence() = 0;
	virtual void conclude() = 0;
};

class CrustaceanUpheavalKnockDesk {
public:
	virtual ~CrustaceanUpheavalKnockDesk() {}
	virtual Future<Void> takeTurn() = 0;
	virtual void holdTurn() = 0;
	virtual Future<Void> ask() = 0;
	virtual void settle(bool isGranted) = 0;
};

class CrustaceanUpheavalRebootDesk {
public:
	virtual ~CrustaceanUpheavalRebootDesk() {}
	virtual Future<Void> listWorkers() = 0;
	virtual size_t requested() = 0;
	virtual bool worker(size_t place) = 0;
	virtual void knock(size_t place) = 0;
	virtual Future<Void> allHeard() = 0;
	virtual size_t silent() = 0;
	virtual void send(size_t place) = 0;
	virtual void settle(bool isGranted) = 0;
};

Future<Void> crustaceanInspectCheckpoint(CrustaceanUpheavalShardDesk*);
Future<Void> crustaceanSweepCheckpoints(CrustaceanUpheavalSweepDesk*, double patience, double moved);
Future<Void> crustaceanWeighExclusion(CrustaceanUpheavalExclusionDesk*);
Future<Void> crustaceanKnock(CrustaceanUpheavalKnockDesk*, double patience);
Future<Void> crustaceanReboot(CrustaceanUpheavalRebootDesk*);
