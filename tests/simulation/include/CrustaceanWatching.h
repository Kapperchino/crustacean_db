#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "fdbclient/FDBTypes.h"

class CrustaceanValueWatchingDesk {
public:
	virtual ~CrustaceanValueWatchingDesk() {}
	virtual Future<Void> locate() = 0;
	virtual void begin() = 0;
	virtual Future<Version> ask(Version) = 0;
	virtual Future<Void> clusterChanged() = 0;
	virtual void answered() = 0;
	virtual Future<Version> committed(Version) = 0;
	virtual void forget() = 0;
	virtual void explain(const Error&) = 0;
	virtual void settle(Version) = 0;
};

Future<Void> crustaceanWatchValue(CrustaceanValueWatchingDesk*, Version version, double moved, double overloaded, double repeated, TaskPriority priority);
