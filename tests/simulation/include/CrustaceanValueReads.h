#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "fdbclient/FDBTypes.h"

class CrustaceanValueReadDesk {
public:
	virtual ~CrustaceanValueReadDesk() {}
	virtual Future<Void> start() = 0;
	virtual void open() = 0;
	virtual Future<Void> locate() = 0;
	virtual void prepare() = 0;
	virtual Optional<Error> stumble() = 0;
	virtual Future<Void> replaced() = 0;
	virtual Future<Void> ask() = 0;
	virtual void countAnswer() = 0;
	virtual void accept() = 0;
	virtual void mourn() = 0;
	virtual void logFailure(const Error&) = 0;
	virtual void forget() = 0;
};

class CrustaceanValueReachingDesk {
public:
	virtual ~CrustaceanValueReachingDesk() {}
	virtual Future<Void> proxiesChanged() = 0;
	virtual Future<Void> ask() = 0;
	virtual Version accept() = 0;
	virtual void complain(const Error&) = 0;
};

Future<Void> crustaceanReadValue(CrustaceanValueReadDesk*, double seconds, TaskPriority priority);
Future<Void> crustaceanReachVersion(CrustaceanValueReachingDesk*, Version wanted, double seconds, TaskPriority priority, double jittered);
