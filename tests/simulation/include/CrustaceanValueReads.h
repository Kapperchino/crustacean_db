#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "fdbclient/FDBTypes.h"

enum class CrustaceanReadingStep : int32_t { Locate, Ask, FallBack, Done };
enum class CrustaceanReadRecourse : int32_t { Fail, FallBack, Retry };
enum class CrustaceanReadBound : int32_t { Begin, End };
enum class CrustaceanReadExtent : int32_t { Empty, Rows };

struct CrustaceanReadFinding {
	int32_t isBackward, more, fromFirstKey, toLastKey;
};

extern "C" CrustaceanReadRecourse crustacean_usual_recourse(int32_t code);

class CrustaceanReadDesk {
public:
	virtual ~CrustaceanReadDesk() {}
	virtual Future<Void> start() { return Void(); }
	virtual CrustaceanReadingStep open() { return CrustaceanReadingStep::Locate; }
	virtual Future<Void> locate() = 0;
	virtual void prepare() = 0;
	virtual Optional<Error> stumble() { return Optional<Error>(); }
	virtual Future<Void> replaced() { return Never(); }
	virtual Future<Void> ask() = 0;
	virtual void countAnswer() = 0;
	virtual CrustaceanReadingStep accept() = 0;
	virtual Future<Void> fallBack() { return Void(); }
	virtual void mourn(const Error&) {}
	virtual CrustaceanReadRecourse recourse(const Error& error) { return crustacean_usual_recourse(error.code()); }
	virtual void logFailure(const Error&) = 0;
	virtual void forget() = 0;
	virtual void abandon() {}
};

class CrustaceanFallbackDesk {
public:
	virtual ~CrustaceanFallbackDesk() {}
	virtual Future<Void> resolve(CrustaceanReadBound) = 0;
	virtual CrustaceanReadExtent extent() = 0;
	virtual Future<Void> read() = 0;
	virtual CrustaceanReadFinding finding() = 0;
	virtual void finish(bool fromStart, bool toEnd) = 0;
};

class CrustaceanValueReachingDesk {
public:
	virtual ~CrustaceanValueReachingDesk() {}
	virtual Future<Void> proxiesChanged() = 0;
	virtual Future<Void> ask() = 0;
	virtual Version accept() = 0;
	virtual void complain(const Error&) = 0;
};

Future<Void> crustaceanRead(CrustaceanReadDesk*, double seconds, TaskPriority priority);
Future<Void> crustaceanReadResolved(CrustaceanFallbackDesk*);
Future<Void> crustaceanReachVersion(CrustaceanValueReachingDesk*, Version wanted, double seconds, TaskPriority priority, double jittered);
