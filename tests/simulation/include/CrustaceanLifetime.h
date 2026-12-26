#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "fdbclient/FDBTypes.h"

enum class CrustaceanManner : int32_t { WithOwnWrites, Directly };
enum class CrustaceanWatchSighting : int32_t { Expected, Overwritten };
enum class CrustaceanReaction : int32_t { Forget, Trigger, Remember };
enum class CrustaceanEnd : int32_t { Settled, Sought };

struct CrustaceanRetries {
	int32_t made, most;
};

class CrustaceanSessionDesk {
public:
	virtual ~CrustaceanSessionDesk() {}
	virtual int32_t apiVersion() = 0;
	virtual Future<Void> interruption() = 0;
	virtual Optional<Error> interrupted() = 0;
	virtual void interrupt(const Error&) = 0;
	virtual void renew() = 0;
	virtual void beginCommit() = 0;
	virtual void withdrawCommit() = 0;
	virtual Optional<Future<Void>> commitSpecialKeys() = 0;
	virtual Future<Void> readsFinished() = 0;
	virtual CrustaceanManner manner() = 0;
	virtual void stashRanges() = 0;
	virtual void handOverWrites() = 0;
	virtual bool losesCommit(CrustaceanManner) = 0;
	virtual void loseCommit() = 0;
	virtual Future<Void> commit() = 0;
	virtual void logSuccess() = 0;
	virtual void startOver() = 0;
	virtual void discard() = 0;
	virtual void complain(const Error&) = 0;
	virtual CrustaceanRetries retries() = 0;
	virtual void keepRetries(int32_t) = 0;
	virtual Future<Void> recover(const Error&) = 0;
	virtual void logRetry(const Error&) = 0;
};

class CrustaceanFlightDesk {
public:
	virtual ~CrustaceanFlightDesk() {}
	virtual Future<Void> readVersion() = 0;
	virtual void interrupt(const Error&) = 0;
	virtual Future<Void> commit() = 0;
};

class CrustaceanDeadlineDesk {
public:
	virtual ~CrustaceanDeadlineDesk() {}
	virtual void interrupt(const Error&) = 0;
};

class CrustaceanWatchedDesk {
public:
	virtual ~CrustaceanWatchedDesk() {}
	virtual Future<Void> read() = 0;
	virtual void finishReading() = 0;
	virtual Future<Void> interruption() = 0;
	virtual Future<Void> triggered() = 0;
	virtual void trigger() = 0;
	virtual CrustaceanWatchSighting adopt() = 0;
	virtual Future<Void> watch() = 0;
};

class CrustaceanPassageDesk {
public:
	virtual ~CrustaceanPassageDesk() {}
	virtual Key lastKey() = 0;
	virtual Future<Key> findEnd() = 0;
	virtual void moveEnd(KeyRef) = 0;
	virtual Future<Void> read() = 0;
	virtual size_t rows() = 0;
	virtual KeyRef key(size_t) = 0;
	virtual void keep(size_t) = 0;
};

Future<Void> crustaceanCommit(CrustaceanSessionDesk*);
Future<Void> crustaceanRetry(CrustaceanSessionDesk*, const Error&);
Future<Void> crustaceanFinishLostCommit(CrustaceanFlightDesk*);
Future<Void> crustaceanExpire(CrustaceanDeadlineDesk*, double end, double interval);
Future<Void> crustaceanWatch(CrustaceanWatchedDesk*);
Future<Void> crustaceanReadThrough(CrustaceanPassageDesk*, CrustaceanEnd);
CrustaceanReaction crustaceanReaction(bool isTriggered,
                                      const Optional<Optional<Value>>& read,
                                      const Optional<Optional<Value>>& written,
                                      const Optional<Optional<ValueRef>>& value);
