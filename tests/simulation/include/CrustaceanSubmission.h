#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "fdbclient/IdempotencyId.actor.h"
#include "fdbclient/NativeAPI.actor.h"

enum class CrustaceanCommitMoment : int32_t { BeforeStart, AfterCommit };
enum class CrustaceanFinding : int32_t { Absent, Committed };

struct CrustaceanCommitRecord {
	int64_t version;
	uint16_t batch;
};

struct CrustaceanPeriod {
	int64_t first, last;
};

struct CrustaceanCommitSighting {
	int32_t retries;
	int64_t read, expired;
	CrustaceanPeriod period;
};

class CrustaceanDecoyDesk {
public:
	virtual ~CrustaceanDecoyDesk() {}
	virtual Future<Void> commit(int retries) = 0;
	virtual void lament(const Error&, int retries) = 0;
	virtual Future<Void> recover(const Error&) = 0;
};

class CrustaceanInquestDesk {
public:
	virtual ~CrustaceanInquestDesk() {}
	virtual Future<Version> expiredVersion() = 0;
	virtual Future<Version> readVersion() = 0;
	virtual void sight(const CrustaceanCommitSighting&) = 0;
	virtual Future<RangeResult> rows(KeyRangeRef keys) = 0;
	virtual void conclude(CrustaceanFinding, int retries) = 0;
	virtual void lament(const Error&, int retries) = 0;
	virtual Future<Void> recover(const Error&) = 0;
};

class CrustaceanSubmitterDesk {
public:
	virtual ~CrustaceanSubmitterDesk() {}
	virtual Future<Void> start() = 0;
	virtual bool misfires(CrustaceanCommitMoment) = 0;
	virtual Optional<Future<Void>> estimateCost() = 0;
	virtual void prepare() = 0;
	virtual Future<Version> send() = 0;
	virtual Future<Void> proxiesChanged() = 0;
	virtual void accept() = 0;
	virtual void reject() = 0;
	virtual void lament(const Error&) = 0;
	virtual bool repeatsHarmlessly() = 0;
	virtual IdempotencyIdRef idempotencyId() = 0;
	virtual Version snapshot() = 0;
	virtual CrustaceanDecoyDesk* decoy() = 0;
	virtual CrustaceanInquestDesk* inquest() = 0;
	virtual void stamp(const CrustaceanCommitRecord&) = 0;
};

Future<Void> crustaceanSubmit(CrustaceanSubmitterDesk*);
Optional<CommitResult> crustaceanCommitOf(const KeyValueRef&, StringRef id);
