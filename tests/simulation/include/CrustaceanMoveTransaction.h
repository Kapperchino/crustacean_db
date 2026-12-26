#pragma once
#include "CrustaceanDatabase.h"
#include "fdbclient/ReadYourWrites.h"

class CrustaceanMoveTransaction {
public:
	virtual ~CrustaceanMoveTransaction() {}
	virtual CrustaceanMoveTransaction* direct() = 0;
	virtual Transaction* native() = 0;
	virtual void setOption(FDBTransactionOptions::Option) = 0;
	virtual void setPriority(TaskPriority) = 0;
	virtual Future<Optional<Value>> get(const Key&) = 0;
	virtual Future<RangeResult> getRange(const KeySelector& begin,
	                                     const KeySelector& end,
	                                     GetRangeLimits,
	                                     Snapshot,
	                                     Reverse) = 0;
	virtual Future<RangeResult> properties(const KeySelector& begin,
	                                       const KeySelector& end,
	                                       GetRangeLimits,
	                                       Snapshot,
	                                       Reverse) = 0;
	virtual Future<Version> getReadVersion() = 0;
	virtual void set(KeyRef, ValueRef) = 0;
	virtual void clear(KeyRangeRef) = 0;
	virtual void addReadConflictRange(KeyRangeRef) = 0;
	virtual void addWriteConflictRange(KeyRangeRef) = 0;
	virtual void makeSelfConflicting() = 0;
	virtual Future<Void> commit() = 0;
	virtual Version getCommittedVersion() = 0;
	virtual Future<Void> onError(const Error&) = 0;
	virtual void reset() = 0;
	virtual Future<Void> watch(const Key&) = 0;
};

CrustaceanMoveTransaction* toCrustacean(Transaction*);
CrustaceanMoveTransaction* toCrustacean(const Reference<ReadYourWritesTransaction>&);
