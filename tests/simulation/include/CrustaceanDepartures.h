#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "fdbclient/FDBTypes.h"

class CrustaceanDepartureCommittingDesk {
public:
	virtual ~CrustaceanDepartureCommittingDesk() {}
	virtual Future<Void> commit() = 0;
	virtual void sample() = 0;
	virtual bool watches() = 0;
	virtual void setUpWatches() = 0;
	virtual void cancelWatches(const Error&) = 0;
	virtual void spoilStamp() = 0;
	virtual bool afterlife() = 0;
	virtual void reset() = 0;
};

Future<Void> crustaceanCommitAndWatch(CrustaceanDepartureCommittingDesk*);
