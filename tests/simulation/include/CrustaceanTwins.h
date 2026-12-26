#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "fdbclient/FDBTypes.h"

class CrustaceanTwinComparingDesk {
public:
	virtual ~CrustaceanTwinComparingDesk() {}
	virtual CrustaceanOperation* hearPrimary() = 0;
	virtual CrustaceanOperation* hearTwin() = 0;
	virtual void blamePrimary(const Error&) = 0;
	virtual void blameTwin(const Error&) = 0;
	virtual void countTimeout() = 0;
	virtual void countComparison() = 0;
	virtual bool compare() = 0;
	virtual void finish() = 0;
};

Future<Void> crustaceanCompareTwin(CrustaceanTwinComparingDesk*, double timeout);
