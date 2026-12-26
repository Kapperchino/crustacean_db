#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "fdbclient/FDBTypes.h"

enum class CrustaceanPlacesReview : int32_t { Fitting, Settled, Crowded, CrowdedWithPenance };
enum class CrustaceanBound : int32_t { Within, Outside };

class CrustaceanMetricsMeasureDesk {
public:
	virtual ~CrustaceanMetricsMeasureDesk() {}
	virtual Future<Void> ask() = 0;
	virtual void forget() = 0;
	virtual void complain(const Error&) = 0;
	virtual Future<Void> startOver() = 0;
};

class CrustaceanMetricsErrandDesk {
public:
	virtual ~CrustaceanMetricsErrandDesk() {}
	virtual Optional<Future<Void>> start() = 0;
	virtual Optional<Future<Void>> tenant() = 0;
	virtual Future<Void> locate() = 0;
	virtual CrustaceanPlacesReview review() = 0;
	virtual Future<Void> ask() = 0;
	virtual void lament(const Error&) = 0;
	virtual void complain(const Error&) = 0;
	virtual void forget() = 0;
};

class CrustaceanMetricsTotalsDesk {
public:
	virtual ~CrustaceanMetricsTotalsDesk() {}
	virtual Future<Void> askAll() = 0;
	virtual CrustaceanBound gather() = 0;
	virtual void track() = 0;
	virtual CrustaceanOperation* hear() = 0;
	virtual CrustaceanBound add() = 0;
};

class CrustaceanMetricsTrackingDesk {
public:
	virtual ~CrustaceanMetricsTrackingDesk() {}
	virtual Future<Void> ask() = 0;
	virtual void tell() = 0;
	virtual void fail(const Error&) = 0;
};

class CrustaceanMetricsSplittingDesk {
public:
	virtual ~CrustaceanMetricsSplittingDesk() {}
	virtual size_t places() = 0;
	virtual void enter(size_t place) = 0;
	virtual Future<Void> ask(size_t place) = 0;
	virtual bool take() = 0;
	virtual void finish() = 0;
	virtual void complain(const Error&) = 0;
};

class CrustaceanMetricsSpreadingDesk {
public:
	virtual ~CrustaceanMetricsSpreadingDesk() {}
	virtual void announce() = 0;
	virtual Future<Void> locate() = 0;
	virtual size_t begin() = 0;
	virtual Future<Void> ask(size_t place) = 0;
	virtual void take() = 0;
	virtual bool publish() = 0;
	virtual void fail(const Error&) = 0;
	virtual void forget() = 0;
};

Future<Void> crustaceanMeasure(CrustaceanMetricsMeasureDesk*, double moved, double early);
Future<Void> crustaceanRunErrand(CrustaceanMetricsErrandDesk*, double crowded, double moved, double early);
Future<Void> crustaceanTotal(CrustaceanMetricsTotalsDesk*);
Future<Void> crustaceanTrack(CrustaceanMetricsTrackingDesk*);
Future<Void> crustaceanSplit(CrustaceanMetricsSplittingDesk*);
Future<Void> crustaceanSpread(CrustaceanMetricsSpreadingDesk*, double moved);
Future<Void> crustaceanVisit(CrustaceanMetricsErrandDesk*);
