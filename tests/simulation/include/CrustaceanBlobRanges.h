#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "fdbclient/FDBTypes.h"

class CrustaceanBlobListingDesk {
public:
	virtual ~CrustaceanBlobListingDesk() {}
	virtual Future<Void> read() = 0;
	virtual std::vector<int32_t> activities() = 0;
	virtual void keep(size_t row) = 0;
	virtual bool remainder() = 0;
};

class CrustaceanBlobPurgeDesk {
public:
	virtual ~CrustaceanBlobPurgeDesk() {}
	virtual void prefer() = 0;
	virtual Future<Version> readVersion() = 0;
	virtual void reset() = 0;
	virtual void rejectVersion(Version) = 0;
	virtual Optional<Future<Void>> tenantReady() = 0;
	virtual void enterTenant() = 0;
	virtual Future<Void> findEdges() = 0;
	virtual bool alignment() = 0;
	virtual void rejectRange(Version) = 0;
	virtual void write(Version) = 0;
	virtual Future<Void> commit() = 0;
	virtual Future<Void> learnKey() = 0;
	virtual Future<Void> recover(const Error&) = 0;
};

class CrustaceanBlobOutlastingDesk {
public:
	virtual ~CrustaceanBlobOutlastingDesk() {}
	virtual Future<Void> read() = 0;
	virtual bool presence() = 0;
	virtual void watch() = 0;
	virtual Future<Void> commit() = 0;
	virtual Future<Void> changed() = 0;
	virtual void reset() = 0;
	virtual Future<Void> recover(const Error&) = 0;
};

class CrustaceanBlobVerifyingDesk {
public:
	virtual ~CrustaceanBlobVerifyingDesk() {}
	virtual Future<Version> readVersion() = 0;
	virtual void rejectVersion(Version) = 0;
	virtual Optional<Future<Void>> tenantReady() = 0;
	virtual void enterTenant() = 0;
	virtual KeyRange range() = 0;
	virtual Future<Void> load(KeyRef begin) = 0;
	virtual std::vector<KeyRange> granules() = 0;
	virtual void check(KeyRangeRef span, Optional<Version> version) = 0;
	virtual Future<Version> checked() = 0;
	virtual Future<Void> recover(const Error&) = 0;
	virtual void settle(Version) = 0;
};

class CrustaceanBlobCheckingDesk {
public:
	virtual ~CrustaceanBlobCheckingDesk() {}
	virtual Future<Version> readVersion() = 0;
	virtual Future<Void> summarize(Version) = 0;
	virtual Future<Void> recover(const Error&) = 0;
	virtual void settle(Version) = 0;
};

class CrustaceanBlobCensusDesk {
public:
	virtual ~CrustaceanBlobCensusDesk() {}
	virtual Optional<Future<Void>> tenantReady() = 0;
	virtual void enterTenant() = 0;
	virtual Future<Void> read() = 0;
	virtual Future<Void> recover(const Error&) = 0;
	virtual void publish() = 0;
};

class CrustaceanBlobRestoringDesk {
public:
	virtual ~CrustaceanBlobRestoringDesk() {}
	virtual Future<Void> read() = 0;
	virtual bool progress() = 0;
	virtual void write() = 0;
	virtual Future<Void> commit() = 0;
	virtual Future<Void> recover(const Error&) = 0;
	virtual void settle(bool isDone) = 0;
};

class CrustaceanBlobMarkingDesk {
public:
	virtual ~CrustaceanBlobMarkingDesk() {}
	virtual Optional<Future<Void>> tenantReady() = 0;
	virtual void enterTenant() = 0;
	virtual KeyRange range() = 0;
	virtual Future<Void> findBegin() = 0;
	virtual Future<Void> findEnd() = 0;
	virtual Optional<KeyRange> found() = 0;
	virtual Future<Void> write() = 0;
	virtual void writeLog() = 0;
	virtual Future<Void> commit() = 0;
	virtual Future<Void> recover(const Error&) = 0;
	virtual void settle(bool isDone) = 0;
};

class CrustaceanBlobFlushingDesk {
public:
	virtual ~CrustaceanBlobFlushingDesk() {}
	virtual Optional<Future<Void>> tenantReady() = 0;
	virtual void enterTenant() = 0;
	virtual Optional<Future<Void>> readVersion() = 0;
	virtual Future<Void> flush() = 0;
	virtual void settle(bool isDone) = 0;
};

Future<Void> crustaceanListBlobRanges(CrustaceanBlobListingDesk*, size_t limit);
Future<Void> crustaceanPurgeBlobs(CrustaceanBlobPurgeDesk*, Version wanted);
Future<Void> crustaceanOutlastPurge(CrustaceanBlobOutlastingDesk*);
Future<Void> crustaceanVerifyBlobs(CrustaceanBlobVerifyingDesk*, const Optional<Version>& wanted, size_t batch);
Future<Void> crustaceanCheckBlobs(CrustaceanBlobCheckingDesk*, const Optional<Version>& wanted);
Future<Void> crustaceanTakeBlobCensus(CrustaceanBlobCensusDesk*);
Future<Void> crustaceanRestoreBlobs(CrustaceanBlobRestoringDesk*);
Future<Void> crustaceanMarkBlobs(CrustaceanBlobMarkingDesk*, bool isActive);
Future<Void> crustaceanFlushBlobs(CrustaceanBlobFlushingDesk*);
