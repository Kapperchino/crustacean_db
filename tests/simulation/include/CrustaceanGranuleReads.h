#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"
#include "fdbclient/BlobGranuleCommon.h"
#include "fdbclient/NativeAPI.actor.h"

enum class CrustaceanGranuleListing : int32_t { WithWorkers, JustGranules };

struct CrustaceanGranuleList {
	std::vector<KeyRange> granules;
	bool more = false;
};

class CrustaceanDirectoryDesk {
public:
	virtual ~CrustaceanDirectoryDesk() {}
	virtual void countRequest() = 0;
	virtual void countAnswer() = 0;
	virtual Future<Void> proxiesChanged() = 0;
	virtual Future<Void> ask() = 0;
	virtual CrustaceanGranuleList listed() = 0;
	virtual void keep(size_t granule, KeyRangeRef keys) = 0;
};

class CrustaceanListerDesk {
public:
	virtual ~CrustaceanListerDesk() {}
	virtual Optional<Future<Void>> tenantReady() = 0;
	virtual Future<CrustaceanGranuleList> locate(KeyRangeRef keys, int limit) = 0;
};

class CrustaceanReaderDesk {
public:
	virtual ~CrustaceanReaderDesk() {}
	virtual Future<Version> readVersion() = 0;
	virtual void adoptVersion(Version) = 0;
	virtual Optional<Future<Void>> tenantReady() = 0;
	virtual Optional<Key> tenantPrefix() = 0;
	virtual Future<CrustaceanGranuleList> locate() = 0;
	virtual void refuseMapping() = 0;
	virtual void selectWorker(size_t granule) = 0;
	virtual bool isCalm() = 0;
	virtual size_t countWorkers() = 0;
	virtual void mistakeWorker(size_t worker) = 0;
	virtual Future<Standalone<VectorRef<BlobGranuleChunkRef>>> ask(KeyRangeRef keys) = 0;
	virtual Future<Void> workerFailed() = 0;
	virtual void gather(size_t chunk, size_t superseded) = 0;
	virtual void conclude(double elapsed) = 0;
};

struct CrustaceanGranuleRequest {
	KeyRange keys;
	Optional<Version> version;
	Optional<int> mostSummaries;
};

Future<Void> crustaceanListGranules(CrustaceanDirectoryDesk*, const KeyRange&, CrustaceanGranuleListing);
Future<Standalone<VectorRef<KeyRangeRef>>> crustaceanGranuleRanges(CrustaceanListerDesk*, const KeyRange&, int limit);
Future<Void> crustaceanReadGranules(CrustaceanReaderDesk*, const CrustaceanGranuleRequest&);
