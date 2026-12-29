#pragma once
#include "CrustaceanFlow.h"
#include "fdbserver/IPageEncryptionKeyProvider.actor.h"
#include "fdbserver/IPager.h"
#include "fdbserver/Knobs.h"

class DWALPager;
class DWALPagerSnapshot;
struct CrustaceanPager;
struct CrustaceanPagerRecords;
struct CrustaceanPagerShelf;
struct CrustaceanPagerLock;

struct CrustaceanPagerNumbers {
	const void* first;
	size_t count;
};
struct CrustaceanPagerPage {
	ArenaPage* page;
	uint8_t* bytes;
	int32_t logical, physical;
};
struct CrustaceanPagerXorKey {
	uint8_t key, partner;
};
struct CrustaceanPagerRawQueueState {
	int64_t records, pages;
	uint32_t id, headPage, headOffset, tail, extents, freshExtent, extentEnd;
};
struct CrustaceanPagerCounts {
	int64_t pages, records;
};
struct CrustaceanPagerStatistics {
	int64_t pageCount, plannedPages, committed, logicalPage, physicalPage, extentPages;
	CrustaceanPagerCounts free, freeExtents, delayed, usedExtents, remaps;
};
struct CrustaceanPagerSettings {
	CrustaceanKey path;
	CrustaceanPagerNumbers ioWeights;
	int64_t pageSize, extentSize, cleanupWindow;
	double cleanupTolerance;
	int64_t concurrentExtentReads, extentReadSize, growthPages;
	int32_t ioSlots, memoryOnly, evictUpdated, evictionAttempts;
};
struct CrustaceanPagerReadRequest {
	uint32_t reason, level;
	int32_t priority, cacheable, quiet;
};
struct CrustaceanPagerTraffic {
	int32_t running, waiting;
};
struct CrustaceanPagerShelfUsage {
	int64_t limit, used, count, prioritized;
};
struct CrustaceanPagerCodec {
	const void* family;
	size_t (*measure)(const uint8_t*);
};

extern "C" {
const CrustaceanPagerShelf* crustacean_pager_shelf_new();
int64_t* crustacean_pager_shelf_reserved(const CrustaceanPagerShelf*);
void crustacean_pager_shelf_limit(const CrustaceanPagerShelf*, int64_t limit);
CrustaceanPagerShelfUsage crustacean_pager_shelf_usage(const CrustaceanPagerShelf*);

int32_t crustacean_pager_turns_ranks(const CrustaceanPagerLock*);
CrustaceanPagerTraffic crustacean_pager_turns_traffic(const CrustaceanPagerLock*);
CrustaceanPagerTraffic crustacean_pager_turns_traffic_at(const CrustaceanPagerLock*, uint32_t rank);

const CrustaceanPager* crustacean_pager_open(DWALPager*, CrustaceanPagerSettings, const CrustaceanPagerShelf*);
void crustacean_pager_start(const CrustaceanPager*);
void crustacean_pager_drop(const CrustaceanPager*);
void crustacean_pager_close(const CrustaceanPager*, int32_t destroy);
const CrustaceanPagerLock* crustacean_pager_turns(const CrustaceanPager*);
uint64_t crustacean_pager_failure(const CrustaceanPager*, CrustaceanCompletion);
uint64_t crustacean_pager_init(const CrustaceanPager*, CrustaceanCompletion);
CrustaceanPagerStatistics crustacean_pager_statistics(const CrustaceanPager*);
int64_t crustacean_pager_cached_pages(const CrustaceanPager*);
int64_t crustacean_pager_cached_extents(const CrustaceanPager*);
void crustacean_pager_clear_extents(const CrustaceanPager*);
uint64_t crustacean_pager_new_page(const CrustaceanPager*, CrustaceanCompletion);
uint64_t crustacean_pager_new_extent(const CrustaceanPager*, uint32_t queue, CrustaceanCompletion);
uint32_t crustacean_pager_new_queue(const CrustaceanPager*);
uint32_t crustacean_pager_grow_extent(const CrustaceanPager*);
void crustacean_pager_note_extent(const CrustaceanPager*, uint32_t queue, uint32_t extent);
uint64_t crustacean_pager_extents_of(const CrustaceanPager*, uint32_t queue, CrustaceanCompletion);
void crustacean_pager_free(const CrustaceanPager*, uint32_t page, int64_t version);
void crustacean_pager_free_extent(const CrustaceanPager*, uint32_t extent);
CrustaceanOutcome crustacean_pager_detach(const CrustaceanPager*, uint32_t page, int64_t version);
void crustacean_pager_update(const CrustaceanPager*,
                             uint32_t reason,
                             uint32_t level,
                             CrustaceanPagerNumbers pages,
                             CrustaceanPagerPage contents);
uint64_t crustacean_pager_update_atomically(const CrustaceanPager*,
                                            uint32_t reason,
                                            uint32_t level,
                                            uint32_t page,
                                            CrustaceanPagerPage contents,
                                            int64_t version,
                                            CrustaceanCompletion);
uint64_t crustacean_pager_read(const CrustaceanPager*, uint32_t page, CrustaceanPagerReadRequest, CrustaceanCompletion);
uint64_t crustacean_pager_read_at(const CrustaceanPager*,
                                  uint32_t page,
                                  int64_t version,
                                  CrustaceanPagerReadRequest,
                                  CrustaceanCompletion);
uint64_t crustacean_pager_read_scattered(const CrustaceanPager*,
                                         CrustaceanPagerNumbers pages,
                                         CrustaceanPagerReadRequest,
                                         CrustaceanCompletion);
uint64_t crustacean_pager_read_extent(const CrustaceanPager*, uint32_t extent, CrustaceanCompletion);
void crustacean_pager_leave_extent(const CrustaceanPager*);
DWALPagerSnapshot* crustacean_pager_snapshot_at(const CrustaceanPager*, int64_t version);
uint64_t crustacean_pager_commit(const CrustaceanPager*, int64_t version, CrustaceanKey record, CrustaceanCompletion);
uint64_t crustacean_pager_commit_record(const CrustaceanPager*, CrustaceanCompletion);
int64_t crustacean_pager_last_committed(const CrustaceanPager*);
int64_t crustacean_pager_oldest(const CrustaceanPager*);
CrustaceanOutcome crustacean_pager_set_oldest(const CrustaceanPager*, int64_t version);
uint64_t crustacean_pager_drain(const CrustaceanPager*, CrustaceanCompletion);
uint64_t crustacean_pager_user_pages(const CrustaceanPager*, CrustaceanCompletion);

const CrustaceanPagerRecords* crustacean_pager_records_create(const CrustaceanPager*,
                                                   CrustaceanPagerCodec,
                                                   uint32_t id,
                                                   uint32_t extents,
                                                   uint32_t first);
const CrustaceanPagerRecords* crustacean_pager_records_recover(const CrustaceanPager*, CrustaceanPagerCodec, CrustaceanPagerRawQueueState);
void crustacean_pager_records_close(const CrustaceanPagerRecords*);
CrustaceanPagerRawQueueState crustacean_pager_records_state(const CrustaceanPagerRecords*);
void crustacean_pager_records_push(const CrustaceanPagerRecords*, int32_t front, CrustaceanKey record);
uint64_t crustacean_pager_records_pop(const CrustaceanPagerRecords*, CrustaceanCompletion);
uint64_t crustacean_pager_records_peek_all(const CrustaceanPagerRecords*, CrustaceanCompletion);
uint64_t crustacean_pager_records_replay(const CrustaceanPagerRecords*,
                                   void (*receive)(void*, CrustaceanKey),
                                   void* receiver,
                                   CrustaceanCompletion);
void crustacean_pager_records_reset_head(const CrustaceanPagerRecords*);
uint64_t crustacean_pager_records_flush(const CrustaceanPagerRecords*, CrustaceanCompletion);
}

inline CrustaceanPagerPage toCrustacean(Reference<ArenaPage> page, int32_t logical) {
	int32_t physical = page->rawSize();
	uint8_t* bytes = page->rawData();
	return { page.extractPtr(), bytes, logical, physical };
}
inline CrustaceanPagerPage toCrustacean(Reference<ArenaPage> page) {
	int32_t logical = page->dataAsStringRef().end() - page->rawData();
	return toCrustacean(page, logical);
}

class CrustaceanPagerTurns {
public:
	explicit CrustaceanPagerTurns(const CrustaceanPagerLock* lock) : lock(lock) {}

	const CrustaceanPagerLock* handle() const { return lock; }
	int maxPriority() const { return crustacean_pager_turns_ranks(lock) - 1; }
	int getRunnersCount() const { return crustacean_pager_turns_traffic(lock).running; }
	int getWaitersCount() const { return crustacean_pager_turns_traffic(lock).waiting; }
	int getRunnersCount(unsigned int priority) const { return crustacean_pager_turns_traffic_at(lock, priority).running; }
	int getWaitersCount(unsigned int priority) const { return crustacean_pager_turns_traffic_at(lock, priority).waiting; }

private:
	const CrustaceanPagerLock* lock;
};

class CrustaceanPagerEvictor : NonCopyable {
public:
	CrustaceanPagerEvictor() : shelf(crustacean_pager_shelf_new()), reservedSize(*crustacean_pager_shelf_reserved(shelf)) {}

	static CrustaceanPagerEvictor* getEvictor() {
		static CrustaceanPagerEvictor realEvictor;
		static std::map<NetworkAddress, CrustaceanPagerEvictor> simulatedEvictors;
		return g_network->isSimulated() ? &simulatedEvictors[g_network->getLocalAddress()] : &realEvictor;
	}

	int64_t getCountUsed() const { return crustacean_pager_shelf_usage(shelf).count; }
	int64_t getCountMoved() const { return crustacean_pager_shelf_usage(shelf).prioritized; }
	int64_t getSizeUsed() const { return crustacean_pager_shelf_usage(shelf).used; }
	int64_t getSizeLimit() const { return crustacean_pager_shelf_usage(shelf).limit; }
	bool empty() const { return reservedSize == 0 && getSizeUsed() == 0 && getCountUsed() == 0; }

	const CrustaceanPagerShelf* const shelf;
	int64_t& reservedSize;
};

#pragma pack(push, 1)
struct CrustaceanPagerQueueState {
	constexpr static FileIdentifier file_identifier = 16482812;

	QueueID queueID;
	PhysicalPageID headPageID;
	uint16_t headOffset;
	PhysicalPageID tailPageID;
	uint32_t numPages;
	uint64_t numEntries;
	bool usesExtents;
	PhysicalPageID prevExtentEndPageID;
	bool tailPageNewExtent;

	static CrustaceanPagerQueueState decode(const CrustaceanPagerRawQueueState& raw) {
		return { raw.id,
			     raw.headPage,
			     uint16_t(raw.headOffset),
			     raw.tail,
			     uint32_t(raw.pages),
			     uint64_t(raw.records),
			     raw.extents != 0,
			     raw.extentEnd,
			     raw.freshExtent != 0 };
	}
	CrustaceanPagerRawQueueState encode() const {
		return { int64_t(numEntries), numPages,    queueID,           headPageID,         headOffset,
			     tailPageID,          usesExtents, tailPageNewExtent, prevExtentEndPageID };
	}

	std::string toString() const {
		return format("{queueID: %u head: %s:%d  tail: %s  numPages: %" PRId64 "  numEntries: %" PRId64 "  usesExtents:%d}",
		              queueID,
		              ::toString(headPageID).c_str(),
		              int(headOffset),
		              ::toString(tailPageID).c_str(),
		              int64_t(numPages),
		              int64_t(numEntries),
		              usesExtents);
	}

	template <class Ar>
	void serialize(Ar& ar) {
		serializer(ar,
		           queueID,
		           headPageID,
		           headOffset,
		           tailPageID,
		           numPages,
		           numEntries,
		           usesExtents,
		           prevExtentEndPageID,
		           tailPageNewExtent);
	}
};
#pragma pack(pop)

class DWALPagerSnapshot final : public IPagerSnapshot, public ReferenceCounted<DWALPagerSnapshot> {
public:
	DWALPagerSnapshot(DWALPager* pager, Key meta, Version version) : pager(pager), version(version), metaKey(meta) {}

	Future<Reference<const ArenaPage>> getPhysicalPage(PagerEventReasons reason,
	                                                   unsigned int level,
	                                                   LogicalPageID pageID,
	                                                   int priority,
	                                                   bool cacheable,
	                                                   bool noHit) override;
	Future<Reference<const ArenaPage>> getMultiPhysicalPage(PagerEventReasons reason,
	                                                        unsigned int level,
	                                                        VectorRef<PhysicalPageID> pageIDs,
	                                                        int priority,
	                                                        bool cacheable,
	                                                        bool noHit) override;

	Key getMetaKey() const override { return metaKey; }
	Version getVersion() const override { return version; }
	void addref() override { ReferenceCounted<DWALPagerSnapshot>::addref(); }
	void delref() override { ReferenceCounted<DWALPagerSnapshot>::delref(); }

private:
	DWALPager* pager;
	Version version;
	Key metaKey;
};

class DWALPager final : public IPager2 {
public:
	struct PageCacheT {
		using Evictor = CrustaceanPagerEvictor;
	};

	DWALPager(int desiredPageSize,
	          int desiredExtentSize,
	          std::string filename,
	          int64_t pageCacheSizeBytes,
	          int64_t remapCleanupWindowBytes,
	          int concurrentExtentReads,
	          bool memoryOnly)
	  : filename(filename), memoryOnly(memoryOnly), evictor(*CrustaceanPagerEvictor::getEvictor()),
	    pager(open(desiredPageSize,
	               desiredExtentSize,
	               pageCacheSizeBytes,
	               remapCleanupWindowBytes,
	               concurrentExtentReads)),
	    ioLock(crustacean_pager_turns(pager)) {
		g_redwoodMetrics.ioLock = &ioLock;
		if (!g_redwoodMetricsActor.isValid()) {
			g_redwoodMetricsActor = redwoodMetricsLogger();
		}
		crustacean_pager_start(pager);
	}

	const CrustaceanPager* handle() const { return pager; }

	int64_t* getPageCachePenaltySource() override { return &evictor.reservedSize; }
	std::string getName() const override { return filename; }

	void setEncryptionKeyProvider(Reference<IPageEncryptionKeyProvider> provider) override {
		keyProvider = provider;
		keyProviderInitialized.send(Void());
	}
	Future<Void> unlock(Reference<ArenaPage> page) {
		Future<Void> provided = keyProvider.isValid() ? Future<Void>(Void()) : keyProviderInitialized.getFuture();
		return mapAsync(provided, [this, page](Void) {
			ASSERT(keyProvider.isValid());
			if (keyProvider->expectedEncodingType() != page->getEncodingType()) {
				TraceEvent(SevWarnAlways, "RedwoodBTreeUnexpectedNodeEncoding")
				    .detail("PhysicalPageID", page->getPhysicalPageID())
				    .detail("EncodingTypeFound", page->getEncodingType())
				    .detail("EncodingTypeExpected", keyProvider->expectedEncodingType());
				throw unexpected_encoding_type();
			}
			return map(keyProvider->getEncryptionKey(page->getEncodingHeader()),
			           [page](const ArenaPage::EncryptionKey& key) {
				           page->encryptionKey = key;
				           return Void();
			           });
		});
	}

	Reference<ArenaPage> newPageBuffer(size_t blocks = 1) override {
		CrustaceanPagerStatistics now = statistics();
		return makeReference<ArenaPage>(now.logicalPage * blocks, now.physicalPage * blocks);
	}
	int getPhysicalPageSize() const override { return statistics().physicalPage; }
	int getLogicalPageSize() const override { return statistics().logicalPage; }
	int getPagesPerExtent() const override { return statistics().extentPages; }

	void toTraceEvent(TraceEvent& e) const override {
		CrustaceanPagerStatistics now = statistics();
		e.detail("FileName", filename.c_str());
		e.detail("LogicalFileSize", now.pageCount * now.physicalPage);
		e.detail("PhysicalFileSize", now.plannedPages * now.physicalPage);
		e.detail("CommittedVersion", now.committed);
		e.detail("LogicalPageSize", now.logicalPage);
		e.detail("PhysicalPageSize", now.physicalPage);
		describe(e, "RemapQueue", now.remaps);
		describe(e, "FreeQueue", now.delayed);
		describe(e, "DelayedFreeQueue", now.free);
		describe(e, "UsedExtentQueue", now.usedExtents);
		describe(e, "FreeExtentQueue", now.freeExtents);
		getStorageBytes().toTraceEvent(e);
	}
	static void describe(TraceEvent& e, const char* prefix, const CrustaceanPagerCounts& counts) {
		e.detail(format("%sRecords", prefix), counts.records);
		e.detail(format("%sPages", prefix), counts.pages);
		e.detail(format("%sRecordsPerPage", prefix), counts.pages > 0 ? double(counts.records) / counts.pages : 0);
	}

	Future<LogicalPageID> newPageID() override {
		return CrustaceanActor<LogicalPageID>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_pager_new_page(pager, completion); });
	}
	Future<LogicalPageID> newExtentPageID(QueueID queueID) override {
		return CrustaceanActor<LogicalPageID>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_pager_new_extent(pager, queueID, completion); });
	}
	QueueID newLastQueueID() override { return crustacean_pager_new_queue(pager); }
	LogicalPageID newLastExtentID() { return crustacean_pager_grow_extent(pager); }

	void updatePage(PagerEventReasons reason,
	                unsigned int level,
	                Standalone<VectorRef<LogicalPageID>> pageIDs,
	                Reference<ArenaPage> data) override {
		crustacean_pager_update(pager, uint32_t(reason), level, numbers(pageIDs), toCrustacean(data));
	}
	Future<LogicalPageID> atomicUpdatePage(PagerEventReasons reason,
	                                       unsigned int level,
	                                       LogicalPageID pageID,
	                                       Reference<ArenaPage> data,
	                                       Version v) override {
		return CrustaceanActor<LogicalPageID>::run([&](CrustaceanCompletion completion) {
			return crustacean_pager_update_atomically(
			    pager, uint32_t(reason), level, pageID, toCrustacean(data), v, completion);
		});
	}
	void freePage(LogicalPageID pageID, Version v) override { crustacean_pager_free(pager, pageID, v); }
	void freeExtent(LogicalPageID pageID) override { crustacean_pager_free_extent(pager, pageID); }
	LogicalPageID detachRemappedPage(LogicalPageID pageID, Version v) override {
		CrustaceanOutcome outcome = crustacean_pager_detach(pager, pageID, v);
		demand(outcome);
		return outcome.value;
	}

	Future<Reference<ArenaPage>> readPage(PagerEventReasons reason,
	                                      unsigned int level,
	                                      PhysicalPageID pageID,
	                                      int priority,
	                                      bool cacheable,
	                                      bool noHit) override {
		return CrustaceanActor<Reference<ArenaPage>>::run([&](CrustaceanCompletion completion) {
			return crustacean_pager_read(
			    pager, pageID, { uint32_t(reason), level, priority, cacheable, noHit }, completion);
		});
	}
	Future<Reference<ArenaPage>> readMultiPage(PagerEventReasons reason,
	                                           unsigned int level,
	                                           VectorRef<PhysicalPageID> pageIDs,
	                                           int priority,
	                                           bool cacheable,
	                                           bool noHit) override {
		return readScattered<ArenaPage>(pageIDs, { uint32_t(reason), level, priority, cacheable, noHit });
	}
	Future<Reference<const ArenaPage>> readPageAtVersion(LogicalPageID pageID,
	                                                     Version version,
	                                                     CrustaceanPagerReadRequest request) {
		return CrustaceanActor<Reference<const ArenaPage>>::run([&](CrustaceanCompletion completion) {
			return crustacean_pager_read_at(pager, pageID, version, request, completion);
		});
	}
	template <class Page>
	Future<Reference<Page>> readScattered(VectorRef<PhysicalPageID> pageIDs, CrustaceanPagerReadRequest request) {
		return CrustaceanActor<Reference<Page>>::run([&](CrustaceanCompletion completion) {
			return crustacean_pager_read_scattered(pager, numbers(pageIDs), request, completion);
		});
	}
	Future<Reference<ArenaPage>> readExtent(LogicalPageID pageID) override {
		return CrustaceanActor<Reference<ArenaPage>>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_pager_read_extent(pager, pageID, completion); });
	}
	void releaseExtentReadLock() override { crustacean_pager_leave_extent(pager); }

	Future<Standalone<VectorRef<LogicalPageID>>> getUsedExtents(QueueID queueID) override {
		return map(CrustaceanActor<Standalone<StringRef>>::run([&](CrustaceanCompletion completion) {
			           return crustacean_pager_extents_of(pager, queueID, completion);
		           }),
		           [](const Standalone<StringRef>& bytes) {
			           Standalone<VectorRef<LogicalPageID>> extents;
			           extents.append(extents.arena(),
			                          reinterpret_cast<const LogicalPageID*>(bytes.begin()),
			                          bytes.size() / sizeof(LogicalPageID));
			           return extents;
		           });
	}
	void pushExtentUsedList(QueueID queueID, LogicalPageID extID) override {
		crustacean_pager_note_extent(pager, queueID, extID);
	}
	void extentCacheClear() override { crustacean_pager_clear_extents(pager); }
	int64_t getPageCacheCount() override { return crustacean_pager_cached_pages(pager); }
	int64_t getExtentCacheCount() override { return crustacean_pager_cached_extents(pager); }

	Reference<IPagerSnapshot> getReadSnapshot(Version v) override {
		DWALPagerSnapshot* snapshot = crustacean_pager_snapshot_at(pager, v);
		if (snapshot == nullptr) {
			throw version_invalid();
		}
		return Reference<IPagerSnapshot>(snapshot);
	}

	Future<Void> commit(Version v, Value commitRecord) override {
		return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			return crustacean_pager_commit(pager, v, toCrustacean(commitRecord), completion);
		});
	}
	Value getCommitRecord() const override {
		return CrustaceanActor<Standalone<StringRef>>::run([&](CrustaceanCompletion completion) {
			       return crustacean_pager_commit_record(pager, completion);
		       })
		    .get();
	}

	StorageBytes getStorageBytes() const override {
		CrustaceanPagerStatistics now = statistics();
		int64_t free = evictor.getSizeUsed();
		int64_t total = evictor.getSizeLimit();
		if (!memoryOnly) {
			g_network->getDiskBytes(parentDirectory(filename), free, total);
		}
		int64_t physical = now.plannedPages * now.physicalPage;
		int64_t slack = physical - now.pageCount * now.physicalPage;
		int64_t reusable =
		    (now.free.records + now.delayed.records + now.free.pages + now.delayed.pages) * now.physicalPage + slack;
		return StorageBytes(free, total, physical, free + reusable, now.remaps.records * now.physicalPage);
	}

	int64_t getPageCount() override { return statistics().pageCount; }
	Future<int64_t> getUserPageCount() override {
		return CrustaceanActor<int64_t>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_pager_user_pages(pager, completion); });
	}
	Future<Void> init() override {
		return CrustaceanActor<Void>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_pager_init(pager, completion); });
	}
	Version getLastCommittedVersion() const override { return crustacean_pager_last_committed(pager); }
	Version getOldestReadableVersion() const override { return crustacean_pager_oldest(pager); }
	void setOldestReadableVersion(Version v) override { demand(crustacean_pager_set_oldest(pager, v)); }
	Future<Void> clearRemapQueue() override {
		return CrustaceanActor<Void>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_pager_drain(pager, completion); });
	}

	Future<Void> getError() const override {
		return CrustaceanActor<Void>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_pager_failure(pager, completion); });
	}
	Future<Void> onClosed() const override { return closedPromise.getFuture(); }
	void dispose() override { crustacean_pager_close(pager, 1); }
	void close() override { crustacean_pager_close(pager, 0); }

	void finish() {
		Promise<Void> closed = closedPromise;
		delete this;
		closed.send(Void());
	}

private:
	~DWALPager() {
		if (g_redwoodMetrics.ioLock == &ioLock) {
			g_redwoodMetrics.ioLock = nullptr;
		}
		crustacean_pager_drop(pager);
	}

	const CrustaceanPager* open(int pageSize,
	                            int extentSize,
	                            int64_t cacheBytes,
	                            int64_t cleanupWindow,
	                            int concurrentExtentReads) {
		std::vector<int> weights = parseStringToVector<int>(SERVER_KNOBS->REDWOOD_IO_PRIORITIES, ',');
		crustacean_pager_shelf_limit(evictor.shelf, cacheBytes);
		return crustacean_pager_open(this,
		                             { toCrustacean(StringRef(filename)),
		                               { weights.data(), weights.size() },
		                               pageSize,
		                               extentSize,
		                               cleanupWindow,
		                               SERVER_KNOBS->REDWOOD_REMAP_CLEANUP_TOLERANCE_RATIO,
		                               concurrentExtentReads,
		                               SERVER_KNOBS->REDWOOD_DEFAULT_EXTENT_READ_SIZE,
		                               SERVER_KNOBS->REDWOOD_PAGEFILE_GROWTH_SIZE_PAGES,
		                               FLOW_KNOBS->MAX_OUTSTANDING,
		                               memoryOnly,
		                               SERVER_KNOBS->REDWOOD_EVICT_UPDATED_PAGES,
		                               FLOW_KNOBS->MAX_EVICT_ATTEMPTS },
		                             evictor.shelf);
	}

	static CrustaceanPagerNumbers numbers(const VectorRef<PhysicalPageID>& pageIDs) {
		return { pageIDs.begin(), size_t(pageIDs.size()) };
	}

	CrustaceanPagerStatistics statistics() const { return crustacean_pager_statistics(pager); }

	const std::string filename;
	const bool memoryOnly;
	CrustaceanPagerEvictor& evictor;
	const CrustaceanPager* const pager;
	CrustaceanPagerTurns ioLock;
	Reference<IPageEncryptionKeyProvider> keyProvider;
	Promise<Void> keyProviderInitialized;
	Promise<Void> closedPromise;
};

inline Future<Reference<const ArenaPage>> DWALPagerSnapshot::getPhysicalPage(PagerEventReasons reason,
                                                                             unsigned int level,
                                                                             LogicalPageID pageID,
                                                                             int priority,
                                                                             bool cacheable,
                                                                             bool noHit) {
	return pager->readPageAtVersion(pageID, version, { uint32_t(reason), level, priority, cacheable, noHit });
}
inline Future<Reference<const ArenaPage>> DWALPagerSnapshot::getMultiPhysicalPage(PagerEventReasons reason,
                                                                                  unsigned int level,
                                                                                  VectorRef<PhysicalPageID> pageIDs,
                                                                                  int priority,
                                                                                  bool cacheable,
                                                                                  bool noHit) {
	return pager->readScattered<const ArenaPage>(pageIDs, { uint32_t(reason), level, priority, cacheable, noHit });
}

template <typename T, typename Codec = FIFOQueueCodec<T>>
class FIFOQueue : NonCopyable {
public:
	using QueueState = CrustaceanPagerQueueState;

	~FIFOQueue() { cancel(); }
	void cancel() {
		if (records) {
			crustacean_pager_records_close(std::exchange(records, nullptr));
		}
	}

	void create(IPager2* pager, PhysicalPageID newPageID, std::string queueName, QueueID id, bool extent) {
		cancel();
		name = queueName;
		queueID = id;
		records = crustacean_pager_records_create(handle(pager), codec(), id, extent, newPageID);
	}
	void recover(IPager2* pager, const QueueState& state, std::string queueName) {
		cancel();
		name = queueName;
		queueID = state.queueID;
		records = crustacean_pager_records_recover(handle(pager), codec(), state.encode());
	}

	QueueState getState() const { return QueueState::decode(crustacean_pager_records_state(records)); }
	void pushBack(const T& item) { push(0, item); }
	void pushFront(const T& item) { push(1, item); }

	Future<Optional<T>> pop() {
		return map(CrustaceanActor<Standalone<StringRef>>::run([&](CrustaceanCompletion completion) {
			           return crustacean_pager_records_pop(records, completion);
		           }),
		           [](const Standalone<StringRef>& bytes) {
			           int bytesRead;
			           return bytes.size() == 0 ? Optional<T>()
			                                    : Optional<T>(Codec::readFromBytes(bytes.begin(), bytesRead));
		           });
	}
	Future<Standalone<VectorRef<T>>> peekAll() {
		return map(CrustaceanActor<Standalone<StringRef>>::run([&](CrustaceanCompletion completion) {
			           return crustacean_pager_records_peek_all(records, completion);
		           }),
		           [](const Standalone<StringRef>& bytes) { return decode(bytes); });
	}
	Future<Void> peekAllExt(PromiseStream<Standalone<VectorRef<T>>> results) {
		auto stream = std::make_shared<PromiseStream<Standalone<VectorRef<T>>>>(results);
		return map(CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
			           return crustacean_pager_records_replay(records, receive, stream.get(), completion);
		           }),
		           [stream](Void) {
			           stream->sendError(end_of_stream());
			           return Void();
		           });
	}
	void resetHeadReader() { crustacean_pager_records_reset_head(records); }
	Future<Void> flush() {
		return CrustaceanActor<Void>::run(
		    [&](CrustaceanCompletion completion) { return crustacean_pager_records_flush(records, completion); });
	}
	void toTraceEvent(TraceEvent& e, const char* prefix) const {
		CrustaceanPagerRawQueueState state = crustacean_pager_records_state(records);
		DWALPager::describe(e, prefix, { state.pages, state.records });
	}

	struct EntryCount {
		const FIFOQueue& queue;
		operator int64_t() const { return crustacean_pager_records_state(queue.records).records; }
	};

	std::string name;
	QueueID queueID;
	const EntryCount numEntries{ *this };

private:
	static const CrustaceanPager* handle(IPager2* pager) { return static_cast<DWALPager*>(pager)->handle(); }
	static size_t measure(const uint8_t* bytes) {
		int bytesRead;
		Codec::readFromBytes(bytes, bytesRead);
		return bytesRead;
	}
	static CrustaceanPagerCodec codec() {
		static const char family = 0;
		return { &family, measure };
	}
	static Standalone<VectorRef<T>> decode(StringRef bytes) {
		Standalone<VectorRef<T>> items;
		for (int offset = 0, bytesRead = 0; offset < bytes.size(); offset += bytesRead) {
			items.push_back(items.arena(), Codec::readFromBytes(bytes.begin() + offset, bytesRead));
		}
		return items;
	}
	static void receive(void* stream, CrustaceanKey bytes) {
		static_cast<PromiseStream<Standalone<VectorRef<T>>>*>(stream)->send(decode(toRef(bytes)));
	}
	void push(int32_t front, const T& item) {
		std::vector<uint8_t> bytes(Codec::bytesNeeded(item));
		Codec::writeToBytes(bytes.data(), item);
		crustacean_pager_records_push(records, front, { bytes.data(), bytes.size() });
	}

	const CrustaceanPagerRecords* records = nullptr;
};

extern "C" {

CrustaceanPagerPage crustacean_pager_page_new(int32_t logical, int32_t physical) {
	return toCrustacean(makeReference<ArenaPage>(logical, physical), logical);
}
void crustacean_pager_page_retain(ArenaPage* page) {
	page->addref();
}
void crustacean_pager_page_release(ArenaPage* page) {
	page->delref();
}
CrustaceanPagerPage crustacean_pager_page_copy(ArenaPage* page) {
	return toCrustacean(page->clone());
}
CrustaceanOutcome crustacean_pager_page_portion(ArenaPage* page, int32_t start, int32_t length, CrustaceanPagerPage* portion) {
	return attempted([&] { *portion = toCrustacean(page->getSubPage(start, length), length); });
}
void crustacean_pager_page_reveal(ArenaPage* page) {
	try {
		page->postReadHeader(invalidPhysicalPageID, false);
	} catch (Error&) {
	}
}
CrustaceanPagerXorKey crustacean_pager_page_xor_key(ArenaPage* page) {
	return { page->encryptionKey.xorKey, page->encryptionKey.xorWith };
}
CrustaceanOutcome crustacean_pager_page_encrypt(ArenaPage* page, uint32_t id) {
	return attempted([&] { page->preWrite(id); });
}
CrustaceanOutcome crustacean_pager_page_decrypt(ArenaPage* page, uint32_t id) {
	return attempted([&] { page->postReadPayload(id); });
}

DWALPagerSnapshot* crustacean_pager_snapshot_new(DWALPager* pager, int64_t version, CrustaceanKey record) {
	return new DWALPagerSnapshot(pager, Key(toRef(record)), version);
}
void crustacean_pager_snapshot_retain(DWALPagerSnapshot* snapshot) {
	snapshot->addref();
}
void crustacean_pager_snapshot_release(DWALPagerSnapshot* snapshot) {
	snapshot->delref();
}
int32_t crustacean_pager_snapshot_idle(DWALPagerSnapshot* snapshot) {
	return snapshot->isSoleOwner();
}

void crustacean_pager_count(uint32_t count) {
	unsigned int RedwoodMetrics::metrics::*const counters[] = {
		&RedwoodMetrics::metrics::pagerDiskWrite,  &RedwoodMetrics::metrics::pagerDiskRead,
		&RedwoodMetrics::metrics::pagerRemapFree,  &RedwoodMetrics::metrics::pagerRemapCopy,
		&RedwoodMetrics::metrics::pagerRemapSkip,  &RedwoodMetrics::metrics::pagerCacheHit,
		&RedwoodMetrics::metrics::pagerCacheMiss,  &RedwoodMetrics::metrics::pagerProbeHit,
		&RedwoodMetrics::metrics::pagerProbeMiss,  &RedwoodMetrics::metrics::pagerEvictUnhit,
		&RedwoodMetrics::metrics::pagerEvictFail,
	};
	++(g_redwoodMetrics.metric.*counters[count]);
}
void crustacean_pager_observe(uint32_t event, uint32_t reason, uint32_t level) {
	g_redwoodMetrics.level(level).metrics.events.addEventReason(PagerEvents(event), PagerEventReasons(reason));
}

int32_t crustacean_pager_file_exists(CrustaceanKey path) {
	return fileExists(toRef(path).toString());
}
CrustaceanOperation* crustacean_pager_file_open(CrustaceanKey path, int32_t existing) {
	int64_t flags = IAsyncFile::OPEN_UNCACHED | IAsyncFile::OPEN_UNBUFFERED | IAsyncFile::OPEN_READWRITE |
	                IAsyncFile::OPEN_LOCK;
	int64_t creating = IAsyncFile::OPEN_ATOMIC_WRITE_AND_CREATE | IAsyncFile::OPEN_CREATE;
	return toOperation(guarded([&] {
		return IAsyncFileSystem::filesystem()->open(
		    toRef(path).toString(), existing ? flags : flags | creating, 0644);
	}));
}
CrustaceanOperation* crustacean_pager_file_delete(CrustaceanKey path) {
	return toOperation(guarded(
	    [&] { return IAsyncFileSystem::filesystem()->incrementalDeleteFile(toRef(path).toString(), true); }));
}
CrustaceanOperation* crustacean_pager_unlock(DWALPager* pager, ArenaPage* page) {
	return toOperation(guarded([&] { return pager->unlock(Reference<ArenaPage>::addRef(page)); }));
}

int32_t crustacean_pager_corrupts_pages() {
	return g_network->isSimulated() && g_simulator->checkInjectedCorruption();
}
int32_t crustacean_pager_corrupted(CrustaceanKey path, int64_t first, int64_t end) {
	if (!g_network->isSimulated()) {
		return 0;
	}
	std::string name = toRef(path).toString();
	auto block = g_simulator->corruptedBlocks.lower_bound(std::make_pair(name, first));
	return block != g_simulator->corruptedBlocks.end() && block->first == name && block->second < end;
}
int32_t crustacean_pager_restarted() {
	return g_network->isSimulated() && g_simulator->restarted;
}
void crustacean_pager_resized(int64_t pageSize) {
	g_redwoodMetrics.updateMaxRecordCount(315.0 * pageSize / 4096);
}
CrustaceanOutcome crustacean_pager_recovered(DWALPager* pager, int32_t existing) {
	return attempted([&] {
		TraceEvent e(SevInfo, "RedwoodRecoveredPager");
		e.detail("OpenedExisting", existing != 0);
		pager->toTraceEvent(e);
		e.log();
	});
}
CrustaceanOutcome crustacean_pager_drained(DWALPager* pager) {
	return attempted([&] {
		TraceEvent e("RedwoodClearRemapQueue");
		pager->toTraceEvent(e);
		e.log();
	});
}
void crustacean_pager_closed(DWALPager* pager) {
	pager->finish();
}
}
