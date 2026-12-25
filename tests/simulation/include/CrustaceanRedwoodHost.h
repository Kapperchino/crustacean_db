#pragma once
#include "CrustaceanRedwoodTree.h"

struct CrustaceanTreeIds {
	const LogicalPageID* first;
	size_t count;
};
struct CrustaceanTreeRoot {
	uint32_t height;
	CrustaceanTreeIds ids;
};
struct CrustaceanTreeRetired {
	int64_t version;
	uint32_t height;
	CrustaceanTreeIds ids;
};
struct CrustaceanTreeTerritory {
	int64_t domain;
	size_t prefix;
};
struct CrustaceanTreeReading {
	uint32_t reason, height;
	int32_t priority, isCacheable;
};
struct CrustaceanTreeKeptDecoding {
	int32_t isChecked;
	const void* cache;
};
struct CrustaceanTreeLeaf {
	uint8_t* data;
	size_t size;
};
struct CrustaceanTreeFill {
	int64_t blocks;
	double used, stored;
	int64_t records, bytes;
};
enum class CrustaceanTreeTally : uint32_t {
	Committed,
	Started,
	Built,
	Modified,
	Forced,
	Detached,
	Freed,
	Requeued,
	ScanStarted,
	Scanned,
	LookupStarted,
	LookedUp
};

inline BTreeNodeLinkRef toRef(const CrustaceanTreeIds& ids) {
	return BTreeNodeLinkRef(const_cast<LogicalPageID*>(ids.first), ids.count);
}
inline CrustaceanTreeIds toCrustacean(const BTreeNodeLinkRef& ids) {
	return { ids.begin(), size_t(ids.size()) };
}
template <class Act>
CrustaceanOutcome crustaceanTreeAttempt(Act act) {
	try {
		return { uint64_t(act()), CrustaceanState::Ready, 0, 0 };
	} catch (Error& error) {
		return failed(error);
	} catch (...) {
		return failed(unknown_error());
	}
}
inline uint64_t encode(const Reference<const ArenaPage>& page) {
	return reinterpret_cast<uint64_t>(Reference<const ArenaPage>(page).extractPtr());
}
inline uint64_t encode(const Optional<VersionedBTree::LazyClearQueueEntry>& entry) {
	return entry.present() ? reinterpret_cast<uint64_t>(new VersionedBTree::LazyClearQueueEntry(entry.get())) : 0;
}

extern "C" {

CrustaceanOperation* crustacean_tree_pager_recover(VersionedBTree* tree) {
	return toOperation(guarded([&] { return tree->m_pager->init(); }));
}
CrustaceanOutcome crustacean_tree_pager_restore(VersionedBTree* tree, CrustaceanTreeRoot* root) {
	return crustaceanTreeAttempt([&] {
		bool isStored = tree->restore();
		*root = { tree->m_header.height, toCrustacean(tree->m_header.root) };
		return isStored;
	});
}
CrustaceanOutcome crustacean_tree_pager_start_backlog(VersionedBTree* tree, LogicalPageID page) {
	return crustaceanTreeAttempt([&] {
		tree->m_lazyClearQueue.create(tree->m_pager, page, "LazyClearQueue", tree->m_pager->newLastQueueID(), false);
		tree->m_header.lazyDeleteQueue = tree->m_lazyClearQueue.getState();
		return 0;
	});
}
void crustacean_tree_pager_opened(VersionedBTree* tree) {
	tree->traceRecovery();
}
void crustacean_tree_pager_fail(VersionedBTree* tree, CrustaceanOutcome fault) {
	if (tree->m_errorPromise.canBeSet()) {
		tree->m_errorPromise.sendError(toError(fault));
	}
}
CrustaceanOperation* crustacean_tree_pager_audit(VersionedBTree* tree) {
	return toOperation(guarded([&] { return VersionedBTree::auditPages(tree); }));
}

size_t crustacean_tree_pager_block_size(const VersionedBTree* tree) {
	return tree->m_pager->getLogicalPageSize();
}
size_t crustacean_tree_pager_usable_size(const VersionedBTree* tree) {
	return ArenaPage::getUsableSize(tree->m_pager->getLogicalPageSize(), tree->m_encodingType);
}
int64_t crustacean_tree_pager_committed(const VersionedBTree* tree) {
	return tree->m_pager->getLastCommittedVersion();
}
int64_t crustacean_tree_pager_oldest(const VersionedBTree* tree) {
	return tree->m_pager->getOldestReadableVersion();
}
CrustaceanOutcome crustacean_tree_pager_retain_from(VersionedBTree* tree, int64_t version) {
	return crustaceanTreeAttempt([&] {
		tree->m_pager->setOldestReadableVersion(version);
		return 0;
	});
}
CrustaceanOperation* crustacean_tree_pager_commit(VersionedBTree* tree, int64_t version, const CrustaceanTreeRoot* root) {
	return toOperation(guarded([&] {
		tree->m_header.height = root->height;
		tree->m_header.root = BTreeNodeLink(toRef(root->ids));
		tree->m_header.lazyDeleteQueue = tree->m_lazyClearQueue.getState();
		return tree->m_pager->commit(version, ObjectWriter::toValue(tree->m_header, Unversioned()));
	}));
}

IPagerSnapshot* crustacean_tree_snapshot_open(VersionedBTree* tree, int64_t version, CrustaceanOutcome* outcome) {
	IPagerSnapshot* snapshot = nullptr;
	*outcome = crustaceanTreeAttempt([&] {
		snapshot = tree->m_pager->getReadSnapshot(version).extractPtr();
		return 0;
	});
	return snapshot;
}
void crustacean_tree_snapshot_release(IPagerSnapshot* snapshot) {
	snapshot->delref();
}
int64_t crustacean_tree_snapshot_version(const IPagerSnapshot* snapshot) {
	return snapshot->getVersion();
}
CrustaceanOutcome crustacean_tree_snapshot_root(IPagerSnapshot* snapshot, CrustaceanTreeIds* ids) {
	return crustaceanTreeAttempt([&] {
		if (!snapshot->extra.valid()) {
			KeyRef record = snapshot->getMetaKey();
			if (!record.empty()) {
				auto header = ObjectReader::fromStringRef<VersionedBTree::BTreeCommitHeader>(record, Unversioned());
				snapshot->extra = new BTreeNodeLink(header.root, header.root.arena());
			}
		}
		*ids = snapshot->extra.valid() ? toCrustacean(*snapshot->extra.getPtr<BTreeNodeLink>()) : CrustaceanTreeIds{};
		return 0;
	});
}
CrustaceanOperation* crustacean_tree_snapshot_read(IPagerSnapshot* snapshot,
                                              CrustaceanTreeIds ids,
                                              const CrustaceanTreeReading* reading) {
	auto reason = PagerEventReasons(reading->reason);
	return toOperation(guarded([&] {
		BTreeNodeLink link(toRef(ids));
		auto page = link.size() == 1
		                ? snapshot->getPhysicalPage(
		                      reason, reading->height, link.front(), reading->priority, reading->isCacheable, false)
		                : snapshot->getMultiPhysicalPage(
		                      reason, reading->height, link, reading->priority, reading->isCacheable, false);
		return map(page, [link](Reference<const ArenaPage> page) {
			auto& metrics = g_redwoodMetrics.level(((const BTreePage*)page->data())->height).metrics;
			metrics.pageRead += 1;
			metrics.pageReadExt += link.size() - 1;
			return page;
		});
	}));
}
CrustaceanOutcome crustacean_tree_snapshot_preload(IPagerSnapshot* snapshot, CrustaceanTreeIds ids) {
	auto reason = PagerEventReasons::RangePrefetch;
	return crustaceanTreeAttempt([&] {
		g_redwoodMetrics.metric.btreeLeafPreload += 1;
		g_redwoodMetrics.metric.btreeLeafPreloadExt += ids.count - 1;
		if (ids.count == 1) {
			snapshot->getPhysicalPage(reason, nonBtreeLevel, *ids.first, ioLeafPriority, true, true);
		} else {
			snapshot->getMultiPhysicalPage(reason, nonBtreeLevel, toRef(ids), ioLeafPriority, true, true);
		}
		return 0;
	});
}

void crustacean_tree_page_retain(const ArenaPage* page) {
	page->addref();
}
void crustacean_tree_page_release(const ArenaPage* page) {
	page->delref();
}
CrustaceanTreeLeaf crustacean_tree_page_view(const ArenaPage* page) {
	return { page->mutateData(), size_t(page->dataSize()) };
}
CrustaceanOutcome crustacean_tree_page_domain(const VersionedBTree* tree, const ArenaPage* page, int64_t* domain) {
	return crustaceanTreeAttempt([&] {
		bool hasDomain = page->isEncrypted() && tree->m_keyProvider->enableEncryptionDomain();
		*domain = hasDomain ? page->getEncryptionDomainId() : 0;
		return hasDomain;
	});
}
CrustaceanTreeKeptDecoding crustacean_tree_page_decoding(const ArenaPage* page) {
	bool isChecked = page->extra.valid();
	return { isChecked, isChecked ? page->extra.getPtr<CrustaceanTreeDecoding>()->cache : nullptr };
}
void crustacean_tree_page_keep_decoding(const ArenaPage* page, const void* cache) {
	page->extra = makeReference<CrustaceanTreeDecoding>(cache);
}

ArenaPage* crustacean_tree_draft_open(VersionedBTree* tree, size_t blocks, uint32_t height) {
	Reference<ArenaPage> page = tree->m_pager->newPageBuffer(blocks);
	page->init(tree->m_encodingType, blocks == 1 ? PageType::BTreeNode : PageType::BTreeSuperNode, height);
	return page.extractPtr();
}
ArenaPage* crustacean_tree_draft_copy(const ArenaPage* page) {
	Reference<ArenaPage> copy = page->clone();
	if (page->extra.valid()) {
		copy->extra = page->extra.getReference<CrustaceanTreeDecoding>();
	}
	return copy.extractPtr();
}
CrustaceanOperation* crustacean_tree_draft_seal(VersionedBTree* tree, ArenaPage* draft, const int64_t* domain) {
	if (!draft->isEncrypted()) {
		return nullptr;
	}
	return toOperation(guarded([&] {
		auto key = domain ? tree->m_keyProvider->getLatestEncryptionKey(*domain)
		                  : tree->m_keyProvider->getLatestDefaultEncryptionKey();
		return map(key, [page = Reference<ArenaPage>::addRef(draft)](ArenaPage::EncryptionKey key) {
			page->encryptionKey = key;
			return Void();
		});
	}));
}
CrustaceanOperation* crustacean_tree_pager_allocate(VersionedBTree* tree) {
	return toOperation(guarded([&] { return tree->m_pager->newPageID(); }));
}
CrustaceanOutcome crustacean_tree_pager_write(VersionedBTree* tree,
                            uint32_t reason,
                            uint32_t height,
                            CrustaceanTreeIds ids,
                            LogicalPageID parent,
                            ArenaPage* draft) {
	Reference<ArenaPage> page(draft);
	return crustaceanTreeAttempt([&] {
		page->setLogicalPageInfo(*ids.first, parent);
		tree->m_pager->updatePage(PagerEventReasons(reason), height, BTreeNodeLink(toRef(ids)), page);
		return 0;
	});
}
CrustaceanOperation* crustacean_tree_pager_replace(VersionedBTree* tree,
                                              uint32_t height,
                                              LogicalPageID id,
                                              LogicalPageID parent,
                                              ArenaPage* draft,
                                              int64_t version) {
	Reference<ArenaPage> page(draft);
	return toOperation(guarded([&] {
		page->setLogicalPageInfo(id, parent);
		return tree->m_pager->atomicUpdatePage(PagerEventReasons::Commit, height, id, page, version);
	}));
}
CrustaceanOutcome crustacean_tree_pager_free(VersionedBTree* tree, LogicalPageID id, int64_t version) {
	return crustaceanTreeAttempt([&] {
		tree->m_pager->freePage(id, version);
		return 0;
	});
}
CrustaceanOutcome crustacean_tree_pager_detach(VersionedBTree* tree, LogicalPageID id, int64_t version) {
	return crustaceanTreeAttempt([&] { return tree->m_pager->detachRemappedPage(id, version); });
}

CrustaceanOperation* crustacean_tree_backlog_pop(VersionedBTree* tree) {
	return toOperation(guarded([&] { return tree->m_lazyClearQueue.pop(); }));
}
CrustaceanTreeRetired crustacean_tree_retired_view(const VersionedBTree::LazyClearQueueEntry* entry) {
	return { entry->version, entry->height, toCrustacean(entry->pageID) };
}
void crustacean_tree_retired_drop(VersionedBTree::LazyClearQueueEntry* entry) {
	delete entry;
}
CrustaceanOutcome crustacean_tree_backlog_push_back(VersionedBTree* tree, const CrustaceanTreeRetired* retired) {
	return crustaceanTreeAttempt([&] {
		tree->m_lazyClearQueue.pushBack({ uint8_t(retired->height), retired->version, toRef(retired->ids) });
		return 0;
	});
}
CrustaceanOutcome crustacean_tree_backlog_push_front(VersionedBTree* tree, const CrustaceanTreeRetired* retired) {
	return crustaceanTreeAttempt([&] {
		tree->m_lazyClearQueue.pushFront({ uint8_t(retired->height), retired->version, toRef(retired->ids) });
		return 0;
	});
}
CrustaceanOperation* crustacean_tree_backlog_flush(VersionedBTree* tree) {
	return toOperation(guarded([&] { return tree->m_lazyClearQueue.flush(); }));
}

int32_t crustacean_tree_keyring_separates(const VersionedBTree* tree) {
	return isEncodingTypeEncrypted(tree->m_encodingType) && tree->m_keyProvider->enableEncryptionDomain();
}
int64_t crustacean_tree_keyring_default(const VersionedBTree* tree) {
	return tree->m_keyProvider->getDefaultEncryptionDomainId();
}
CrustaceanTreeTerritory crustacean_tree_keyring_territory(const VersionedBTree* tree, CrustaceanKey key) {
	auto [domain, prefix] = tree->m_keyProvider->getEncryptionDomain(toRef(key));
	return { domain, prefix };
}

void crustacean_tree_pager_observe(CrustaceanTreeTally tally, uint32_t height, const CrustaceanTreeFill* fill) {
	auto& global = g_redwoodMetrics.metric;
	auto& level = g_redwoodMetrics.level(height);
	auto& metrics = level.metrics;
	int extra = fill->blocks - 1;
	switch (tally) {
	case CrustaceanTreeTally::Committed:
		++global.opCommit;
		break;
	case CrustaceanTreeTally::Started:
		++metrics.pageCommitStart;
		break;
	case CrustaceanTreeTally::Built:
		g_redwoodMetrics.kvSizeWritten->sample(fill->bytes);
		metrics.pageBuild += 1;
		metrics.pageBuildExt += extra;
		level.buildFillPctSketch->samplePercentage(fill->used);
		level.buildStoredPctSketch->samplePercentage(fill->stored);
		level.buildItemCountSketch->sampleRecordCounter(fill->records);
		break;
	case CrustaceanTreeTally::Modified:
		metrics.pageModify += 1;
		metrics.pageModifyExt += extra;
		level.modifyFillPctSketch->samplePercentage(fill->used);
		level.modifyStoredPctSketch->samplePercentage(fill->stored);
		level.modifyItemCountSketch->sampleRecordCounter(fill->records);
		g_redwoodMetrics.kvSizeWritten->sample(fill->bytes);
		break;
	case CrustaceanTreeTally::Forced:
		++metrics.forceUpdate;
		break;
	case CrustaceanTreeTally::Detached:
		++metrics.detachChild;
		break;
	case CrustaceanTreeTally::Freed:
		metrics.lazyClearFree += 1;
		metrics.lazyClearFreeExt += extra;
		break;
	case CrustaceanTreeTally::Requeued:
		metrics.lazyClearRequeue += 1;
		metrics.lazyClearRequeueExt += extra;
		break;
	case CrustaceanTreeTally::ScanStarted:
		++global.opGetRange;
		break;
	case CrustaceanTreeTally::Scanned:
		g_redwoodMetrics.kvSizeReadByGetRange->sample(fill->bytes);
		break;
	case CrustaceanTreeTally::LookupStarted:
		++global.opGet;
		break;
	case CrustaceanTreeTally::LookedUp:
		g_redwoodMetrics.kvSizeReadByGet->sample(fill->bytes);
		break;
	}
}

void crustacean_tree_range_take(CrustaceanTreeRangeSink* sink, CrustaceanKey key, CrustaceanKey value) {
	auto& result = sink->result;
	result.push_back(result.arena(), KeyValueRef(KeyRef(result.arena(), toRef(key)), toRef(value)));
}
void crustacean_tree_range_hold(CrustaceanTreeRangeSink* sink, const ArenaPage* page) {
	sink->result.arena().dependsOn(page->getArena());
}
void crustacean_tree_value_take(CrustaceanTreeValueSink* sink, CrustaceanKey value) {
	sink->result = Value();
	sink->result.get().contents() = toRef(value);
}
void crustacean_tree_value_hold(CrustaceanTreeValueSink* sink, const ArenaPage* page) {
	sink->result.get().arena().dependsOn(page->getArena());
}
}
