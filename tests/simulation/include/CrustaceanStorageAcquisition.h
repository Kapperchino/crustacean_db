#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanGranuleFetching.h"
#include "CrustaceanIncoming.h"
#include "CrustaceanStorageFeeds.h"

enum class CrustaceanAcquisitionPhase : uint32_t { Fetching, FetchingFeeds, Waiting };
enum class CrustaceanAcquisitionMishap : uint32_t { StaleVersion, LostVersion };
enum class CrustaceanAcquisitionReach : uint32_t { Nothing, Part, Everything };

class CrustaceanStorageAcquisition : NonCopyable {
public:
	CrustaceanStorageAcquisition(StorageServer* data, AddingShard* shard)
	  : data(data), shard(shard), id(deterministicRandom()->randomUniqueID()), interval("FetchKeys"), keys(shard->keys),
	    warningLogger(logFetchKeysWarning(shard)), startTime(now()),
	    metricReporter(id,
	                   startTime,
	                   keys,
	                   data->fetchKeysHistograms,
	                   data->currentRunningFetchKeys,
	                   data->counters.bytesFetched,
	                   data->counters.kvFetched),
	    readOptions({},
	                SERVER_KNOBS->FETCH_KEYS_LOWER_PRIORITY ? ReadType::FETCH : ReadType::NORMAL,
	                CacheResult::False) {
		data->changeFeedDestroys[id] = destroyedFeeds;
	}

	StorageServer* const data;
	AddingShard* shard;
	const UID id;
	TraceInterval interval;
	KeyRange keys;
	Future<Void> warningLogger;
	const double startTime;
	Version fetchVersion = invalidVersion;
	int64_t totalBytes = 0;
	PromiseStream<Key> destroyedFeeds;
	FetchKeysMetricReporter metricReporter;
	ReadOptions readOptions;
	std::vector<Key> surveyed;
	Future<Void> survey;
	FlowLock::Releaser slot;
	double executeStart = 0;
	std::vector<Key> feeds;
	Reference<BlobRestoreController> restoreController;
	Transaction tr;
	PromiseStream<RangeResult> results;
	Future<Void> hold;
	KeyRef rangeEnd;
	BlobRestoreRangeState rangeStatus;
	Key blockBegin;
	RangeResult block;
	int blockBytes = 0;
	Future<Void> feedFetch;
	Future<Void> durable;
	Future<Void> arrived;
	FetchInjectionInfo* batch = nullptr;
	Future<Void> newFeedFetch;
	StorageServerShard newShard;
};

extern "C" {
void crustacean_storage_acquisition_drop(CrustaceanStorageAcquisition* self) {
	delete self;
}
uint32_t crustacean_storage_acquisition_server(CrustaceanStorageAcquisition* self) {
	return self->data->shuttingDown;
}
int64_t crustacean_storage_acquisition_version(CrustaceanStorageAcquisition* self) {
	return self->data->version.get();
}
int64_t crustacean_storage_acquisition_durable(CrustaceanStorageAcquisition* self) {
	return self->data->durableVersion.get();
}
CrustaceanOperation* crustacean_storage_acquisition_reached(CrustaceanStorageAcquisition* self, int64_t version) {
	return awaited(self->data->version.whenAtLeast(version));
}
CrustaceanOperation* crustacean_storage_acquisition_made_durable(CrustaceanStorageAcquisition* self, int64_t version) {
	return awaited(self->data->durableVersion.whenAtLeast(version));
}
void crustacean_storage_acquisition_enter(CrustaceanStorageAcquisition* self, CrustaceanAcquisitionPhase phase) {
	switch (phase) {
	case CrustaceanAcquisitionPhase::Fetching:
		self->shard->phase = AddingShard::Fetching;
		return;
	case CrustaceanAcquisitionPhase::FetchingFeeds:
		self->shard->phase = AddingShard::FetchingCF;
		return;
	case CrustaceanAcquisitionPhase::Waiting:
		self->shard->phase = AddingShard::Waiting;
		return;
	}
}
CrustaceanOperation* crustacean_storage_acquisition_server_started(CrustaceanStorageAcquisition* self) {
	return awaited(self->data->coreStarted.getFuture() && delay(0));
}
void crustacean_storage_acquisition_forget_feed_removals(CrustaceanStorageAcquisition* self) {
	self->data->changeFeedDestroys.erase(self->id);
}
void crustacean_storage_acquisition_announce(CrustaceanStorageAcquisition* self) {
	StorageServer* data = self->data;
	DEBUG_KEY_RANGE("fetchKeysBegin", data->version.get(), self->shard->keys, data->thisServerID);
	TraceEvent(SevDebug, self->interval.begin(), data->thisServerID)
	    .detail("KeyBegin", self->shard->keys.begin)
	    .detail("KeyEnd", self->shard->keys.end)
	    .detail("Version", data->version.get())
	    .detail("FKID", self->id);
	self->survey = fetchChangeFeedMetadata(data, self->keys, self->destroyedFeeds, self->id, &self->surveyed);
	validate(data);
}
int64_t crustacean_storage_acquisition_last_available(CrustaceanStorageAcquisition* self) {
	StorageServer* data = self->data;
	Version lastAvailable = invalidVersion;
	auto available = data->newestAvailableVersion.intersectingRanges(self->keys);
	for (auto r = available.begin(); r != available.end(); ++r) {
		ASSERT(r->value() != latestVersion);
		lastAvailable = std::max(lastAvailable, r->value());
	}
	auto dirty = data->newestDirtyVersion.intersectingRanges(self->keys);
	for (auto r = dirty.begin(); r != dirty.end(); ++r) {
		lastAvailable = std::max(lastAvailable, r->value());
	}
	CODE_PROBE(lastAvailable != invalidVersion && lastAvailable >= data->durableVersion.get(),
	           "FetchKeys waits for previous available version to be durable");
	return lastAvailable;
}
CrustaceanOperation* crustacean_storage_acquisition_take_slot(CrustaceanStorageAcquisition* self) {
	TraceEvent(SevDebug, "FetchKeysVersionSatisfied", self->data->thisServerID).detail("FKID", self->interval.pairID);
	return awaited(self->data->fetchKeysParallelismLock.take(TaskPriority::DefaultYield));
}
void crustacean_storage_acquisition_hold_slot(CrustaceanStorageAcquisition* self) {
	self->slot = FlowLock::Releaser(self->data->fetchKeysParallelismLock);
	self->executeStart = now();
	++self->data->counters.fetchWaitingCount;
	self->data->counters.fetchWaitingMS += 1000 * (self->executeStart - self->startTime);
}
void crustacean_storage_acquisition_release_slot(CrustaceanStorageAcquisition* self) {
	self->slot.release();
}
CrustaceanOperation* crustacean_storage_acquisition_source(CrustaceanStorageAcquisition* self) {
	self->restoreController = makeReference<BlobRestoreController>(self->data->cx, self->keys);
	return awaited(map(BlobRestoreController::isRestoring(self->restoreController),
	                   [](bool restoring) { return uint32_t(restoring); }));
}
CrustaceanOperation* crustacean_storage_acquisition_feeds_listed(CrustaceanStorageAcquisition* self) {
	return awaited(map(self->survey, [self](Void) {
		self->feeds = self->surveyed;
		return Void();
	}));
}
CrustaceanOperation* crustacean_storage_acquisition_lock(CrustaceanStorageAcquisition* self) {
	return awaited(self->data->durableVersionLock.take());
}
void crustacean_storage_acquisition_unlock(CrustaceanStorageAcquisition* self) {
	self->data->durableVersionLock.release();
}
void crustacean_storage_acquisition_forget_locations(CrustaceanStorageAcquisition* self) {
	self->data->cx->invalidateCache(Key(), self->keys);
}

void crustacean_storage_acquisition_open_read(CrustaceanStorageAcquisition* self) {
	self->tr = Transaction(self->data->cx);
	self->tr.setOption(FDBTransactionOptions::PRIORITY_SYSTEM_IMMEDIATE);
	self->tr.setOption(FDBTransactionOptions::LOCK_AWARE);
	self->tr.trState->readOptions = self->readOptions;
	self->tr.trState->taskID = TaskPriority::FetchKeys;
}
int64_t crustacean_storage_acquisition_last_read(CrustaceanStorageAcquisition* self) {
	return self->shard->fetchVersion;
}
uint32_t crustacean_storage_acquisition_suffers(CrustaceanStorageAcquisition*, CrustaceanAcquisitionMishap mishap) {
	switch (mishap) {
	case CrustaceanAcquisitionMishap::StaleVersion:
		return g_network->isSimulated() && BUGGIFY_WITH_PROB(0.01);
	case CrustaceanAcquisitionMishap::LostVersion:
		return g_network->isSimulated() && BUGGIFY_WITH_PROB(0.01);
	}
}
CrustaceanOperation* crustacean_storage_acquisition_newest_committed(CrustaceanStorageAcquisition* self) {
	return awaited(self->tr.getRawReadVersion());
}
void crustacean_storage_acquisition_report_lost_version(CrustaceanStorageAcquisition* self, CrustaceanOutcome outcome) {
	TraceEvent(SevWarn, "FetchKeyGRVError", self->data->thisServerID).error(toError(outcome));
}
void crustacean_storage_acquisition_read_at(CrustaceanStorageAcquisition* self, int64_t version) {
	AddingShard* shard = self->shard;
	ASSERT(version >= shard->fetchVersion);
	self->fetchVersion = version;
	shard->fetchVersion = version;
	TraceEvent(SevDebug, "FetchKeysUnblocked", self->data->thisServerID)
	    .detail("FKID", self->interval.pairID)
	    .detail("Version", version);
	while (!shard->updates.empty() && shard->updates[0].version <= version) {
		shard->updates.pop_front();
	}
	self->tr.setVersion(version);
	self->results = PromiseStream<RangeResult>();
	self->hold = Future<Void>();
	self->rangeEnd = KeyRef();
}
CrustaceanOperation* crustacean_storage_acquisition_restored_source(CrustaceanStorageAcquisition* self) {
	return awaited(
	    map(BlobRestoreController::getRangeState(self->restoreController), [self](BlobRestoreRangeState const& status) {
		    self->rangeStatus = status;
		    return uint32_t(status.second.phase == BlobRestorePhase::COPYING_DATA ||
		                    status.second.phase == BlobRestorePhase::ERROR);
	    }));
}
CrustaceanOperation* crustacean_storage_acquisition_restored_version(CrustaceanStorageAcquisition* self,
                                                                     int64_t version) {
	return awaited(BlobRestoreController::getTargetVersion(self->restoreController, version));
}
void crustacean_storage_acquisition_read_servers(CrustaceanStorageAcquisition* self) {
	self->hold = tryGetRange(self->results, &self->tr, self->keys);
	self->rangeEnd = self->keys.end;
}
void crustacean_storage_acquisition_read_backup(CrustaceanStorageAcquisition* self, int64_t version) {
	self->hold = crustaceanFetchGranules(self->results, &self->tr, self->rangeStatus.first, version);
	self->rangeEnd = self->rangeStatus.first.end;
}
void crustacean_storage_acquisition_expect_blocks(CrustaceanStorageAcquisition* self) {
	self->blockBegin = self->keys.begin;
}
uint32_t crustacean_storage_acquisition_budget(CrustaceanStorageAcquisition* self) {
	return self->data->fetchKeysBudgetUsed.get();
}
CrustaceanOperation* crustacean_storage_acquisition_budget_changed(CrustaceanStorageAcquisition* self) {
	std::vector<Future<Void>> delays;
	if (SERVER_KNOBS->STORAGE_FETCH_KEYS_DELAY > 0) {
		delays.push_back(delayJittered(SERVER_KNOBS->STORAGE_FETCH_KEYS_DELAY));
	}
	delays.push_back(self->data->fetchKeysBudgetUsed.onChange());
	return awaited(waitForAll(delays));
}
CrustaceanOperation* crustacean_storage_acquisition_next_block(CrustaceanStorageAcquisition* self) {
	CODE_PROBE(true, "Fetching keys for transferred shard");
	return new CrustaceanIncoming<RangeResult, RangeResult>(self->results.getFuture(), self->block);
}
CrustaceanOperation* crustacean_storage_acquisition_store_block(CrustaceanStorageAcquisition* self, int64_t version) {
	StorageServer* data = self->data;
	RangeResult& block = self->block;
	self->blockBytes = (int)block.expectedSize() + (8 - (int)sizeof(KeyValueRef)) * block.size();
	TraceEvent(SevDebug, "FetchKeysBlock", data->thisServerID)
	    .detail("FKID", self->interval.pairID)
	    .detail("BlockRows", block.size())
	    .detail("BlockBytes", self->blockBytes)
	    .detail("KeyBegin", self->keys.begin)
	    .detail("KeyEnd", self->keys.end)
	    .detail("Last", block.size() ? block.end()[-1].key : std::string())
	    .detail("Version", version)
	    .detail("More", block.more);
	DEBUG_KEY_RANGE("fetchRange", version, self->keys, data->thisServerID);
	if (MUTATION_TRACKING_ENABLED) {
		for (auto& kv : block) {
			DEBUG_MUTATION("fetch", version, MutationRef(MutationRef::SetValue, kv.key, kv.value), data->thisServerID);
		}
	}
	self->metricReporter.addFetchedBytes(self->blockBytes, block.size());
	self->totalBytes += self->blockBytes;
	Standalone<VectorRef<KeyValueRef>> blockData(block, block.arena());
	Key blockEnd = block.size() > 0 && block.more ? keyAfter(block.back().key) : self->keys.end;
	KeyRange blockRange(KeyRangeRef(self->blockBegin, blockEnd));
	return awaited(data->storage.replaceRange(blockRange, blockData));
}
void crustacean_storage_acquisition_sample_block(CrustaceanStorageAcquisition* self) {
	StorageServer* data = self->data;
	for (auto& kv : self->block) {
		data->byteSampleApplySet(kv, invalidVersion);
	}
	if (self->block.more) {
		self->blockBegin = self->block.getReadThrough();
	} else {
		ASSERT(!self->block.readThrough.present());
		self->blockBegin = self->rangeEnd;
	}
	self->block = RangeResult();
	data->fetchKeysTotalCommitBytes += self->blockBytes;
	data->fetchKeysBytesBudget -= self->blockBytes;
	data->fetchKeysBudgetUsed.set(data->fetchKeysBytesBudget <= 0);
}
CrustaceanAcquisitionReach crustacean_storage_acquisition_reach(CrustaceanStorageAcquisition* self) {
	return self->blockBegin == self->keys.begin ? CrustaceanAcquisitionReach::Nothing
	       : self->blockBegin < self->keys.end  ? CrustaceanAcquisitionReach::Part
	                                            : CrustaceanAcquisitionReach::Everything;
}
void crustacean_storage_acquisition_report_failed_block(CrustaceanStorageAcquisition* self, CrustaceanOutcome outcome) {
	TraceEvent("FKBlockFail", self->data->thisServerID)
	    .errorUnsuppressed(toError(outcome))
	    .suppressFor(1.0)
	    .detail("FKID", self->interval.pairID);
}
void crustacean_storage_acquisition_ignore_locality(CrustaceanStorageAcquisition* self) {
	self->data->cx->enableLocalityLoadBalance = EnableLocalityLoadBalance::False;
	TraceEvent(SevWarnAlways, "FKDisableLB").detail("FKID", self->id);
}
void crustacean_storage_acquisition_report_attempts(CrustaceanStorageAcquisition* self,
                                                    uint32_t attempts,
                                                    int64_t version) {
	TraceEvent(SevWarn, "FetchPast", self->data->thisServerID)
	    .detail("TotalAttempts", attempts)
	    .detail("FKID", self->interval.pairID)
	    .detail("N", version)
	    .detail("E", self->data->version.get());
}
double crustacean_storage_acquisition_retry_delay(CrustaceanStorageAcquisition*) {
	return FLOW_KNOBS->PREVENT_FAST_SPIN_DELAY;
}
void crustacean_storage_acquisition_split(CrustaceanStorageAcquisition* self) {
	StorageServer* data = self->data;
	KeyRange fetched(KeyRangeRef(self->keys.begin, self->blockBegin));
	KeyRange missing(KeyRangeRef(self->blockBegin, self->keys.end));
	std::deque<Standalone<VerUpdateRef>> updates = std::move(self->shard->updates);
	if (data->shardAware) {
		StorageServerShard rightShard = data->shards[self->keys.begin]->toStorageServerShard();
		rightShard.range = missing;
		auto* leftShard = ShardInfo::addingSplitLeft(fetched, self->shard);
		leftShard->populateShard(rightShard);
		data->addShard(leftShard);
		data->addShard(ShardInfo::newShard(data, rightShard));
	} else {
		data->addShard(ShardInfo::addingSplitLeft(fetched, self->shard));
		data->addShard(ShardInfo::newAdding(data, missing));
	}
	self->shard = data->shards.rangeContaining(self->keys.begin).value()->adding.get();
	self->warningLogger = logFetchKeysWarning(self->shard);
	AddingShard* otherShard = data->shards.rangeContaining(self->blockBegin).value()->adding.get();
	self->keys = self->shard->keys;
	for (auto& update : updates) {
		splitMutations(data, data->shards, update);
	}
	CODE_PROBE(true, "fetchkeys has more");
	CODE_PROBE(self->shard->updates.size(), "Shard has updates");
	ASSERT(otherShard->updates.empty());
}

void crustacean_storage_acquisition_complete(CrustaceanStorageAcquisition* self) {
	StorageServer* data = self->data;
	if (!data->cx->enableLocalityLoadBalance) {
		data->cx->enableLocalityLoadBalance = EnableLocalityLoadBalance::True;
		TraceEvent(SevWarnAlways, "FKReenableLB").detail("FKID", self->id);
	}
	self->shard->fetchComplete.send(Void());
	if (SERVER_KNOBS->SHARDED_ROCKSDB_DELAY_COMPACTION_FOR_DATA_MOVE) {
		data->storage.markRangeAsActive(self->keys);
	}
	const double duration = now() - self->startTime;
	TraceEvent(SevInfo, "FetchKeysStats", data->thisServerID)
	    .detail("TotalBytes", self->totalBytes)
	    .detail("Duration", duration)
	    .detail("Rate", static_cast<double>(self->totalBytes) / duration);
	TraceEvent(SevDebug, "FKBeforeFinalCommit", data->thisServerID)
	    .detail("FKID", self->interval.pairID)
	    .detail("SV", data->storageVersion())
	    .detail("DV", data->durableVersion.get());
}
void crustacean_storage_acquisition_fetch_feeds(CrustaceanStorageAcquisition* self, int64_t until) {
	self->feedFetch = dispatchChangeFeeds(self->data,
	                                      self->id,
	                                      self->keys,
	                                      0,
	                                      until,
	                                      self->destroyedFeeds,
	                                      &self->feeds,
	                                      std::unordered_set<Key>(),
	                                      self->readOptions);
}
void crustacean_storage_acquisition_expect_data(CrustaceanStorageAcquisition* self, int64_t version) {
	StorageServer* data = self->data;
	self->durable = data->durableVersion.whenAtLeast(data->storageVersion() + 1);
	self->arrived = data->version.whenAtLeast(version);
}
CrustaceanOperation* crustacean_storage_acquisition_data_arrived(CrustaceanStorageAcquisition* self) {
	return awaited(self->arrived && self->durable);
}
CrustaceanOperation* crustacean_storage_acquisition_feeds_fetched(CrustaceanStorageAcquisition* self) {
	return awaited(self->feedFetch);
}
CrustaceanOperation* crustacean_storage_acquisition_turn_in_update(CrustaceanStorageAcquisition* self) {
	StorageServer* data = self->data;
	TraceEvent(SevDebug, "FKAfterFinalCommit", data->thisServerID)
	    .detail("FKID", self->interval.pairID)
	    .detail("SV", data->storageVersion())
	    .detail("DV", data->durableVersion.get());
	Promise<FetchInjectionInfo*> turn;
	data->readyFetchKeys.push_back(turn);
	return awaited(map(turn.getFuture(), [self](FetchInjectionInfo* batch) {
		self->batch = batch;
		return Void();
	}));
}
void crustacean_storage_acquisition_transfer(CrustaceanStorageAcquisition* self, int64_t version) {
	StorageServer* data = self->data;
	TraceEvent(SevDebug, "FKUpdateBatch", data->thisServerID).detail("FKID", self->interval.pairID);
	ASSERT(data->version.get() >= self->fetchVersion);
	self->shard->transferredVersion = version;
	data->mutableData().createNewVersion(version);
	ASSERT(version > data->storageVersion());
	ASSERT(version == data->data().getLatestVersion());
}
void crustacean_storage_acquisition_fetch_new_feeds(CrustaceanStorageAcquisition* self, int64_t after, int64_t until) {
	StorageServer* data = self->data;
	std::unordered_set<Key> newFeeds;
	auto ranges = data->keyChangeFeed.intersectingRanges(self->keys);
	for (auto& r : ranges) {
		for (auto& feed : r.value()) {
			CODE_PROBE(true, "SS fetching new change feed that didn't exist when fetch started");
			if (!feed->removing) {
				newFeeds.insert(feed->id);
			}
		}
	}
	for (auto& feed : self->feeds) {
		newFeeds.erase(feed);
	}
	self->newFeedFetch = dispatchChangeFeeds(data,
	                                         self->id,
	                                         self->keys,
	                                         after,
	                                         until,
	                                         self->destroyedFeeds,
	                                         &self->feeds,
	                                         newFeeds,
	                                         self->readOptions);
}
void crustacean_storage_acquisition_inject_updates(CrustaceanStorageAcquisition* self, int64_t version) {
	StorageServer* data = self->data;
	auto& updates = self->shard->updates;
	FetchInjectionInfo* batch = self->batch;
	TraceEvent(SevDebug, "FetchKeysHaveData", data->thisServerID)
	    .detail("FKID", self->interval.pairID)
	    .detail("Version", version)
	    .detail("StorageVersion", data->storageVersion());
	validate(data);
	ASSERT(updates.empty() || updates[0].version > self->fetchVersion);
	for (auto& update : updates) {
		update.version = version;
		batch->arena.dependsOn(update.arena());
	}
	int startSize = batch->changes.size();
	CODE_PROBE(startSize, "Adding fetch data to a batch which already has changes");
	batch->changes.resize(batch->changes.size() + updates.size());
	std::copy(updates.begin(), updates.end(), batch->changes.begin() + startSize);
	Version latest = version;
	for (auto change = batch->changes.begin() + startSize; change != batch->changes.end(); ++change) {
		ASSERT(change->version >= latest);
		latest = change->version;
		if (MUTATION_TRACKING_ENABLED) {
			for (auto& m : change->mutations) {
				DEBUG_MUTATION("fetchKeysFinalCommitInject", batch->changes[0].version, m, data->thisServerID);
			}
		}
	}
	updates.clear();
}
CrustaceanOperation* crustacean_storage_acquisition_new_feeds_fetched(CrustaceanStorageAcquisition* self) {
	return awaited(self->newFeedFetch);
}
void crustacean_storage_acquisition_make_available(CrustaceanStorageAcquisition* self, int64_t version) {
	StorageServer* data = self->data;
	TraceEvent(SevDebug, "FetchKeysHaveFeedData", data->thisServerID)
	    .detail("FKID", self->interval.pairID)
	    .detail("Version", version)
	    .detail("StorageVersion", data->storageVersion());
	if (data->shardAware) {
		self->newShard = data->shards[self->keys.begin]->toStorageServerShard();
		ASSERT(self->newShard.range == self->keys);
		ASSERT(self->newShard.getShardState() == StorageServerShard::ReadWritePending);
		self->newShard.setShardState(StorageServerShard::ReadWrite);
		updateStorageShard(data, self->newShard);
	}
	setAvailableStatus(data, self->keys, true);
}
void crustacean_storage_acquisition_finish(CrustaceanStorageAcquisition* self) {
	StorageServer* data = self->data;
	AddingShard* shard = self->shard;
	ASSERT(data->shards[shard->keys.begin]->assigned() && data->shards[shard->keys.begin]->keys == shard->keys);
	data->newestAvailableVersion.insert(shard->keys, latestVersion);
	shard->readWrite.send(Void());
	if (data->shardAware) {
		data->addShard(ShardInfo::newShard(data, self->newShard));
		coalescePhysicalShards(data, self->keys);
	} else {
		data->addShard(ShardInfo::newReadWrite(shard->keys, data));
		coalesceShards(data, self->keys);
	}
	validate(data);
	++data->counters.fetchExecutingCount;
	data->counters.fetchExecutingMS += 1000 * (now() - self->executeStart);
	TraceEvent(SevDebug, self->interval.end(), data->thisServerID);
}

void crustacean_storage_acquisition_report_end(CrustaceanStorageAcquisition* self, CrustaceanOutcome outcome) {
	TraceEvent(SevDebug, self->interval.end(), self->data->thisServerID)
	    .errorUnsuppressed(toError(outcome))
	    .detail("Version", self->data->version.get());
}
void crustacean_storage_acquisition_discard_stored(CrustaceanStorageAcquisition* self) {
	StorageServer* data = self->data;
	data->storage.clearRange(self->keys);
	++data->counters.kvSystemClearRanges;
	data->byteSampleApplyClear(self->keys, invalidVersion);
}
void crustacean_storage_acquisition_discard_applied(CrustaceanStorageAcquisition* self) {
	StorageServer* data = self->data;
	ASSERT(data->data().getLatestVersion() > data->version.get());
	removeDataRange(
	    data, data->addVersionToMutationLog(data->data().getLatestVersion()), data->shards, self->keys);
	setAvailableStatus(data, self->keys, false);
	data->newestDirtyVersion.insert(self->keys, data->data().getLatestVersion());
}
void crustacean_storage_acquisition_fail(CrustaceanStorageAcquisition* self, CrustaceanOutcome outcome) {
	const Error error = toError(outcome);
	TraceEvent(SevError, "FetchKeysError", self->data->thisServerID)
	    .error(error)
	    .detail("Elapsed", now() - self->startTime)
	    .detail("KeyBegin", self->keys.begin)
	    .detail("KeyEnd", self->keys.end);
	if (error.code() != error_code_actor_cancelled) {
		self->data->otherError.sendError(error);
	}
}

uint64_t crustacean_storage_acquisition_run(CrustaceanStorageAcquisition*,
                                            const uint64_t server[2],
                                            CrustaceanCompletion);
}

Future<Void> fetchKeys(StorageServer* data, AddingShard* shard) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_acquisition_run(new CrustaceanStorageAcquisition(data, shard), server, completion);
	});
}
