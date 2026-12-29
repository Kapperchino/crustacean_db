#pragma once
#include "CrustaceanFlow.h"

class CrustaceanShardRemains : NonCopyable {
public:
	CrustaceanShardRemains(StorageServer* data, Version version, const CrustaceanMoving* moving)
	  : data(data), version(version), moving(moving), id(metaOf(moving).id) {}

	StorageServer* const data;
	const Version version;
	const CrustaceanMoving* const moving;
	const UID id;
	Version cleared = invalidVersion;
};

class CrustaceanUpdateShelf : NonCopyable {
public:
	CrustaceanUpdateShelf(StorageServer* data, UID id)
	  : id(id), store(data->storage.getKeyValueStore()), range(persistUpdatesKeyRange(id)) {}

	const UID id;
	IKeyValueStore* const store;
	const KeyRange range;
	KeyRange loading;
	RangeResult loaded;
};

extern "C" {
void crustacean_checkpoint_drop(CheckpointMetaData* checkpoint) {
	delete checkpoint;
}
const CrustaceanMoves* crustacean_storage_server_moves(StorageServer* data) {
	return data->moveInShards.moves;
}
CrustaceanHorizon crustacean_storage_server_horizon(StorageServer* data) {
	return { data->version.get(), data->durableVersion.get() };
}
void crustacean_storage_server_report_move(StorageServer* data, const CrustaceanMoving* moving) {
	TraceEvent(SevDebug, "SSNewMoveInShard", data->thisServerID).detail("MoveInShard", metaOf(moving).toString());
}
void crustacean_storage_server_report_cancelled(StorageServer* data, const CrustaceanMoving* moving) {
	TraceEvent(SevDebug, "MoveInCancelled", data->thisServerID)
	    .detail("MoveInShard", metaOf(moving).toString())
	    .detail("Version", data->data().getLatestVersion());
}
void crustacean_storage_server_log_record(StorageServer* data, const CrustaceanMoving* moving, uint32_t phase) {
	MoveInShardMetaData meta = metaOf(moving);
	meta.setPhase(MoveInPhase(phase));
	data->addMutationToMutationLog(
	    data->addVersionToMutationLog(data->data().getLatestVersion()),
	    MutationRef(MutationRef::SetValue, persistMoveInShardKey(meta.id), moveInShardValue(meta)));
}

CrustaceanUpdateShelf* crustacean_update_shelf_new(StorageServer* data, CrustaceanProxyUid id) {
	return new CrustaceanUpdateShelf(data, toUid(id));
}
void crustacean_update_shelf_drop(CrustaceanUpdateShelf* self) {
	delete self;
}
int32_t crustacean_update_shelf_severity() {
	return SERVER_KNOBS->PHYSICAL_SHARD_MOVE_LOG_SEVERITY;
}
CrustaceanSpan crustacean_update_shelf_keys(CrustaceanUpdateShelf* self, int64_t begin, int64_t end) {
	self->loading = KeyRangeRef(persistUpdatesKey(self->id, begin), persistUpdatesKey(self->id, end));
	return toEstateSpan(self->loading);
}
CrustaceanOperation* crustacean_update_shelf_read(CrustaceanUpdateShelf* self, CrustaceanSpan keys) {
	return awaited(map(self->store->readRange(KeyRangeRef(toRef(keys.begin), toRef(keys.end)),
	                                          SERVER_KNOBS->FETCH_SHARD_UPDATES_BYTE_LIMIT,
	                                          SERVER_KNOBS->FETCH_SHARD_UPDATES_BYTE_LIMIT),
	                   [self](RangeResult const& found) {
		                   self->loaded = found;
		                   return Void();
	                   }));
}
CrustaceanOutcome crustacean_update_shelf_loaded(CrustaceanUpdateShelf* self,
                                                 CrustaceanCollector<CrustaceanUpdatePage> pages) {
	return attempted([&] {
		const RangeResult loaded = std::exchange(self->loaded, RangeResult());
		for (const auto& row : loaded) {
			const Version version = decodePersistUpdateVersion(row.key.removePrefix(self->range.begin));
			auto update = std::make_unique<CrustaceanUpdate>(
			    BinaryReader::fromStringRef<CrustaceanUpdate>(row.value, IncludeVersion()));
			ASSERT(version == update->version);
			const size_t payload = update->expectedSize(), mutations = update->mutations.size();
			pages({ version, payload, mutations, update.release() });
		}
		return int(!loaded.more);
	});
}

void crustacean_storage_remains_drop(CrustaceanShardRemains* self) {
	delete self;
}
void crustacean_storage_remains_report(CrustaceanShardRemains* self) {
	TraceEvent(moveSeverity(), "CleanUpMoveInShardBegin", self->data->thisServerID)
	    .detail("MoveInShard", metaOf(self->moving).toString())
	    .detail("Version", self->version);
}
CrustaceanOperation* crustacean_storage_remains_made_durable(CrustaceanShardRemains* self, int64_t version) {
	return awaited(self->data->durableVersion.whenAtLeast(version));
}
int64_t crustacean_storage_remains_version(CrustaceanShardRemains* self) {
	return self->version;
}
int64_t crustacean_storage_remains_clear_updates(CrustaceanShardRemains* self) {
	StorageServer* data = self->data;
	platform::eraseDirectoryRecursive(fetchedCheckpointDir(data->folder, self->id));
	self->cleared = data->data().getLatestVersion();
	const KeyRange updates = persistUpdatesKeyRange(self->id);
	data->addMutationToMutationLog(data->addVersionToMutationLog(self->cleared),
	                               MutationRef(MutationRef::ClearRange, updates.begin, updates.end));
	return self->cleared;
}
void crustacean_storage_remains_clear_record(CrustaceanShardRemains* self) {
	const Key record = persistMoveInShardKey(self->id);
	self->data->addMutationToMutationLog(self->data->addVersionToMutationLog(self->cleared),
	                                     MutationRef(MutationRef::ClearRange, record, keyAfter(record)));
}
uint64_t crustacean_storage_remains_run(CrustaceanShardRemains*,
                                        StorageServer*,
                                        const CrustaceanMoving*,
                                        CrustaceanCompletion);
}

static Future<Void> cleanUpMoveInShard(StorageServer* data, Version version, const CrustaceanMoving* moving) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_remains_run(
		    new CrustaceanShardRemains(data, version, moving), data, moving, completion);
	});
}

class CrustaceanShardTransfer : NonCopyable {
public:
	CrustaceanShardTransfer(StorageServer* data, const CrustaceanMoving* moving)
	  : data(data), moving(moving), id(metaOf(moving).id), dir(fetchedCheckpointDir(data->folder, id)) {}

	MoveInShardMetaData meta() const { return metaOf(moving); }
	std::string toString() const { return meta().toString(); }

	Future<Void> fetchCheckpoints() {
		for (const auto& [range, record] : g_network->isSimulated() ? records : decltype(records)()) {
			TraceEvent(moveSeverity(), "FetchShardCheckpointMetaData", data->thisServerID)
			    .detail("MoveInShardID", id)
			    .detail("Range", range)
			    .detail("CheckpointMetaData", record.toString());
		}
		platform::eraseDirectoryRecursive(dir);
		ASSERT(platform::createDirectory(dir));
		TraceEvent(SevInfo, "FetchShardFetchCheckpointsBegin", data->thisServerID)
		    .detail("MoveInShardID", id);
		std::vector<Future<CheckpointMetaData>> fetches;
		for (const auto& [range, record] : records) {
			const std::string checkpointDir = joinPath(dir, deterministicRandom()->randomAlphaNumeric(8));
			if (!platform::createDirectory(checkpointDir)) {
				throw retry();
			}
			fetches.push_back(fetchCheckpointRanges(data->cx, record, checkpointDir, { range }));
		}
		return store(fetched, getAll(fetches));
	}



	void adoptSample(CheckpointMetaData const& checkpoint, KeyValue const& row) {
		const int64_t size = BinaryReader::fromStringRef<int64_t>(row.value, Unversioned());
		const KeyRef key = row.key.removePrefix(persistByteSampleKeys.begin);
		if (checkpoint.containsKey(key)) {
			TraceEvent(moveSeverity(), "StorageRestoreCheckpointKeySample", data->thisServerID)
			    .detail("Checkpoint", checkpoint.checkpointID.toString())
			    .detail("SampleKey", key)
			    .detail("Size", size);
			sampleBytes(data, key, size);
			data->metrics.notifyBytes(key, size);
			data->addMutationToMutationLogOrStorage(invalidVersion,
			                                        MutationRef(MutationRef::SetValue, row.key, row.value));
		} else {
			TraceEvent(moveSeverity(), "StorageRestoreCheckpointKeySampleNotInRange", data->thisServerID)
			    .detail("Checkpoint", checkpoint.toString())
			    .detail("SampleKey", key)
			    .detail("Size", size);
		}
	}
	void adoptData() {
		const MoveInShardMetaData meta = this->meta();
		for (const auto& range : meta.ranges) {
			data->storage.persistRangeMapping(range, true);
		}
		for (const auto& checkpoint : meta.checkpoints) {
			if (checkpoint.bytesSampleFile.present()) {
				std::unique_ptr<ICheckpointByteSampleReader> reader = newCheckpointByteSampleReader(checkpoint);
				while (reader->hasNext()) {
					adoptSample(checkpoint, reader->next());
				}
			}
		}
	}







	StorageServer* const data;
	const CrustaceanMoving* const moving;
	const UID id;
	const std::string dir;
	FlowLock::Releaser slot;
	std::vector<std::pair<KeyRange, CheckpointMetaData>> records;
	std::vector<CheckpointMetaData> fetched;
	FetchInjectionInfo* batch = nullptr;
};

extern "C" {
void crustacean_storage_transfer_drop(CrustaceanShardTransfer* self) {
	delete self;
}
CrustaceanShardTransfer* crustacean_storage_transfer_new(StorageServer* data, const CrustaceanMoving* moving) {
	return new CrustaceanShardTransfer(data, moving);
}
void crustacean_storage_transfer_persist(CrustaceanShardTransfer* self) {
	const MoveInShardMetaData meta = self->meta();
	self->data->storage.writeKeyValue(KeyValueRef(persistMoveInShardKey(meta.id), moveInShardValue(meta)));
	TraceEvent(moveSeverity(), "UpdatedMoveInShardMetaData", self->data->thisServerID)
	    .detail("Shard", meta.toString())
	    .detail("ShardKey", persistMoveInShardKey(meta.id))
	    .detail("DurableVersion", self->data->durableVersion.get());
}
int64_t crustacean_storage_transfer_open_log(CrustaceanShardTransfer* self) {
	return self->data->addVersionToMutationLog(self->data->data().getLatestVersion()).version;
}
CrustaceanOperation* crustacean_storage_transfer_made_durable(CrustaceanShardTransfer* self, int64_t version) {
	return awaited(self->data->durableVersion.whenAtLeast(version));
}
void crustacean_storage_transfer_report_begin(CrustaceanShardTransfer* self) {
	TraceEvent(SevInfo, "FetchShardBegin", self->data->thisServerID).detail("MoveInShard", self->toString());
}
CrustaceanOperation* crustacean_storage_transfer_ready(CrustaceanShardTransfer* self) {
	return awaited(self->data->coreStarted.getFuture() &&
	               self->data->durableVersion.whenAtLeast(self->meta().createVersion + 1));
}
CrustaceanOperation* crustacean_storage_transfer_take_slot(CrustaceanShardTransfer* self) {
	return awaited(self->data->fetchKeysParallelismLock.take(TaskPriority::DefaultYield));
}
void crustacean_storage_transfer_hold_slot(CrustaceanShardTransfer* self) {
	self->slot = FlowLock::Releaser(self->data->fetchKeysParallelismLock);
}
void crustacean_storage_transfer_report_phase(CrustaceanShardTransfer* self) {
	TraceEvent(moveSeverity(), "FetchShardLoop", self->data->thisServerID)
	    .detail("MoveInShard", self->toString());
}
void crustacean_storage_transfer_report_failure(CrustaceanShardTransfer* self, CrustaceanOutcome fault) {
	TraceEvent(SevWarn, "FetchShardError", self->data->thisServerID)
	    .errorUnsuppressed(toError(fault))
	    .detail("MoveInShardID", self->id)
	    .detail("MoveInShard", self->toString());
}
void crustacean_storage_transfer_clean_up(CrustaceanShardTransfer* self) {
	StorageServer* data = self->data;
	data->actors.add(cleanUpMoveInShard(data, data->data().getLatestVersion(), self->moving));
}
CrustaceanOutcome crustacean_storage_transfer_finish(CrustaceanShardTransfer* self) {
	return attempted([&] {
		validate(self->data);
		TraceEvent(SevInfo, "FetchShardEnd", self->data->thisServerID).detail("MoveInShard", self->toString());
	});
}
void crustacean_storage_transfer_report_search(CrustaceanShardTransfer* self) {
	TraceEvent(SevInfo, "FetchShardCheckpointMetaDataBegin", self->data->thisServerID)
	    .detail("MoveInShard", self->toString());
}
void crustacean_storage_transfer_forget_locations(CrustaceanShardTransfer* self) {
	self->records.clear();
	for (const auto& range : self->meta().ranges) {
		self->data->cx->invalidateCache(Key(), range);
	}
}
CrustaceanOperation* crustacean_storage_transfer_find_checkpoints(CrustaceanShardTransfer* self) {
	return awaited(guarded([&]() -> Future<Void> {
		const MoveInShardMetaData meta = self->meta();
		return store(self->records,
		             getCheckpointMetaData(
		                 self->data->cx, meta.ranges, meta.createVersion, DataMoveRocksCF, meta.dataMoveId));
	}));
}
CrustaceanOperation* crustacean_storage_transfer_fetch_checkpoints(CrustaceanShardTransfer* self) {
	return awaited(guarded([&] { return self->fetchCheckpoints(); }));
}
void crustacean_storage_transfer_report_fetch_failure(CrustaceanShardTransfer* self,
                                                      CrustaceanOutcome fault,
                                                      uint32_t attempt) {
	TraceEvent(SevWarn, "FetchShardCheckpointsError", self->data->thisServerID)
	    .errorUnsuppressed(toError(fault))
	    .detail("Attempt", attempt)
	    .detail("MoveInShard", self->toString());
}
double crustacean_storage_transfer_retry_delay(CrustaceanShardTransfer*) {
	return CLIENT_KNOBS->WRONG_SHARD_SERVER_DELAY;
}
void crustacean_storage_transfer_report_falling_back(CrustaceanShardTransfer* self, int64_t version) {
	TraceEvent(SevInfo, "FallBackToAddingShardBegin", self->data->thisServerID)
	    .detail("Version", version)
	    .detail("MoveInShard", self->toString());
}
CrustaceanOutcome crustacean_storage_transfer_fetch_instead(CrustaceanShardTransfer* self,
                                                            CrustaceanSpan range,
                                                            int64_t version) {
	return attempted([&] {
		changeServerKeysWithPhysicalShards(self->data,
		                                   KeyRangeRef(toRef(range.begin), toRef(range.end)),
		                                   self->meta().dataMoveId,
		                                   true,
		                                   version,
		                                   CSK_FALL_BACK,
		                                   EnablePhysicalShardMove::False);
	});
}
void crustacean_storage_transfer_report_changed(CrustaceanShardTransfer* self, CrustaceanShard held) {
	const ShardInfo current(held);
	TraceEvent(SevWarn, "ShardAlreadyChanged", self->data->thisServerID)
	    .detail("ShardRange", current.keys)
	    .detail("ShardState", current.debugDescribeState());
}
void crustacean_storage_transfer_report_checkpoints(CrustaceanShardTransfer* self, double elapsed) {
	const int64_t bytes = getTotalFetchedBytes(self->fetched);
	TraceEvent(SevInfo, "FetchCheckpointsStats", self->data->thisServerID)
	    .detail("MoveInShard", self->toString())
	    .detail("Checkpoint", describe(self->fetched))
	    .detail("Duration", elapsed)
	    .detail("TotalBytes", bytes)
	    .detail("Rate", double(bytes) / elapsed);
}
void crustacean_storage_transfer_take_checkpoints(CrustaceanShardTransfer* self,
                                                  CrustaceanCollector<CheckpointMetaData*> found) {
	for (const auto& checkpoint : std::exchange(self->fetched, {})) {
		found(new CheckpointMetaData(checkpoint));
	}
}
void crustacean_storage_transfer_report_fetched(CrustaceanShardTransfer* self) {
	TraceEvent(SevInfo, "FetchShardCheckpointsEnd", self->data->thisServerID)
	    .detail("MoveInShard", self->toString());
}
void crustacean_storage_transfer_report_ingestion(CrustaceanShardTransfer* self) {
	TraceEvent(SevInfo, "FetchShardIngestCheckpointBegin", self->data->thisServerID)
	    .detail("Checkpoints", describe(self->meta().checkpoints));
}
CrustaceanOperation* crustacean_storage_transfer_restore(CrustaceanShardTransfer* self) {
	return awaited(guarded([&] {
		const MoveInShardMetaData meta = self->meta();
		return self->data->storage.restore(meta.destShardIdString(), meta.ranges, meta.checkpoints);
	}));
}
void crustacean_storage_transfer_report_ingest_failure(CrustaceanShardTransfer* self, CrustaceanOutcome fault) {
	TraceEvent(SevWarn, "FetchShardIngestedCheckpointError", self->data->thisServerID)
	    .errorUnsuppressed(toError(fault))
	    .detail("MoveInShard", self->toString())
	    .detail("Checkpoints", describe(self->meta().checkpoints));
}
void crustacean_storage_transfer_report_restored(CrustaceanShardTransfer* self) {
	TraceEvent(SevInfo, "FetchShardIngestedCheckpoint", self->data->thisServerID)
	    .detail("MoveInShard", self->toString())
	    .detail("Checkpoints", describe(self->meta().checkpoints));
}
CrustaceanOutcome crustacean_storage_transfer_adopt_data(CrustaceanShardTransfer* self) {
	return attempted([&] { self->adoptData(); });
}
void crustacean_storage_transfer_report_ingested(CrustaceanShardTransfer* self, double elapsed) {
	const int64_t bytes = getTotalFetchedBytes(self->meta().checkpoints);
	TraceEvent(SevInfo, "FetchShardIngestCheckpointEnd", self->data->thisServerID)
	    .detail("Checkpoints", describe(self->meta().checkpoints))
	    .detail("Bytes", bytes)
	    .detail("Duration", elapsed)
	    .detail("Rate", double(bytes) / elapsed);
}
void crustacean_storage_transfer_report_updating(CrustaceanShardTransfer* self) {
	TraceEvent(SevInfo, "FetchShardApplyUpdatesBegin", self->data->thisServerID)
	    .detail("MoveInShard", self->toString());
}
CrustaceanOperation* crustacean_storage_transfer_turn_in_update(CrustaceanShardTransfer* self) {
	Promise<FetchInjectionInfo*> turn;
	self->data->readyFetchKeys.push_back(turn);
	return awaited(map(turn.getFuture(), [self](FetchInjectionInfo* batch) {
		self->batch = batch;
		return Void();
	}));
}
CrustaceanOutcome crustacean_storage_transfer_open_version(CrustaceanShardTransfer* self, int64_t* version) {
	return attempted([&] {
		*version = self->data->version.get() + 1;
		self->data->mutableData().createNewVersion(*version);
		ASSERT(*version == self->data->data().getLatestVersion());
	});
}
size_t crustacean_storage_transfer_batch_limit() {
	return SERVER_KNOBS->FETCH_SHARD_UPDATES_BYTE_LIMIT;
}
void crustacean_storage_transfer_report_batch(CrustaceanShardTransfer* self,
                                              int64_t version,
                                              int64_t first,
                                              int64_t last,
                                              size_t count) {
	const MoveInShardMetaData meta = self->meta();
	TraceEvent(moveSeverity(), "FetchShardApplyingUpdates", self->data->thisServerID)
	    .detail("MoveInShard", meta.toString())
	    .detail("MinVerion", first)
	    .detail("MaxVerion", last)
	    .detail("TargetVersion", version)
	    .detail("HighWatermark", meta.highWatermark)
	    .detail("Size", count);
}
void crustacean_storage_transfer_inject(CrustaceanShardTransfer* self,
                                        int64_t version,
                                        const CrustaceanUpdate* contents) {
	CrustaceanUpdate update = *contents;
	TraceEvent(SevDebug, "MoveInUpdatesInject", self->id)
	    .detail("Version", update.version)
	    .detail("Size", update.mutations.size());
	update.version = version;
	self->batch->arena.dependsOn(update.arena());
	if (MUTATION_TRACKING_ENABLED) {
		for (auto& mutation : update.mutations) {
			DEBUG_MUTATION("fetchShardMutationInject", update.version, mutation, self->data->thisServerID);
		}
	}
	self->batch->changes.push_back(update);
}
CrustaceanOutcome crustacean_storage_transfer_log_readable(CrustaceanShardTransfer* self, CrustaceanShard shard) {
	return attempted([&] {
		const StorageServerShard readable = ShardInfo(shard).toStorageServerShard();
		TraceEvent(moveSeverity(), "PersistShardReadWriteStatus").detail("Range", readable.range);
		updateStorageShard(self->data, readable);
		setAvailableStatus(self->data, readable.range, true);
	});
}
void crustacean_storage_transfer_report_progress(CrustaceanShardTransfer* self) {
	TraceEvent(moveSeverity(), "MultipleApplyUpdates").detail("MoveInShard", self->toString());
}
CrustaceanOperation* crustacean_storage_transfer_reached(CrustaceanShardTransfer* self, int64_t version) {
	return awaited(self->data->version.whenAtLeast(version));
}
void crustacean_storage_transfer_report_updated(CrustaceanShardTransfer* self, double elapsed) {
	const MoveInShardMetaData meta = self->meta();
	const int64_t bytes = getTotalFetchedBytes(meta.checkpoints);
	const double total = now() - meta.startTime;
	TraceEvent(moveSeverity(), "FetchShardApplyUpdatesSuccess", self->data->thisServerID)
	    .detail("MoveInShard", meta.toString());
	TraceEvent(moveSeverity(), "FetchShardApplyUpdatesStats", self->data->thisServerID)
	    .detail("MoveInShard", meta.toString())
	    .detail("Duration", elapsed)
	    .detail("TotalBytes", bytes)
	    .detail("Rate", double(bytes) / elapsed);
	TraceEvent(SevInfo, "FetchShardStats", self->data->thisServerID)
	    .detail("MoveInShard", meta.toString())
	    .detail("Duration", total)
	    .detail("TotalBytes", bytes)
	    .detail("Rate", double(bytes) / total);
}
void crustacean_storage_transfer_report_replaced(CrustaceanShardTransfer* self, CrustaceanShard held) {
	TraceEvent(SevWarn, "MoveInShardChanged", self->data->thisServerID)
	    .detail("CurrentShard", ShardInfo(held).debugDescribeState())
	    .detail("MoveInShard", self->toString());
}
CrustaceanOutcome crustacean_storage_transfer_finish_opening(CrustaceanShardTransfer* self) {
	return attempted([&] { validate(self->data); });
}
void crustacean_storage_transfer_report_update_failure(CrustaceanShardTransfer* self, CrustaceanOutcome fault) {
	TraceEvent(SevWarn, "FetchShardApplyUpdatesError", self->data->thisServerID)
	    .errorUnsuppressed(toError(fault))
	    .detail("MoveInShard", self->toString());
}
}
