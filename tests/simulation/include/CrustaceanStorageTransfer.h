#pragma once
#include "CrustaceanFlow.h"

class CrustaceanShardRemains : NonCopyable {
public:
	CrustaceanShardRemains(StorageServer* data, Version version, MoveInShard* shard)
	  : data(data), version(version), shard(shard) {}

	bool isOccupied() const {
		for (const auto& range : shard->failed() ? shard->ranges() : std::vector<KeyRange>()) {
			for (auto it : data->shards.intersectingRanges(range)) {
				if (it.value()->moveInShard && it.value()->moveInShard->id() == shard->id()) {
					return true;
				}
			}
		}
		return false;
	}

	StorageServer* const data;
	const Version version;
	MoveInShard* const shard;
	Version cleared = invalidVersion;
};

extern "C" {
void crustacean_storage_remains_drop(CrustaceanShardRemains* self) {
	delete self;
}
void crustacean_storage_remains_report(CrustaceanShardRemains* self) {
	TraceEvent(self->shard->logSev, "CleanUpMoveInShardBegin", self->data->thisServerID)
	    .detail("MoveInShard", self->shard->meta->toString())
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
	platform::eraseDirectoryRecursive(fetchedCheckpointDir(data->folder, self->shard->id()));
	self->cleared = data->data().getLatestVersion();
	const KeyRange updates = persistUpdatesKeyRange(self->shard->id());
	data->addMutationToMutationLog(data->addVersionToMutationLog(self->cleared),
	                               MutationRef(MutationRef::ClearRange, updates.begin, updates.end));
	return self->cleared;
}
uint32_t crustacean_storage_remains_occupancy(CrustaceanShardRemains* self) {
	return !self->isOccupied();
}
void crustacean_storage_remains_clear_record(CrustaceanShardRemains* self) {
	const Key record = persistMoveInShardKey(self->shard->id());
	self->data->addMutationToMutationLog(self->data->addVersionToMutationLog(self->cleared),
	                                     MutationRef(MutationRef::ClearRange, record, keyAfter(record)));
}
void crustacean_storage_remains_forget(CrustaceanShardRemains* self) {
	self->data->moveInShards.erase(self->shard->id());
}
uint64_t crustacean_storage_remains_run(CrustaceanShardRemains*, CrustaceanCompletion);
}

static Future<Void> cleanUpMoveInShard(StorageServer* data, Version version, MoveInShard* shard) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_remains_run(new CrustaceanShardRemains(data, version, shard), completion);
	});
}

class CrustaceanShardTransfer : NonCopyable {
public:
	CrustaceanShardTransfer(StorageServer* data, MoveInShard* shard)
	  : data(data), shard(shard), updates(shard->updates), dir(fetchedCheckpointDir(data->folder, shard->id())) {}

	Future<Void> fetchCheckpoints() {
		for (const auto& [range, record] : g_network->isSimulated() ? records : decltype(records)()) {
			TraceEvent(shard->logSev, "FetchShardCheckpointMetaData", data->thisServerID)
			    .detail("MoveInShardID", shard->id())
			    .detail("Range", range)
			    .detail("CheckpointMetaData", record.toString());
		}
		platform::eraseDirectoryRecursive(dir);
		ASSERT(platform::createDirectory(dir));
		TraceEvent(SevInfo, "FetchShardFetchCheckpointsBegin", data->thisServerID)
		    .detail("MoveInShardID", shard->id());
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

	Version fallBack() {
		auto log = data->addVersionToMutationLog(data->data().getLatestVersion());
		TraceEvent(SevInfo, "FallBackToAddingShardBegin", data->thisServerID)
		    .detail("Version", log.version)
		    .detail("MoveInShard", shard->meta->toString());
		shard->cancel();
		for (const auto& range : shard->meta->ranges) {
			const Reference<ShardInfo>& current = data->shards[range.begin];
			if (current->moveInShard && current->moveInShard->id() == shard->id()) {
				ASSERT(range == current->keys);
				changeServerKeysWithPhysicalShards(data,
				                                   range,
				                                   shard->dataMoveId(),
				                                   true,
				                                   log.version - 1,
				                                   CSK_FALL_BACK,
				                                   EnablePhysicalShardMove::False);
			} else {
				TraceEvent(SevWarn, "ShardAlreadyChanged", data->thisServerID)
				    .detail("ShardRange", current->keys)
				    .detail("ShardState", current->debugDescribeState());
			}
		}
		return log.version;
	}

	void adoptSample(CheckpointMetaData const& checkpoint, KeyValue const& row) {
		const int64_t size = BinaryReader::fromStringRef<int64_t>(row.value, Unversioned());
		const KeyRef key = row.key.removePrefix(persistByteSampleKeys.begin);
		if (checkpoint.containsKey(key)) {
			TraceEvent(shard->logSev, "StorageRestoreCheckpointKeySample", data->thisServerID)
			    .detail("Checkpoint", checkpoint.checkpointID.toString())
			    .detail("SampleKey", key)
			    .detail("Size", size);
			sampleBytes(data, key, size);
			data->metrics.notifyBytes(key, size);
			data->addMutationToMutationLogOrStorage(invalidVersion,
			                                        MutationRef(MutationRef::SetValue, row.key, row.value));
		} else {
			TraceEvent(shard->logSev, "StorageRestoreCheckpointKeySampleNotInRange", data->thisServerID)
			    .detail("Checkpoint", checkpoint.toString())
			    .detail("SampleKey", key)
			    .detail("Size", size);
		}
	}
	void adoptData() {
		for (const auto& range : shard->ranges()) {
			data->storage.persistRangeMapping(range, true);
		}
		for (const auto& checkpoint : shard->checkpoints()) {
			if (checkpoint.bytesSampleFile.present()) {
				std::unique_ptr<ICheckpointByteSampleReader> reader = newCheckpointByteSampleReader(checkpoint);
				while (reader->hasNext()) {
					adoptSample(checkpoint, reader->next());
				}
			}
		}
	}

	bool inject(Version version) {
		Version highWatermark = shard->getHighWatermark();
		std::vector<Standalone<VerUpdateRef>> next = updates->next(SERVER_KNOBS->FETCH_SHARD_UPDATES_BYTE_LIMIT);
		if (!next.empty()) {
			TraceEvent(shard->logSev, "FetchShardApplyingUpdates", data->thisServerID)
			    .detail("MoveInShard", shard->toString())
			    .detail("MinVerion", next.front().version)
			    .detail("MaxVerion", next.back().version)
			    .detail("TargetVersion", version)
			    .detail("HighWatermark", highWatermark)
			    .detail("Size", next.size());
		}
		for (auto& update : next) {
			ASSERT(update.version <= version);
			ASSERT(update.version > highWatermark);
			TraceEvent(SevDebug, "MoveInUpdatesInject", shard->id())
			    .detail("Version", update.version)
			    .detail("Size", update.mutations.size());
			highWatermark = update.version;
			update.version = version;
			batch->arena.dependsOn(update.arena());
			if (MUTATION_TRACKING_ENABLED) {
				for (auto& m : update.mutations) {
					DEBUG_MUTATION("fetchShardMutationInject", update.version, m, data->thisServerID);
				}
			}
			batch->changes.push_back(update);
		}
		shard->setHighWatermark(highWatermark);
		data->addVersionToMutationLog(data->data().getLatestVersion());
		return updates->hasNext();
	}

	void persist(StorageServer::LogEntry log, MoveInShardMetaData const& meta) {
		data->addMutationToMutationLog(
		    log, MutationRef(MutationRef::SetValue, persistMoveInShardKey(shard->id()), moveInShardValue(meta)));
	}
	Version persistReadiness() {
		auto log = data->addVersionToMutationLog(data->data().getLatestVersion());
		shard->setPhase(MoveInPhase::ReadWritePending);
		MoveInShardMetaData complete(*shard->meta);
		complete.setPhase(MoveInPhase::Complete);
		persist(log, complete);
		std::vector<KeyRange> ranges = shard->ranges();
		std::sort(ranges.begin(), ranges.end(), KeyRangeRef::ArbitraryOrder());
		for (const auto& range : ranges) {
			TraceEvent(shard->logSev, "PersistShardReadWriteStatus").detail("Range", range);
			ASSERT(data->shards[range.begin]->keys == range);
			StorageServerShard readable = data->shards[range.begin]->toStorageServerShard();
			ASSERT(readable.range == range);
			ASSERT(readable.getShardState() == StorageServerShard::ReadWritePending);
			readable.setShardState(StorageServerShard::ReadWrite);
			updateStorageShard(data, readable);
			setAvailableStatus(data, range, true);
		}
		return log.version;
	}
	void makeReadable() {
		for (const auto& range : shard->ranges()) {
			const Reference<ShardInfo>& current = data->shards[range.begin];
			if (!current->moveInShard || current->moveInShard->id() != shard->id()) {
				TraceEvent(SevWarn, "MoveInShardChanged", data->thisServerID)
				    .detail("CurrentShard", current->debugDescribeState())
				    .detail("MoveInShard", shard->toString());
				throw operation_cancelled();
			}
			StorageServerShard readable = current->toStorageServerShard();
			ASSERT(readable.range == range);
			readable.setShardState(StorageServerShard::ReadWrite);
			data->addShard(ShardInfo::newShard(data, readable));
			data->newestAvailableVersion.insert(range, latestVersion);
			coalescePhysicalShards(data, range);
		}
		validate(data);
		shard->readWrite.send(Void());
	}

	StorageServer* const data;
	MoveInShard* const shard;
	const std::shared_ptr<MoveInUpdates> updates;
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
uint32_t crustacean_storage_transfer_phase(CrustaceanShardTransfer* self) {
	return uint32_t(self->shard->getPhase());
}
void crustacean_storage_transfer_enter(CrustaceanShardTransfer* self, uint32_t phase) {
	self->shard->setPhase(MoveInPhase(phase));
}
void crustacean_storage_transfer_persist(CrustaceanShardTransfer* self) {
	updateMoveInShardMetaData(self->data, self->shard);
}
CrustaceanOperation* crustacean_storage_transfer_made_durable(CrustaceanShardTransfer* self, int64_t version) {
	return awaited(self->data->durableVersion.whenAtLeast(version));
}
void crustacean_storage_transfer_report_begin(CrustaceanShardTransfer* self) {
	TraceEvent(SevInfo, "FetchShardBegin", self->data->thisServerID).detail("MoveInShard", self->shard->toString());
}
CrustaceanOperation* crustacean_storage_transfer_ready(CrustaceanShardTransfer* self) {
	return awaited(self->data->coreStarted.getFuture() &&
	               self->data->durableVersion.whenAtLeast(self->shard->meta->createVersion + 1));
}
CrustaceanOperation* crustacean_storage_transfer_take_slot(CrustaceanShardTransfer* self) {
	return awaited(self->data->fetchKeysParallelismLock.take(TaskPriority::DefaultYield));
}
void crustacean_storage_transfer_hold_slot(CrustaceanShardTransfer* self) {
	self->slot = FlowLock::Releaser(self->data->fetchKeysParallelismLock);
}
void crustacean_storage_transfer_report_phase(CrustaceanShardTransfer* self) {
	TraceEvent(self->shard->logSev, "FetchShardLoop", self->data->thisServerID)
	    .detail("MoveInShard", self->shard->toString());
}
void crustacean_storage_transfer_report_failure(CrustaceanShardTransfer* self, CrustaceanOutcome fault) {
	TraceEvent(SevWarn, "FetchShardError", self->data->thisServerID)
	    .errorUnsuppressed(toError(fault))
	    .detail("MoveInShardID", self->shard->id())
	    .detail("MoveInShard", self->shard->toString());
}
void crustacean_storage_transfer_clean_up(CrustaceanShardTransfer* self) {
	StorageServer* data = self->data;
	data->actors.add(cleanUpMoveInShard(data, data->data().getLatestVersion(), self->shard));
}
CrustaceanOutcome crustacean_storage_transfer_finish(CrustaceanShardTransfer* self) {
	return attempted([&] {
		validate(self->data);
		TraceEvent(SevInfo, "FetchShardEnd", self->data->thisServerID).detail("MoveInShard", self->shard->toString());
	});
}
void crustacean_storage_transfer_report_search(CrustaceanShardTransfer* self) {
	TraceEvent(SevInfo, "FetchShardCheckpointMetaDataBegin", self->data->thisServerID)
	    .detail("MoveInShard", self->shard->toString());
}
void crustacean_storage_transfer_forget_locations(CrustaceanShardTransfer* self) {
	self->records.clear();
	for (const auto& range : self->shard->ranges()) {
		self->data->cx->invalidateCache(Key(), range);
	}
}
CrustaceanOperation* crustacean_storage_transfer_find_checkpoints(CrustaceanShardTransfer* self) {
	return awaited(guarded([&]() -> Future<Void> {
		return store(self->records,
		             getCheckpointMetaData(self->data->cx,
		                                   self->shard->ranges(),
		                                   self->shard->meta->createVersion,
		                                   DataMoveRocksCF,
		                                   self->shard->dataMoveId()));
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
	    .detail("MoveInShard", self->shard->toString());
}
double crustacean_storage_transfer_retry_delay(CrustaceanShardTransfer*) {
	return CLIENT_KNOBS->WRONG_SHARD_SERVER_DELAY;
}
CrustaceanOutcome crustacean_storage_transfer_fall_back(CrustaceanShardTransfer* self, int64_t* version) {
	return attempted([&] { *version = self->fallBack(); });
}
void crustacean_storage_transfer_adopt_checkpoints(CrustaceanShardTransfer* self, double elapsed) {
	const int64_t bytes = getTotalFetchedBytes(self->fetched);
	TraceEvent(SevInfo, "FetchCheckpointsStats", self->data->thisServerID)
	    .detail("MoveInShard", self->shard->toString())
	    .detail("Checkpoint", describe(self->fetched))
	    .detail("Duration", elapsed)
	    .detail("TotalBytes", bytes)
	    .detail("Rate", double(bytes) / elapsed);
	self->shard->meta->checkpoints = std::move(self->fetched);
}
void crustacean_storage_transfer_report_fetched(CrustaceanShardTransfer* self) {
	TraceEvent(SevInfo, "FetchShardCheckpointsEnd", self->data->thisServerID)
	    .detail("MoveInShard", self->shard->toString());
}
void crustacean_storage_transfer_report_ingestion(CrustaceanShardTransfer* self) {
	TraceEvent(SevInfo, "FetchShardIngestCheckpointBegin", self->data->thisServerID)
	    .detail("Checkpoints", describe(self->shard->checkpoints()));
}
CrustaceanOperation* crustacean_storage_transfer_restore(CrustaceanShardTransfer* self) {
	return awaited(guarded([&] {
		return self->data->storage.restore(
		    self->shard->destShardIdString(), self->shard->ranges(), self->shard->checkpoints());
	}));
}
void crustacean_storage_transfer_report_ingest_failure(CrustaceanShardTransfer* self, CrustaceanOutcome fault) {
	TraceEvent(SevWarn, "FetchShardIngestedCheckpointError", self->data->thisServerID)
	    .errorUnsuppressed(toError(fault))
	    .detail("MoveInShard", self->shard->toString())
	    .detail("Checkpoints", describe(self->shard->checkpoints()));
}
void crustacean_storage_transfer_report_restored(CrustaceanShardTransfer* self) {
	TraceEvent(SevInfo, "FetchShardIngestedCheckpoint", self->data->thisServerID)
	    .detail("MoveInShard", self->shard->toString())
	    .detail("Checkpoints", describe(self->shard->checkpoints()));
}
CrustaceanOutcome crustacean_storage_transfer_adopt_data(CrustaceanShardTransfer* self) {
	return attempted([&] { self->adoptData(); });
}
void crustacean_storage_transfer_announce_data(CrustaceanShardTransfer* self, double elapsed) {
	self->shard->fetchComplete.send(Void());
	const int64_t bytes = getTotalFetchedBytes(self->shard->checkpoints());
	TraceEvent(SevInfo, "FetchShardIngestCheckpointEnd", self->data->thisServerID)
	    .detail("Checkpoints", describe(self->shard->checkpoints()))
	    .detail("Bytes", bytes)
	    .detail("Duration", elapsed)
	    .detail("Rate", double(bytes) / elapsed);
}
void crustacean_storage_transfer_report_updating(CrustaceanShardTransfer* self) {
	TraceEvent(SevInfo, "FetchShardApplyUpdatesBegin", self->data->thisServerID)
	    .detail("MoveInShard", self->shard->toString());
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
CrustaceanOutcome crustacean_storage_transfer_inject(CrustaceanShardTransfer* self,
                                                     int64_t version,
                                                     uint32_t* hasMore) {
	return attempted([&] { *hasMore = self->inject(version); });
}
CrustaceanOutcome crustacean_storage_transfer_persist_readiness(CrustaceanShardTransfer* self, int64_t* version) {
	return attempted([&] { *version = self->persistReadiness(); });
}
void crustacean_storage_transfer_persist_progress(CrustaceanShardTransfer* self) {
	StorageServer* data = self->data;
	self->persist(data->addVersionToMutationLog(data->data().getLatestVersion()), *self->shard->meta);
	TraceEvent(self->shard->logSev, "MultipleApplyUpdates").detail("MoveInShard", self->shard->toString());
}
CrustaceanOperation* crustacean_storage_transfer_reached(CrustaceanShardTransfer* self, int64_t version) {
	return awaited(self->data->version.whenAtLeast(version));
}
void crustacean_storage_transfer_report_updated(CrustaceanShardTransfer* self, double elapsed) {
	const MoveInShard* shard = self->shard;
	const int64_t bytes = getTotalFetchedBytes(shard->checkpoints());
	const double total = now() - shard->meta->startTime;
	TraceEvent(shard->logSev, "FetchShardApplyUpdatesSuccess", self->data->thisServerID)
	    .detail("MoveInShard", shard->toString());
	TraceEvent(shard->logSev, "FetchShardApplyUpdatesStats", self->data->thisServerID)
	    .detail("MoveInShard", shard->toString())
	    .detail("Duration", elapsed)
	    .detail("TotalBytes", bytes)
	    .detail("Rate", double(bytes) / elapsed);
	TraceEvent(SevInfo, "FetchShardStats", self->data->thisServerID)
	    .detail("MoveInShard", shard->toString())
	    .detail("Duration", total)
	    .detail("TotalBytes", bytes)
	    .detail("Rate", double(bytes) / total);
}
CrustaceanOutcome crustacean_storage_transfer_make_readable(CrustaceanShardTransfer* self) {
	return attempted([&] { self->makeReadable(); });
}
void crustacean_storage_transfer_report_update_failure(CrustaceanShardTransfer* self, CrustaceanOutcome fault) {
	TraceEvent(SevWarn, "FetchShardApplyUpdatesError", self->data->thisServerID)
	    .errorUnsuppressed(toError(fault))
	    .detail("MoveInShard", self->shard->toString());
}
uint64_t crustacean_storage_transfer_run(CrustaceanShardTransfer*, const uint64_t server[2], CrustaceanCompletion);
}

Future<Void> fetchShard(StorageServer* data, MoveInShard* shard) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_transfer_run(new CrustaceanShardTransfer(data, shard), server, completion);
	});
}
