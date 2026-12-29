#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanStorageReads.h"

static KeyRangeRef rangeOf(CrustaceanSpan span) {
	return KeyRangeRef(toRef(span.begin), toRef(span.end));
}

class CrustaceanSampleStore : NonCopyable {
public:
	CrustaceanSampleStore(StorageServer* data,
	                      IKeyValueStore* storage,
	                      Promise<Void> outlined,
	                      Future<Void> admitted)
	  : data(data), storage(storage), outlined(outlined), admitted(admitted) {}

	StorageServer* const data;
	IKeyValueStore* const storage;
	const Promise<Void> outlined;
	const Future<Void> admitted;
};

struct CrustaceanSampleTuning {
	int64_t pageBytes;
	uint64_t pieces;
	double pagePause;
	double startPause;
};

extern "C" {
void crustacean_storage_sample_drop(CrustaceanSampleStore* self) {
	delete self;
}
CrustaceanSampleTuning crustacean_storage_sample_tuning(CrustaceanSampleStore*) {
	return { SERVER_KNOBS->STORAGE_LIMIT_BYTES,
		     uint64_t(SERVER_KNOBS->BYTE_SAMPLE_LOAD_PARALLELISM),
		     SERVER_KNOBS->BYTE_SAMPLE_LOAD_DELAY,
		     SERVER_KNOBS->BYTE_SAMPLE_START_DELAY };
}
CrustaceanOperation* crustacean_storage_sample_read(CrustaceanSampleStore* self, CrustaceanSpan range) {
	return awaited(self->storage->readRange(rangeOf(range),
	                                        SERVER_KNOBS->STORAGE_LIMIT_BYTES,
	                                        SERVER_KNOBS->STORAGE_LIMIT_BYTES,
	                                        ReadOptions(ReadType::NORMAL, CacheResult::False)));
}
int64_t crustacean_storage_sample_page_bytes(const RangeResult* page) {
	return int64_t(page->expectedSize());
}
void crustacean_storage_sample_count(CrustaceanSampleStore* self, const RangeResult* page) {
	self->data->bytesRestored += page->logicalSize();
	self->data->counters.kvScanBytes += page->logicalSize();
}
uint32_t crustacean_storage_sample_is_settled(CrustaceanSampleStore* self, CrustaceanKey key) {
	return self->data->byteSampleClears.rangeContaining(toRef(key)).value();
}
void crustacean_storage_sample_restore(CrustaceanSampleStore* self, CrustaceanKey key, int64_t amount) {
	restoreSampledBytes(self->data, toRef(key), amount);
}
void crustacean_storage_sample_settle(CrustaceanSampleStore* self, CrustaceanSpan range) {
	StorageServer* data = self->data;
	data->byteSampleClears.insert(rangeOf(range), true);
	data->byteSampleClearsTooLarge.set(data->byteSampleClears.size() > SERVER_KNOBS->MAX_BYTE_SAMPLE_CLEAR_MAP_SIZE);
}
void crustacean_storage_sample_report_range(CrustaceanSampleStore* self,
                                            CrustaceanSpan range,
                                            int32_t pages,
                                            int32_t rows,
                                            int32_t bytes) {
	const KeyRangeRef keys = rangeOf(range);
	TraceEvent("RecoveredByteSampleRange", self->data->thisServerID)
	    .detail("Begin", keys.begin)
	    .detail("End", keys.end)
	    .detail("Fetches", pages)
	    .detail("Keys", rows)
	    .detail("ReadBytes", bytes);
}
void crustacean_storage_sample_announce_outline(CrustaceanSampleStore* self) {
	self->outlined.send(Void());
}
CrustaceanOperation* crustacean_storage_sample_admitted(CrustaceanSampleStore* self) {
	return awaited(self->admitted);
}
void crustacean_storage_sample_report_pieces(CrustaceanSampleStore* self, size_t pieces) {
	TraceEvent("RecoveredByteSampleChunkedRead", self->data->thisServerID).detail("Ranges", pieces);
}
uint64_t crustacean_storage_sample_run(CrustaceanSampleStore*, const uint64_t server[2], CrustaceanCompletion);
}

Future<Void> restoreByteSample(StorageServer* data,
                               IKeyValueStore* storage,
                               Promise<Void> const& outlined,
                               Future<Void> const& admitted) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_sample_run(
		    new CrustaceanSampleStore(data, storage, outlined, admitted), server, completion);
	});
}

class CrustaceanSampleVigil : NonCopyable {
public:
	explicit CrustaceanSampleVigil(Future<Void> recovery) : recovery(recovery) {}

	const Future<Void> recovery;
};

extern "C" {
void crustacean_storage_sample_vigil_drop(CrustaceanSampleVigil* self) {
	delete self;
}
CrustaceanOperation* crustacean_storage_sample_vigil_recovered(CrustaceanSampleVigil* self) {
	return awaited(self->recovery);
}
double crustacean_storage_sample_vigil_patience(CrustaceanSampleVigil*) {
	return SERVER_KNOBS->LONG_BYTE_SAMPLE_RECOVERY_DELAY;
}
void crustacean_storage_sample_vigil_report_slowness(CrustaceanSampleVigil*) {
	TraceEvent(g_network->isSimulated() ? SevWarn : SevWarnAlways, "LongByteSampleRecovery");
}
uint64_t crustacean_storage_sample_vigil_run(CrustaceanSampleVigil*, const uint64_t server[2], CrustaceanCompletion);
}

static Future<Void> watchSampleRecovery(StorageServer* data) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_sample_vigil_run(
		    new CrustaceanSampleVigil(data->byteSampleRecovery), server, completion);
	});
}

enum class CrustaceanArchiveTable : uint32_t {
	PendingCheckpoints,
	Checkpoints,
	Available,
	Assigned,
	Feeds,
	Tenants,
	Shards,
	Moves
};
enum class CrustaceanArchiveShare : uint32_t { None, Arriving, Partial, Whole };

struct CrustaceanArchiveIdentity {
	int64_t version;
	uint32_t hasPhysicalShards;
};

class CrustaceanStorageArchive : NonCopyable {
public:
	CrustaceanStorageArchive(StorageServer* data, IKeyValueStore* storage)
	  : data(data), storage(storage), format(storage->readValue(persistFormat.key)), id(storage->readValue(persistID)),
	    tssPair(storage->readValue(persistTssPairID)), ssPair(storage->readValue(persistSSPairID)),
	    quarantine(storage->readValue(persistTssQuarantine)), stored(storage->readValue(persistVersion)),
	    logProtocol(storage->readValue(persistLogProtocol)),
	    primaryLocality(storage->readValue(persistPrimaryLocality)),
	    assigned(storage->readRange(persistShardAssignedKeys)),
	    available(storage->readRange(persistShardAvailableKeys)), feeds(storage->readRange(persistChangeFeedKeys)),
	    pendingCheckpoints(storage->readRange(persistPendingCheckpointKeys)),
	    checkpoints(storage->readRange(persistCheckpointKeys)), moves(storage->readRange(persistMoveInShardsKeyRange())),
	    tenants(storage->readRange(persistTenantMapKeys)), shards(storage->readRange(persistStorageServerShardKeys)) {}

	RangeResult const& rows(CrustaceanArchiveTable table) const {
		switch (table) {
		case CrustaceanArchiveTable::PendingCheckpoints:
			return pendingCheckpoints.get();
		case CrustaceanArchiveTable::Checkpoints:
			return checkpoints.get();
		case CrustaceanArchiveTable::Available:
			return available.get();
		case CrustaceanArchiveTable::Assigned:
			return assigned.get();
		case CrustaceanArchiveTable::Feeds:
			return feeds.get();
		case CrustaceanArchiveTable::Tenants:
			return tenants.get();
		case CrustaceanArchiveTable::Shards:
			return shards.get();
		case CrustaceanArchiveTable::Moves:
			return moves.get();
		}
		UNREACHABLE();
	}

	void restorePendingCheckpoint(KeyValueRef row) {
		const CheckpointMetaData metaData = decodeCheckpointValue(row.value);
		data->pendingCheckpoints[metaData.version].push_back(metaData);
	}
	void restoreCheckpoint(KeyValueRef row) {
		const CheckpointMetaData metaData = decodeCheckpointValue(row.value);
		data->checkpoints[metaData.checkpointID] = metaData;
		if (metaData.getState() == CheckpointMetaData::Deleting) {
			data->actors.add(deleteCheckpointQ(data, version, metaData));
		}
	}
	void restoreFeed(KeyValueRef row) {
		const Key feed = row.key.removePrefix(persistChangeFeedKeys.begin);
		auto [range, popVersion, stopVersion, metadataVersion] = decodeChangeFeedSSValue(row.value);
		TraceEvent(SevDebug, "RestoringChangeFeed", data->thisServerID)
		    .detail("FeedID", feed)
		    .detail("Range", range)
		    .detail("StopVersion", stopVersion)
		    .detail("PopVer", popVersion)
		    .detail("MetadataVersion", metadataVersion);
		Reference<ChangeFeedInfo> info(new ChangeFeedInfo());
		info->range = range;
		info->id = feed;
		info->durableVersion = version;
		info->storageVersion = version;
		info->emptyVersion = popVersion - 1;
		info->stopVersion = stopVersion;
		info->metadataVersion = metadataVersion;
		data->uidChangeFeed[feed] = info;
		auto ranges = data->keyChangeFeed.modify(range);
		for (auto it = ranges.begin(); it != ranges.end(); ++it) {
			it->value().push_back(info);
		}
	}
	void restoreTenant(KeyValueRef row) {
		const int64_t tenant = TenantAPI::prefixToId(row.key.substr(persistTenantMapKeys.begin.size()));
		data->tenantMap.insert(tenant, ObjectReader::fromStringRef<TenantSSInfo>(row.value, IncludeVersion()));
		TraceEvent("RestoringTenant", data->thisServerID).detail("Key", row.key).detail("Tenant", tenant);
	}
	void restoreMove(KeyValueRef row) {
		const MoveInShardMetaData meta = decodeMoveInShardValue(row.value);
		TraceEvent(SevInfo, "RestoreMoveInShard", data->thisServerID).detail("MoveInShard", meta.toString());
		std::vector<CrustaceanSpan> ranges;
		for (const auto& range : meta.ranges) {
			ranges.push_back(toEstateSpan(range));
		}
		std::vector<CheckpointMetaData*> checkpoints;
		for (const auto& checkpoint : meta.checkpoints) {
			checkpoints.push_back(new CheckpointMetaData(checkpoint));
		}
		demand(crustacean_moves_restore(data,
		                                { toCrustacean(meta.id),
		                                  toCrustacean(meta.dataMoveId),
		                                  { ranges.data(), ranges.size() },
		                                  meta.createVersion,
		                                  meta.highWatermark,
		                                  uint32_t(meta.getPhase()),
		                                  { checkpoints.data(), checkpoints.size() },
		                                  meta.startTime }));
	}
	void restore(CrustaceanArchiveTable table, KeyValueRef row) {
		switch (table) {
		case CrustaceanArchiveTable::PendingCheckpoints:
			return restorePendingCheckpoint(row);
		case CrustaceanArchiveTable::Checkpoints:
			return restoreCheckpoint(row);
		case CrustaceanArchiveTable::Feeds:
			return restoreFeed(row);
		case CrustaceanArchiveTable::Tenants:
			return restoreTenant(row);
		case CrustaceanArchiveTable::Moves:
			return restoreMove(row);
		case CrustaceanArchiveTable::Available:
		case CrustaceanArchiveTable::Assigned:
		case CrustaceanArchiveTable::Shards:
			UNREACHABLE();
		}
	}

	template <class Fact>
	void adopt(Optional<Value> const& found, Fact& target) {
		if (found.present()) {
			target = BinaryReader::fromStringRef<Fact>(found.get(), Unversioned());
			data->bytesRestored += found.expectedSize();
		}
	}
	void identify() {
		TraceEvent(SevVerbose, "RestoringStorageServerWithPhysicalShards", data->thisServerID).log();
		data->shardAware = format.get().get() == persistShardAwareFormat.value;
		data->bytesRestored += format.get().expectedSize();
		if (!persistFormatReadableRange.contains(format.get().get())) {
			TraceEvent(SevError, "UnsupportedDBFormat")
			    .detail("Format", format.get().get().toString())
			    .detail("Expected", persistFormat.value.toString());
			throw worker_recovery_failed();
		}
		data->thisServerID = BinaryReader::fromStringRef<UID>(id.get().get(), Unversioned());
		data->bytesRestored += id.get().expectedSize();
		if (tssPair.get().present()) {
			data->setTssPair(BinaryReader::fromStringRef<UID>(tssPair.get().get(), Unversioned()));
			data->bytesRestored += tssPair.get().expectedSize();
		}
		if (ssPair.get().present()) {
			data->setSSWithTssPair(BinaryReader::fromStringRef<UID>(ssPair.get().get(), Unversioned()));
			data->bytesRestored += ssPair.get().expectedSize();
		}
		if (quarantine.get().present()) {
			CODE_PROBE(true, "TSS restarted while quarantined", probe::decoration::rare);
			data->tssInQuarantine = true;
			data->bytesRestored += quarantine.get().expectedSize();
		}
		data->sk = serverKeysPrefixFor(data->tssPairID.present() ? data->tssPairID.get() : data->thisServerID)
		               .withPrefix(systemKeys.begin);
		adopt(logProtocol.get(), data->logProtocol);
		adopt(primaryLocality.get(), data->primaryLocality);
		version = BinaryReader::fromStringRef<Version>(stored.get().get(), Unversioned());
		debug_checkRestoredVersion(data->thisServerID, version, "StorageServer");
		data->setInitialVersion(version);
		data->bytesRestored += stored.get().expectedSize();
	}

	void traceExisting(const char* name, const char* state, KeyRangeRef range, bool holding, ShardInfo const& shard) {
		TraceEvent(SevVerbose, name, data->thisServerID)
		    .detail("Range", range)
		    .detail(state, holding)
		    .detail("IntersectingShardRange", shard.keys)
		    .detail("IntersectingShardState", shard.debugDescribeState())
		    .log();
	}
	CrustaceanArchiveShare readShare(size_t row, KeyRangeRef range) {
		shard = ObjectReader::fromStringRef<StorageServerShard>(shards.get()[row].value, IncludeVersion());
		shard.range = range;
		TraceEvent(SevVerbose, "RestoreShardsStorageShard", data->thisServerID)
		    .detail("Range", range)
		    .detail("StorageShard", shard.toString());
		const StorageServerShard::ShardState state = shard.getShardState();
		for (auto const& existing : data->shards.within(range)) {
			TraceEvent(SevVerbose, "RestoreShardsIntersectingRange", data->thisServerID)
			    .detail("StorageShard", shard.toString())
			    .detail("IntersectingShardRange", existing.keys)
			    .detail("IntersectingShardState", existing.debugDescribeState())
			    .log();
			ASSERT(existing.notAssigned());
		}
		switch (state) {
		case StorageServerShard::NotAssigned:
			return CrustaceanArchiveShare::None;
		case StorageServerShard::Adding:
			return CrustaceanArchiveShare::Arriving;
		case StorageServerShard::ReadWrite:
			return CrustaceanArchiveShare::Whole;
		default:
			return CrustaceanArchiveShare::Partial;
		}
	}
	void placePart(KeyRangeRef range, StorageServerShard part) {
		TraceEvent(SevVerbose, "RestoreShardsAddShard", data->thisServerID)
		    .detail("Shard", shard.toString())
		    .detail("Range", range);
		part.range = range;
		data->addShard(ShardInfo::newShard(data, part));
	}
	void placeShare() {
		const ShardInfo before = data->shards.at(shard.range.begin);
		const bool ends = shard.range.end == allKeys.end;
		const ShardInfo after = ends ? before : data->shards.at(shard.range.end);
		const KeyRange first = KeyRangeRef(before.range.begin, shard.range.begin);
		const KeyRange last = ends ? KeyRange() : KeyRange(KeyRangeRef(shard.range.end, after.range.end));
		const bool splits = !ends && after.range.begin != shard.range.end;
		const StorageServerShard earlier = before.toStorageServerShard();
		const StorageServerShard later = after.toStorageServerShard();
		if (!first.empty()) {
			placePart(first, earlier);
		}
		placePart(shard.range, shard);
		if (splits) {
			placePart(last, later);
		}
	}


	StorageServer* const data;
	IKeyValueStore* const storage;
	const Future<Optional<Value>> format, id, tssPair, ssPair, quarantine, stored, logProtocol, primaryLocality;
	const Future<RangeResult> assigned, available, feeds, pendingCheckpoints, checkpoints, moves, tenants, shards;
	Promise<Void> outlined, admitted;
	Version version = invalidVersion;
	StorageServerShard shard;
};

extern "C" {
void crustacean_storage_archive_drop(CrustaceanStorageArchive* self) {
	delete self;
}
void crustacean_storage_archive_open(CrustaceanStorageArchive* self) {
	StorageServer* data = self->data;
	data->byteSampleRecovery =
	    restoreByteSample(data, self->storage, self->outlined, self->admitted.getFuture());
	TraceEvent("ReadingDurableState", data->thisServerID).log();
}
CrustaceanOperation* crustacean_storage_archive_facts_read(CrustaceanStorageArchive* self) {
	return awaited(waitForAll(std::vector{ self->format,
	                                       self->id,
	                                       self->tssPair,
	                                       self->ssPair,
	                                       self->quarantine,
	                                       self->stored,
	                                       self->logProtocol,
	                                       self->primaryLocality }));
}
CrustaceanOperation* crustacean_storage_archive_tables_read(CrustaceanStorageArchive* self) {
	return awaited(waitForAll(std::vector{ self->assigned,
	                                       self->available,
	                                       self->feeds,
	                                       self->pendingCheckpoints,
	                                       self->checkpoints,
	                                       self->moves,
	                                       self->tenants,
	                                       self->shards }));
}
CrustaceanOperation* crustacean_storage_archive_sample_outlined(CrustaceanStorageArchive* self) {
	return awaited(self->outlined.getFuture());
}
uint32_t crustacean_storage_archive_begin(CrustaceanStorageArchive* self) {
	TraceEvent("RestoringDurableState", self->data->thisServerID).log();
	return self->format.get().present();
}
void crustacean_storage_archive_abandon(CrustaceanStorageArchive* self) {
	StorageServer* data = self->data;
	TraceEvent("DBNeverInitialized", data->thisServerID).log();
	TraceEvent("KVSRemoved", data->thisServerID).detail("Reason", "DBNeverInitialized");
	self->storage->dispose();
	data->thisServerID = UID();
	data->sk = Key();
}
CrustaceanOutcome crustacean_storage_archive_identify(CrustaceanStorageArchive* self, CrustaceanArchiveIdentity* identity) {
	return attempted([&] {
		self->identify();
		*identity = { self->version, self->data->shardAware };
	});
}
CrustaceanStorageRows crustacean_storage_archive_rows(CrustaceanStorageArchive* self, CrustaceanArchiveTable table) {
	RangeResult const& rows = self->rows(table);
	return { rows.begin(), size_t(rows.size()) };
}
void crustacean_storage_archive_count(CrustaceanStorageArchive* self, CrustaceanArchiveTable table) {
	self->data->bytesRestored += self->rows(table).logicalSize();
}
CrustaceanOutcome crustacean_storage_archive_restore(CrustaceanStorageArchive* self,
                                                     CrustaceanArchiveTable table,
                                                     size_t row) {
	return attempted([&] { self->restore(table, self->rows(table)[row]); });
}
void crustacean_storage_archive_merge_feeds(CrustaceanStorageArchive* self) {
	self->data->keyChangeFeed.coalesce(allKeys);
}
void crustacean_storage_archive_mark(CrustaceanStorageArchive* self, CrustaceanSpan range, int64_t newest) {
	self->data->newestAvailableVersion.insert(rangeOf(range), newest);
}
uint32_t crustacean_storage_archive_is_marked(CrustaceanStorageArchive* self, CrustaceanSpan range, int64_t newest) {
	return self->data->newestAvailableVersion.allEqual(rangeOf(range), newest);
}
CrustaceanOutcome crustacean_storage_archive_assign(CrustaceanStorageArchive* self,
                                                    CrustaceanSpan range,
                                                    uint32_t isAssigned) {
	return attempted([&] { changeServerKeys(self->data, rangeOf(range), isAssigned, self->version, CSK_RESTORE); });
}
void crustacean_storage_archive_marked(CrustaceanStorageArchive* self,
                                       int64_t newest,
                                       void* found,
                                       void (*receive)(void*, CrustaceanSpan)) {
	for (auto it : self->data->newestAvailableVersion.ranges()) {
		if (it.value() == newest) {
			receive(found, { toCrustacean(it.begin()), toCrustacean(it.end()) });
		}
	}
}
CrustaceanOutcome crustacean_storage_archive_erase(CrustaceanStorageArchive* self, CrustaceanSpan range) {
	return attempted([&] {
		StorageServer* data = self->data;
		const KeyRangeRef cleared = rangeOf(range);
		++data->counters.kvSystemClearRanges;
		self->storage->clear(cleared);
		++data->counters.kvSystemClearRanges;
		data->byteSampleApplyClear(cleared, invalidVersion);
	});
}
CrustaceanOutcome crustacean_storage_archive_validate(CrustaceanStorageArchive* self) {
	return attempted([&] { validate(self->data, true); });
}
void crustacean_storage_archive_admit_sample(CrustaceanStorageArchive* self) {
	self->admitted.send(Void());
}
void crustacean_storage_archive_begin_shards(CrustaceanStorageArchive* self) {
	TraceEvent(SevInfo, "StorageServerRestoreShardsBegin", self->data->thisServerID)
	    .detail("StorageShard", self->shards.get().size())
	    .detail("Version", self->version);
}
CrustaceanOutcome crustacean_storage_archive_share(CrustaceanStorageArchive* self,
                                                   size_t row,
                                                   CrustaceanSpan range,
                                                   CrustaceanArchiveShare* share) {
	return attempted([&] { *share = self->readShare(row, rangeOf(range)); });
}
CrustaceanOutcome crustacean_storage_archive_place_share(CrustaceanStorageArchive* self) {
	return attempted([&] { self->placeShare(); });
}
CrustaceanOutcome crustacean_storage_archive_check_readable(CrustaceanStorageArchive* self, CrustaceanSpan range) {
	return attempted([&] {
		auto marks = self->data->newestAvailableVersion.intersectingRanges(rangeOf(range));
		for (auto it = marks.begin(); it != marks.end(); ++it) {
			TraceEvent(SevDebug, "CheckAvailableRange", self->data->thisServerID).detail("Range", it.range());
			ASSERT(it.value() == latestVersion);
		}
	});
}
CrustaceanOutcome crustacean_storage_archive_renew(CrustaceanStorageArchive* self, CrustaceanSpan range) {
	return attempted([&] {
		StorageServer* data = self->data;
		const KeyRangeRef renewed = rangeOf(range);
		data->storage.clearRange(renewed);
		++data->counters.kvSystemClearRanges;
		data->byteSampleApplyClear(renewed, invalidVersion);
		data->newestDirtyVersion.insert(renewed, self->version);
	});
}
CrustaceanOutcome crustacean_storage_archive_check_available(CrustaceanStorageArchive* self,
                                                             CrustaceanSpan span,
                                                             uint32_t isAvailable) {
	return attempted([&] {
		const KeyRangeRef range = rangeOf(span);
		for (auto const& existing : self->data->shards.within(range)) {
			self->traceExisting(
			    "RestoreShardsValidateAvailable", "Available", range, isAvailable, existing);
			ASSERT(!isAvailable || (existing.isReadable() &&
			                        self->data->newestAvailableVersion.allEqual(range, latestVersion)));
		}
	});
}
CrustaceanOutcome crustacean_storage_archive_check_assigned(CrustaceanStorageArchive* self,
                                                            CrustaceanSpan span,
                                                            uint32_t isAssigned) {
	return attempted([&] {
		const KeyRangeRef range = rangeOf(span);
		for (auto const& existing : self->data->shards.within(range)) {
			self->traceExisting("RestoreShardsValidateAssigned", "Assigned", range, isAssigned, existing);
			ASSERT_EQ(existing.assigned(), bool(isAssigned));
			ASSERT(isAssigned || self->data->newestAvailableVersion.allEqual(range, invalidVersion));
		}
	});
}
CrustaceanOutcome crustacean_storage_archive_finish_shards(CrustaceanStorageArchive* self) {
	return attempted([&] {
		coalescePhysicalShards(self->data, allKeys);
		validate(self->data, true);
		TraceEvent(SevInfo, "StorageServerRestoreShardsEnd", self->data->thisServerID)
		    .detail("Version", self->version);
	});
}
uint64_t crustacean_storage_archive_run(CrustaceanStorageArchive*, const uint64_t server[2], CrustaceanCompletion);
}

Future<bool> restoreDurableState(StorageServer* data, IKeyValueStore* storage) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<bool>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_archive_run(new CrustaceanStorageArchive(data, storage), server, completion);
	});
}
