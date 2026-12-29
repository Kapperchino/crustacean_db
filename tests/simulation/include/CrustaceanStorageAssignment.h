#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"

struct CrustaceanReassignment {
	uint32_t assigned;
	uint32_t cause;
	int64_t version;
	int64_t founded;
};
struct CrustaceanShardStretch {
	CrustaceanSpan range;
	int64_t newest;
};
struct CrustaceanTerrain {
	CrustaceanSpan range;
	CrustaceanProxyUid movement;
	int32_t aware;
	int32_t moves;
};

class CrustaceanTerritory : NonCopyable {
public:
	CrustaceanTerritory(StorageServer* data,
	                    KeyRangeRef const& keys,
	                    bool assigned,
	                    Version version,
	                    ChangeServerKeysContext context,
	                    UID movement,
	                    bool physical,
	                    bool moves)
	  : data(data), keys(keys), assigned(assigned), version(version), context(context), movement(movement),
	    physical(physical), moves(moves) {}

	Version change() const { return version + 1; }
	uint64_t target() const { return movement.first(); }
	KeyRangeRef range(CrustaceanSpan span) const { return KeyRangeRef(toRef(span.begin), toRef(span.end)); }
	CrustaceanTerrain terrain() const {
		return { toEstateSpan(keys), toCrustacean(movement), data->shardAware, moves };
	}
	Severity severity() const { return static_cast<Severity>(SERVER_KNOBS->PHYSICAL_SHARD_MOVE_LOG_SEVERITY); }
	void update(KeyRangeRef keys, uint64_t id, StorageServerShard::ShardState state) {
		updated.push_back(StorageServerShard(keys, change(), id, target(), state));
	}
	void reportShard(const char* name, KeyRangeRef keys) const {
		TraceEvent(severity(), name, data->thisServerID)
		    .detail("Range", keys)
		    .detail("NowAssigned", assigned)
		    .detail("Version", change())
		    .detail("NewShard", updated.back().toString());
	}

	StorageServer* const data;
	const KeyRangeRef keys;
	const bool assigned;
	const Version version;
	const ChangeServerKeysContext context;
	const UID movement;
	const bool physical;
	const bool moves;
	std::vector<StorageServerShard> updated;
	int acquired = 0;
	std::vector<std::pair<Key, KeyRange>> feeds;
};

extern "C" {
CrustaceanOutcome crustacean_storage_territory_validate(CrustaceanTerritory* self) {
	return attempted([&] {
		validate(self->data);
		DEBUG_KEY_RANGE(
		    self->assigned ? "KeysAssigned" : "KeysUnassigned", self->version, self->keys, self->data->thisServerID);
	});
}
void crustacean_storage_territory_count(CrustaceanTerritory* self) {
	if (self->assigned) {
		++self->data->counters.changeServerKeysAssigned;
	} else {
		++self->data->counters.changeServerKeysUnassigned;
	}
}
CrustaceanOutcome crustacean_storage_territory_check_removal(CrustaceanTerritory* self, CrustaceanSpan span) {
	return attempted([&] {
		ASSERT(self->data->newestAvailableVersion[toRef(span.begin)] == latestVersion);
		ASSERT(self->data->mutableData().getLatestVersion() > self->version || self->context == CSK_RESTORE);
	});
}
void crustacean_storage_territory_offer(CrustaceanTerritory* self, CrustaceanSpan span, int64_t newest) {
	self->data->newestAvailableVersion.insert(self->range(span), newest);
}
void crustacean_storage_territory_deny_metrics(CrustaceanTerritory* self) {
	self->data->metrics.notifyNotReadable(self->keys);
}
CrustaceanOutcome crustacean_storage_territory_remove(CrustaceanTerritory* self, CrustaceanSpan span) {
	return attempted([&] {
		StorageServer* data = self->data;
		removeDataRange(
		    data, data->addVersionToMutationLog(data->data().getLatestVersion()), data->shards, self->range(span));
	});
}
CrustaceanOutcome crustacean_storage_territory_mark(CrustaceanTerritory* self, CrustaceanSpan span, uint32_t present) {
	return attempted([&] { setAvailableStatus(self->data, self->range(span), present); });
}
CrustaceanOutcome crustacean_storage_territory_clear(CrustaceanTerritory* self, CrustaceanSpan span) {
	return attempted([&] {
		StorageServer* data = self->data;
		const KeyRangeRef range = self->range(span);
		data->addMutation(data->data().getLatestVersion(),
		                  true,
		                  MutationRef(MutationRef::ClearRange, range.begin, range.end),
		                  MutationRefAndCipherKeys(),
		                  range,
		                  data->updateEagerReads);
		++data->counters.kvSystemClearRanges;
	});
}
size_t crustacean_storage_territory_feeds(CrustaceanTerritory* self) {
	std::map<Key, KeyRange> found;
	auto ranges = self->data->keyChangeFeed.intersectingRanges(self->keys);
	for (auto range : ranges) {
		for (auto feed : range.value()) {
			found[feed->id] = feed->range;
		}
	}
	self->feeds.assign(found.begin(), found.end());
	return self->feeds.size();
}
uint32_t crustacean_storage_territory_feed_custody(CrustaceanTerritory* self, size_t index) {
	const std::vector<ShardInfo> shards = self->data->shards.within(self->feeds[index].second);
	return std::none_of(shards.begin(), shards.end(), [](ShardInfo const& shard) { return shard.assigned(); });
}
void crustacean_storage_territory_remove_feed(CrustaceanTerritory* self, size_t index) {
	StorageServer* data = self->data;
	const Key id = self->feeds[index].first;
	const Version durable = data->data().getLatestVersion();
	TraceEvent(SevDebug, "ChangeFeedCleanup", data->thisServerID)
	    .detail("FeedID", id)
	    .detail("Version", self->version)
	    .detail("DurableVersion", durable);
	data->changeFeedCleanupDurable[id] = durable;
	const Key begin = id.withPrefix(persistChangeFeedKeys.begin);
	auto&& log = data->addVersionToMutationLog(durable);
	data->addMutationToMutationLog(log, MutationRef(MutationRef::ClearRange, begin, keyAfter(begin)));
	++data->counters.kvSystemClearRanges;
	data->addMutationToMutationLog(
	    log,
	    MutationRef(MutationRef::ClearRange, changeFeedDurableKey(id, 0), changeFeedDurableKey(id, self->version)));
	const auto feed = data->uidChangeFeed.find(id);
	if (feed != data->uidChangeFeed.end()) {
		feed->second->updateMetadataVersion(self->version);
		feed->second->removing = true;
		feed->second->moved(feed->second->range);
		feed->second->newMutations.trigger();
	}
	if (BUGGIFY) {
		data->maybeInjectTargetedRestart(durable);
	}
}
void crustacean_storage_territory_move_feed(CrustaceanTerritory* self, size_t index) {
	const auto feed = self->data->uidChangeFeed.find(self->feeds[index].first);
	if (feed != self->data->uidChangeFeed.end()) {
		feed->second->moved(self->keys);
	}
}
int64_t crustacean_storage_territory_tracked_from(CrustaceanTerritory* self) {
	return self->data->trackShardAssignmentMinVersion;
}
void crustacean_storage_territory_remember(CrustaceanTerritory* self) {
	StorageServer* data = self->data;
	data->shardAssignmentHistory.push_back(std::make_pair(self->version, self->keys));
	TraceEvent(SevVerbose, "ShardAssignmentHistoryAdd", data->thisServerID)
	    .detail("Version", self->version)
	    .detail("Keys", self->keys)
	    .detail("SSVersion", data->version.get());
}
void crustacean_storage_territory_forget_history(CrustaceanTerritory* self) {
	self->data->shardAssignmentHistory.clear();
	TraceEvent(SevVerbose, "ShardAssignmentHistoryClear", self->data->thisServerID);
}

void crustacean_storage_territory_report_difference(CrustaceanTerritory* self, CrustaceanSpan span) {
	TraceEvent("CSKRangeDifferent", self->data->thisServerID)
	    .detail("KeyBegin", toRef(span.begin))
	    .detail("KeyEnd", toRef(span.end));
}
CrustaceanOutcome crustacean_storage_territory_stretches(CrustaceanTerritory* self,
                                                         void* context,
                                                         void (*receive)(void*, CrustaceanShardStretch)) {
	return attempted([&] {
		auto stretches = self->data->newestAvailableVersion.intersectingRanges(self->keys);
		for (auto stretch = stretches.begin(); stretch != stretches.end(); ++stretch) {
			const KeyRangeRef range = self->keys & stretch->range();
			receive(context, { { toCrustacean(range.begin), toCrustacean(range.end) }, stretch->value() });
		}
	});
}
void crustacean_storage_territory_trigger_watches(CrustaceanTerritory* self, CrustaceanSpan span) {
	self->data->watches.triggerRange(toRef(span.begin), toRef(span.end));
}
void crustacean_storage_territory_report_empty(CrustaceanTerritory* self, CrustaceanSpan span) {
	TraceEvent("ChangeServerKeysAddEmptyRange", self->data->thisServerID)
	    .detail("Begin", toRef(span.begin))
	    .detail("End", toRef(span.end));
}
void crustacean_storage_territory_report_founding(CrustaceanTerritory* self, CrustaceanSpan span) {
	TraceEvent("ChangeServerKeysInitialRange", self->data->thisServerID)
	    .detail("Begin", toRef(span.begin))
	    .detail("End", toRef(span.end));
}

void crustacean_storage_territory_report_change(CrustaceanTerritory* self) {
	TraceEvent(SevInfo, "ChangeServerKeysWithPhysicalShards", self->data->thisServerID)
	    .detail("DataMoveID", self->movement)
	    .detail("Range", self->keys)
	    .detail("NowAssigned", self->assigned)
	    .detail("Version", self->version)
	    .detail("PhysicalShardMove", self->moves)
	    .detail("IsTSS", self->data->isTss())
	    .detail("Context", changeServerKeysContextName(self->context));
}
CrustaceanOutcome crustacean_storage_territory_check_version(CrustaceanTerritory* self) {
	return attempted([&] { ASSERT(self->data->data().getLatestVersion() == self->change()); });
}
void crustacean_storage_territory_report_piece(CrustaceanTerritory* self, CrustaceanShard shard) {
	TraceEvent(self->severity(), "OverlappingPhysicalShard", self->data->thisServerID)
	    .detail("PhysicalShard", ShardInfo(shard).toStorageServerShard().toString());
}
void crustacean_storage_territory_complain_extent(CrustaceanTerritory* self, CrustaceanSpan span) {
	TraceEvent(SevError, "PhysicalShardStateError")
	    .detail("SubError", "RangeDifferent")
	    .detail("CurrentRange", self->range(span))
	    .detail("ModifiedRange", self->keys)
	    .detail("Assigned", self->assigned)
	    .detail("DataMoveId", self->movement)
	    .detail("Version", self->version);
}
void crustacean_storage_territory_complain(CrustaceanTerritory* self, CrustaceanShard shard, uint32_t complaint) {
	static const char* const names[] = {
		"RangeDifferent", "UnassignEmptyRange", "UpdateAddingShard", "UpdateMoveInShard"
	};
	TraceEvent(SevError, "PhysicalShardStateError")
	    .detail("SubError", names[complaint])
	    .detail("Assigned", self->assigned)
	    .detail("ModifiedRange", self->keys)
	    .detail("DataMoveId", self->movement)
	    .detail("Version", self->version)
	    .detail("ConflictingShard", shard.shard)
	    .detail("DesiredShardId", shard.desired);
}
CrustaceanOutcome crustacean_storage_territory_resize(CrustaceanTerritory* self,
                                                      CrustaceanShard piece,
                                                      CrustaceanSpan span,
                                                      uint32_t holding) {
	static const char* const names[] = {
		"SSSplitShardNotAssigned", "SSSplitShardAdding", "SSCancelMoveInShard", "SSSplitShardReadable"
	};
	return attempted([&] {
		StorageServerShard shard = ShardInfo(piece).toStorageServerShard();
		shard.range = self->range(span);
		self->data->addShard(ShardInfo::newShard(self->data, shard));
		TraceEvent(holding == 2 ? SevVerbose : self->severity(), names[holding], self->data->thisServerID)
		    .detail("Range", self->keys)
		    .detail("NowAssigned", self->assigned)
		    .detail("Version", self->change())
		    .detail("ResultingShard", shard.toString());
	});
}
CrustaceanOutcome crustacean_storage_territory_report_parcel(CrustaceanTerritory* self, CrustaceanSpan span) {
	return attempted([&] {
		const ShardInfo shard = self->data->shards.at(toRef(span.begin));
		TraceEvent(self->severity(), "CSKPhysicalShard", self->data->thisServerID)
		    .detail("Range", self->range(span))
		    .detail("ExistingShardRange", shard.range)
		    .detail("Available", shard.isReadable())
		    .detail("NowAssigned", self->assigned)
		    .detail("ShardState", shard.debugDescribeState());
		ASSERT(self->keys.contains(shard.range));
	});
}
void crustacean_storage_territory_empty(CrustaceanTerritory* self, CrustaceanSpan span) {
	StorageServer* data = self->data;
	TraceEvent(self->severity(), "ChangeServerKeysAddEmptyRange", data->thisServerID)
	    .detail("Range", self->range(span))
	    .detail("Version", self->change());
	self->update(self->range(span), self->target(), StorageServerShard::ReadWrite);
	if (!data->shards.isOccupied(self->target())) {
		data->pendingAddRanges[self->change()].emplace_back(self->target(), self->range(span));
	}
}
void crustacean_storage_territory_unassign(CrustaceanTerritory* self, CrustaceanSpan span) {
	self->updated.push_back(StorageServerShard::notAssigned(self->range(span), self->change()));
	self->data->pendingRemoveRanges[self->change()].push_back(self->range(span));
	self->data->watches.triggerRange(toRef(span.begin), toRef(span.end));
	self->reportShard("SSUnassignShard", self->range(span));
}
CrustaceanOutcome crustacean_storage_territory_found(CrustaceanTerritory* self, CrustaceanSpan span) {
	return attempted([&] {
		const KeyRangeRef range = self->range(span);
		TraceEvent(self->severity(), "CSKWithPhysicalShardsSeedRange", self->data->thisServerID)
		    .detail("ShardID", self->target())
		    .detail("Range", range);
		self->updated.push_back(StorageServerShard(
		    range, self->version, self->target(), self->target(), StorageServerShard::ReadWrite));
		setAvailableStatus(self->data, range, true);
		self->data->pendingAddRanges[self->change()].emplace_back(self->target(), range);
		self->reportShard("SSInitialShard", range);
	});
}
CrustaceanOutcome crustacean_storage_territory_acquire(CrustaceanTerritory* self,
                                                       CrustaceanSpan span,
                                                       const CrustaceanProxyUid* movedBy) {
	return attempted([&] {
		StorageServer* data = self->data;
		const KeyRangeRef range = self->range(span);
		if (movedBy) {
			self->updated.push_back(StorageServerShard(range,
			                                           self->change(),
			                                           self->target(),
			                                           self->target(),
			                                           StorageServerShard::MovingIn,
			                                           toUid(*movedBy)));
		} else {
			self->update(range, self->target(), StorageServerShard::Adding);
			data->pendingAddRanges[self->change()].emplace_back(self->target(), range);
		}
		data->newestDirtyVersion.insert(range, self->change());
		TraceEvent(self->severity(), "SSAssignShard", data->thisServerID)
		    .detail("Range", range)
		    .detail("NowAssigned", self->assigned)
		    .detail("Version", self->change())
		    .detail("TotalAssignedAtVer", ++self->acquired)
		    .detail("NewShard", self->updated.back().toString());
	});
}
CrustaceanOutcome crustacean_storage_territory_conflict(CrustaceanTerritory* self, CrustaceanSpan span) {
	return attempted([&] {
		StorageServer* data = self->data;
		TraceEvent(SevWarnAlways, "CSKConflictingMoveInShards", data->thisServerID)
		    .detail("DataMoveID", self->movement)
		    .detail("Range", self->range(span))
		    .detailf("TargetShard", "%016llx", self->target())
		    .detailf("CurrentShard", "%016llx", data->shards.at(toRef(span.begin)).desiredShardId)
		    .detail("IsTSS", data->isTss())
		    .detail("Version", self->change());
		throw data->isTss() && g_network->isSimulated() ? please_reboot() : data_move_conflict();
	});
}
void crustacean_storage_territory_report_agreement(CrustaceanTerritory* self, CrustaceanSpan span) {
	const ShardInfo shard = self->data->shards.at(toRef(span.begin));
	TraceEvent(SevInfo, "CSKMoveInToSameShard", self->data->thisServerID)
	    .detail("DataMoveID", self->movement)
	    .detailf("TargetShard", "%016llx", self->target())
	    .detail("MoveRange", self->keys)
	    .detail("Range", self->range(span))
	    .detail("ExistingShardRange", shard.keys)
	    .detail("ShardDebugString", shard.debugDescribeState())
	    .detail("Version", self->change());
}
void crustacean_storage_territory_fall_back(CrustaceanTerritory* self, CrustaceanSpan span) {
	const KeyRangeRef range = self->range(span);
	self->update(range, self->target(), StorageServerShard::Adding);
	self->data->pendingAddRanges[self->change()].emplace_back(self->target(), range);
	self->data->newestDirtyVersion.insert(range, self->change());
}
void crustacean_storage_territory_keep(CrustaceanTerritory* self, CrustaceanSpan span) {
	const KeyRangeRef range = self->range(span);
	self->update(range, self->data->shards.at(range.begin).shardId, StorageServerShard::ReadWrite);
	self->reportShard("SSAssignShardAlreadyAvailable", range);
}
CrustaceanOutcome crustacean_storage_territory_place_all(CrustaceanTerritory* self) {
	return attempted([&] {
		StorageServer* data = self->data;
		for (auto const& shard : self->updated) {
			data->addShard(ShardInfo::newShard(data, shard));
			updateStorageShard(data, shard);
		}
		data->addVersionToMutationLog(data->data().getLatestVersion());
	});
}
CrustaceanOutcome crustacean_storage_territory_reassign(CrustaceanTerritory*,
                                                        StorageServer*,
                                                        CrustaceanTerrain,
                                                        CrustaceanReassignment);
CrustaceanOutcome crustacean_storage_territory_reassign_physical(CrustaceanTerritory*,
                                                                 StorageServer*,
                                                                 CrustaceanTerrain,
                                                                 CrustaceanReassignment);
}

void changeServerKeys(StorageServer* data,
                      const KeyRangeRef& keys,
                      bool assigned,
                      Version version,
                      ChangeServerKeysContext context) {
	ASSERT(!keys.empty());
	CrustaceanTerritory territory(data, keys, assigned, version, context, UID(), false, false);
	demand(crustacean_storage_territory_reassign(
	    &territory,
	    data,
	    territory.terrain(),
	    { assigned, uint32_t(context), version, data->initialClusterVersion }));
}

void changeServerKeysWithPhysicalShards(StorageServer* data,
                                        const KeyRangeRef& keys,
                                        const UID& movement,
                                        bool assigned,
                                        Version version,
                                        ChangeServerKeysContext context,
                                        EnablePhysicalShardMove moves) {
	ASSERT(!keys.empty());
	CrustaceanTerritory territory(data, keys, assigned, version, context, movement, true, moves);
	demand(crustacean_storage_territory_reassign_physical(
	    &territory,
	    data,
	    territory.terrain(),
	    { assigned, uint32_t(context), version, data->initialClusterVersion }));
}
