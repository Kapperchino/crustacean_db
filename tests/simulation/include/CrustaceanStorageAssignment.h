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
struct CrustaceanShardParcel {
	CrustaceanSpan range;
	uint32_t holding;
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
	KeyRangeRef pieceRange(size_t index) const { return static_cast<KeyRangeRef>(pieces[index]); }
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
	std::vector<Reference<ShardInfo>> previous;
	decltype(std::declval<StorageServer>().shards.getAffectedRangesAfterInsertion(
	    std::declval<KeyRangeRef>(),
	    std::declval<Reference<ShardInfo>>())) pieces;
	std::unordered_map<UID, std::shared_ptr<MoveInShard>> movesIn;
	std::vector<StorageServerShard> updated;
	int acquired = 0;
	std::vector<std::pair<Key, KeyRange>> feeds;
};

static uint32_t toHolding(ShardInfo const& shard) {
	return shard.notAssigned() ? 0 : shard.isReadable() ? 3 : shard.adding ? 1 : 2;
}
static ShardInfo* newShardOf(CrustaceanTerritory* self, KeyRangeRef range, uint32_t holding) {
	return holding == 0   ? ShardInfo::newNotAssigned(range)
	       : holding == 1 ? ShardInfo::newAdding(self->data, range)
	                      : ShardInfo::newReadWrite(range, self->data);
}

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
size_t crustacean_storage_territory_pieces(CrustaceanTerritory* self) {
	auto shards = self->data->shards.intersectingRanges(self->keys);
	for (auto shard = shards.begin(); shard != shards.end(); ++shard) {
		self->previous.push_back(shard->value());
	}
	self->pieces = self->data->shards.getAffectedRangesAfterInsertion(self->keys, Reference<ShardInfo>());
	return self->pieces.size();
}
uint32_t crustacean_storage_territory_piece(CrustaceanTerritory* self, size_t index) {
	Reference<ShardInfo> const& shard = self->pieces[index].value;
	return shard.isValid() ? toHolding(*shard) + 1 : 0;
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
CrustaceanOutcome crustacean_storage_territory_merge(CrustaceanTerritory* self) {
	return attempted([&] {
		const KeyRangeRef affected(self->pieces[0].begin, self->pieces[self->pieces.size() - 1].end);
		if (self->physical) {
			coalescePhysicalShards(self->data, affected);
		} else {
			coalesceShards(self->data, affected);
		}
	});
}
void crustacean_storage_territory_release(CrustaceanTerritory* self) {
	self->previous.clear();
	self->pieces.clear();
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
	auto shards = self->data->shards.intersectingRanges(self->feeds[index].second);
	return std::none_of(shards.begin(), shards.end(), [](auto shard) { return shard->value()->assigned(); });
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

uint32_t crustacean_storage_territory_difference(CrustaceanTerritory* self) {
	auto shards = self->data->shards.intersectingRanges(self->keys);
	auto different = std::find_if(
	    shards.begin(), shards.end(), [&](auto shard) { return self->assigned != shard->value()->assigned(); });
	if (different == shards.end()) {
		return 0;
	}
	TraceEvent("CSKRangeDifferent", self->data->thisServerID)
	    .detail("KeyBegin", different->range().begin)
	    .detail("KeyEnd", different->range().end);
	return 1;
}
CrustaceanOutcome crustacean_storage_territory_check_piece(CrustaceanTerritory* self, size_t index) {
	return attempted([&] { ASSERT(self->pieceRange(index) == self->keys); });
}
CrustaceanOutcome crustacean_storage_territory_split(CrustaceanTerritory* self, size_t index, uint32_t holding) {
	return attempted([&] {
		ASSERT(holding != 2);
		self->data->addShard(newShardOf(self, self->pieceRange(index), holding));
	});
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
CrustaceanOutcome crustacean_storage_territory_place(CrustaceanTerritory* self,
                                                     CrustaceanSpan span,
                                                     uint32_t holding) {
	return attempted([&] { self->data->addShard(newShardOf(self, self->range(span), holding)); });
}
uint32_t crustacean_storage_territory_fetching(CrustaceanTerritory* self, CrustaceanSpan span) {
	auto& shard = self->data->shards[toRef(span.begin)];
	return !shard->assigned() || shard->keys != self->range(span);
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
void crustacean_storage_territory_report_piece(CrustaceanTerritory* self, size_t index) {
	TraceEvent(self->severity(), "OverlappingPhysicalShard", self->data->thisServerID)
	    .detail("PhysicalShard", self->pieces[index].value->toStorageServerShard().toString());
}
uint32_t crustacean_storage_territory_piece_extent(CrustaceanTerritory* self, size_t index) {
	return self->pieceRange(index) != self->keys;
}
void crustacean_storage_territory_complain(CrustaceanTerritory* self, size_t index, uint32_t complaint) {
	static const char* const names[] = {
		"RangeDifferent", "UnassignEmptyRange", "UpdateAddingShard", "UpdateMoveInShard"
	};
	TraceEvent event(SevError, "PhysicalShardStateError");
	event.detail("SubError", names[complaint]);
	if (complaint == 0) {
		event.detail("CurrentRange", self->pieceRange(index))
		    .detail("ModifiedRange", self->keys)
		    .detail("Assigned", self->assigned);
	} else {
		event.detail("Assigned", self->assigned).detail("ModifiedRange", self->keys);
	}
	event.detail("DataMoveId", self->movement).detail("Version", self->version);
	if (complaint != 0) {
		event.detail("ConflictingShard", self->pieces[index].value->shardId)
		    .detail("DesiredShardId", self->pieces[index].value->desiredShardId);
	}
}
void crustacean_storage_territory_cancel_piece(CrustaceanTerritory* self, size_t index) {
	std::shared_ptr<MoveInShard> const& move = self->pieces[index].value->moveInShard;
	move->cancel();
	self->movesIn.emplace(move->id(), move);
}
CrustaceanOutcome crustacean_storage_territory_resize(CrustaceanTerritory* self, size_t index, uint32_t holding) {
	static const char* const names[] = {
		"SSSplitShardNotAssigned", "SSSplitShardAdding", "SSCancelMoveInShard", "SSSplitShardReadable"
	};
	return attempted([&] {
		StorageServerShard shard = self->pieces[index].value->toStorageServerShard();
		shard.range = self->pieceRange(index);
		self->data->addShard(ShardInfo::newShard(self->data, shard));
		TraceEvent(holding == 2 ? SevVerbose : self->severity(), names[holding], self->data->thisServerID)
		    .detail("Range", self->keys)
		    .detail("NowAssigned", self->assigned)
		    .detail("Version", self->change())
		    .detail("ResultingShard", shard.toString());
	});
}
CrustaceanOutcome crustacean_storage_territory_parcels(CrustaceanTerritory* self,
                                                       void* context,
                                                       void (*receive)(void*, CrustaceanShardParcel)) {
	return attempted([&] {
		auto shards = self->data->shards.intersectingRanges(self->keys);
		for (auto shard = shards.begin(); shard != shards.end(); ++shard) {
			const KeyRangeRef range = self->keys & shard->range();
			receive(context, { { toCrustacean(range.begin), toCrustacean(range.end) }, toHolding(*shard->value()) });
		}
	});
}
CrustaceanOutcome crustacean_storage_territory_report_parcel(CrustaceanTerritory* self, CrustaceanSpan span) {
	return attempted([&] {
		auto shard = self->data->shards.rangeContaining(toRef(span.begin));
		TraceEvent(self->severity(), "CSKPhysicalShard", self->data->thisServerID)
		    .detail("Range", self->range(span))
		    .detail("ExistingShardRange", shard->range())
		    .detail("Available", shard->value()->isReadable())
		    .detail("NowAssigned", self->assigned)
		    .detail("ShardState", shard->value()->debugDescribeState());
		ASSERT(self->keys.contains(shard->range()));
	});
}
void crustacean_storage_territory_empty(CrustaceanTerritory* self, CrustaceanSpan span) {
	StorageServer* data = self->data;
	TraceEvent(self->severity(), "ChangeServerKeysAddEmptyRange", data->thisServerID)
	    .detail("Range", self->range(span))
	    .detail("Version", self->change());
	self->update(self->range(span), self->target(), StorageServerShard::ReadWrite);
	if (data->physicalShards.find(self->target()) == data->physicalShards.end()) {
		data->pendingAddRanges[self->change()].emplace_back(self->target(), self->range(span));
	}
}
void crustacean_storage_territory_cancel_move(CrustaceanTerritory* self, CrustaceanSpan span) {
	self->data->shards[toRef(span.begin)]->moveInShard->cancel();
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
CrustaceanOutcome crustacean_storage_territory_acquire(CrustaceanTerritory* self, CrustaceanSpan span) {
	return attempted([&] {
		StorageServer* data = self->data;
		const KeyRangeRef range = self->range(span);
		if (self->moves) {
			std::shared_ptr<MoveInShard> move = data->getMoveInShard(self->movement, self->change());
			move->addRange(range);
			self->movesIn.emplace(move->id(), move);
			self->updated.push_back(StorageServerShard(range,
			                                           self->change(),
			                                           self->target(),
			                                           self->target(),
			                                           StorageServerShard::MovingIn,
			                                           move->id()));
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
uint32_t crustacean_storage_territory_agreement(CrustaceanTerritory* self, CrustaceanSpan span) {
	return self->data->shards[toRef(span.begin)]->desiredShardId != self->target();
}
CrustaceanOutcome crustacean_storage_territory_conflict(CrustaceanTerritory* self, CrustaceanSpan span) {
	return attempted([&] {
		StorageServer* data = self->data;
		TraceEvent(SevWarnAlways, "CSKConflictingMoveInShards", data->thisServerID)
		    .detail("DataMoveID", self->movement)
		    .detail("Range", self->range(span))
		    .detailf("TargetShard", "%016llx", self->target())
		    .detailf("CurrentShard", "%016llx", data->shards[toRef(span.begin)]->desiredShardId)
		    .detail("IsTSS", data->isTss())
		    .detail("Version", self->change());
		throw data->isTss() && g_network->isSimulated() ? please_reboot() : data_move_conflict();
	});
}
void crustacean_storage_territory_report_agreement(CrustaceanTerritory* self, CrustaceanSpan span) {
	auto& shard = self->data->shards[toRef(span.begin)];
	TraceEvent(SevInfo, "CSKMoveInToSameShard", self->data->thisServerID)
	    .detail("DataMoveID", self->movement)
	    .detailf("TargetShard", "%016llx", self->target())
	    .detail("MoveRange", self->keys)
	    .detail("Range", self->range(span))
	    .detail("ExistingShardRange", shard->keys)
	    .detail("ShardDebugString", shard->debugDescribeState())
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
	self->update(range, self->data->shards[range.begin]->shardId, StorageServerShard::ReadWrite);
	self->reportShard("SSAssignShardAlreadyAvailable", range);
}
CrustaceanOutcome crustacean_storage_territory_place_all(CrustaceanTerritory* self) {
	return attempted([&] {
		StorageServer* data = self->data;
		for (auto const& shard : self->updated) {
			data->addShard(ShardInfo::newShard(data, shard));
			updateStorageShard(data, shard);
		}
		auto&& log = data->addVersionToMutationLog(data->data().getLatestVersion());
		for (auto const& [id, move] : self->movesIn) {
			data->addMutationToMutationLog(
			    log, MutationRef(MutationRef::SetValue, persistMoveInShardKey(id), moveInShardValue(*move->meta)));
		}
	});
}
CrustaceanOutcome crustacean_storage_territory_reassign(CrustaceanTerritory*, CrustaceanReassignment);
CrustaceanOutcome crustacean_storage_territory_reassign_physical(CrustaceanTerritory*, CrustaceanReassignment);
}

void changeServerKeys(StorageServer* data,
                      const KeyRangeRef& keys,
                      bool assigned,
                      Version version,
                      ChangeServerKeysContext context) {
	ASSERT(!keys.empty());
	CrustaceanTerritory territory(data, keys, assigned, version, context, UID(), false, false);
	demand(crustacean_storage_territory_reassign(
	    &territory, { assigned, uint32_t(context), version, data->initialClusterVersion }));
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
	    &territory, { assigned, uint32_t(context), version, data->initialClusterVersion }));
}
