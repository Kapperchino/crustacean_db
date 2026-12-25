#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanFlow.h"

struct CrustaceanUpdater;
struct CrustaceanStorageMutation {
	uint32_t kind;
	CrustaceanKey key;
	CrustaceanKey value;
};
struct CrustaceanShardAssignment {
	uint64_t movement[2];
	uint32_t assigned;
	uint32_t empty;
	uint32_t physical;
};
struct CrustaceanFeedOrder {
	int64_t popped;
	uint32_t status;
};
struct CrustaceanKnownFeed {
	int64_t emptied;
	int64_t stored;
	int64_t stopped;
	uint32_t removing;
	uint32_t destroyed;
	uint32_t present;
};
struct CrustaceanEpochs {
	int64_t from;
	int64_t to;
	int64_t at;
	int64_t restored;
};

class CrustaceanStorageChange : NonCopyable {
public:
	CrustaceanStorageChange(StorageServer* data,
	                        MutationRef const& mutation,
	                        MutationRefAndCipherKeys const& encrypted,
	                        bool fetched)
	  : data(data), mutation(mutation), encrypted(encrypted), fetched(fetched) {}

	KeyRef subject() const { return mutation.param1.substr(1); }
	Version latest() const { return data->data().getLatestVersion(); }
	void record(Version version, MutationRef const& change) const {
		data->addMutationToMutationLog(data->addVersionToMutationLog(version), change);
	}
	void recordClear(Version version, KeyRef begin, KeyRef end) const {
		record(version, MutationRef(MutationRef::ClearRange, begin, end));
	}
	void describe(TraceEvent& event, Version version) const {
		event.detail("FeedID", feedId).detail("Range", feedRange).detail("Version", version);
	}

	StorageServer* const data;
	MutationRef const& mutation;
	MutationRefAndCipherKeys const& encrypted;
	const bool fetched;
	Key feedId;
	KeyRange feedRange;
	Reference<ChangeFeedInfo> feed;
};

extern "C" {
CrustaceanUpdater* crustacean_storage_updater_open(int64_t from, int64_t restored);
void crustacean_storage_updater_close(CrustaceanUpdater*);
int64_t crustacean_storage_updater_version(const CrustaceanUpdater*);
CrustaceanOutcome crustacean_storage_updater_change(CrustaceanUpdater*,
                                                    CrustaceanStorageChange*,
                                                    CrustaceanStorageMutation,
                                                    int64_t version);

CrustaceanOutcome crustacean_storage_updater_feed_order(CrustaceanStorageChange* self,
                                                        int64_t version,
                                                        CrustaceanFeedOrder* answer) {
	return attempted([&] {
		self->feedId = self->mutation.param1.removePrefix(changeFeedPrivatePrefix);
		Version popped;
		ChangeFeedStatus status;
		std::tie(self->feedRange, popped, status) = decodeChangeFeedValue(self->mutation.param2);
		TraceEvent(SevDebug, "ChangeFeedPrivateMutation", self->data->thisServerID)
		    .detail("FeedID", self->feedId)
		    .detail("Range", self->feedRange)
		    .detail("Version", version)
		    .detail("PopVersion", popped)
		    .detail("Status", status);
		*answer = { popped, uint32_t(status) };
	});
}
CrustaceanKnownFeed crustacean_storage_updater_feed(CrustaceanStorageChange* self) {
	const auto found = self->data->uidChangeFeed.find(self->feedId);
	if (found == self->data->uidChangeFeed.end()) {
		return {};
	}
	self->feed = found->second;
	return { self->feed->emptyVersion, self->feed->storageVersion, self->feed->stopVersion, self->feed->removing,
		     self->feed->destroyed,    1 };
}
void crustacean_storage_updater_create_feed(CrustaceanStorageChange* self, int64_t emptied, int64_t version) {
	StorageServer* data = self->data;
	Reference<ChangeFeedInfo> feed(new ChangeFeedInfo());
	feed->range = self->feedRange;
	feed->id = self->feedId;
	feed->emptyVersion = emptied;
	feed->metadataCreateVersion = version;
	data->uidChangeFeed[self->feedId] = feed;
	TraceEvent(SevDebug, "AddingChangeFeed", data->thisServerID)
	    .detail("FeedID", self->feedId)
	    .detail("Range", self->feedRange)
	    .detail("EmptyVersion", feed->emptyVersion);
	auto shards = data->keyChangeFeed.modify(self->feedRange);
	for (auto shard = shards.begin(); shard != shards.end(); ++shard) {
		shard->value().push_back(feed);
	}
	data->keyChangeFeed.coalesce(self->feedRange.contents());
}
void crustacean_storage_updater_revive_feed(CrustaceanStorageChange* self, int64_t version) {
	TraceEvent event(SevDebug, "ResetChangeFeedInfoFromPrivateMutation", self->data->thisServerID);
	self->describe(event, version);
	self->feed->removing = false;
	self->feed->fetchVersion = invalidVersion;
	self->feed->durableFetchVersion = NotifiedVersion();
}
void crustacean_storage_updater_date_feed(CrustaceanStorageChange* self, int64_t version) {
	self->feed->updateMetadataVersion(version);
}
void crustacean_storage_updater_pop_feed(CrustaceanStorageChange* self, int64_t popped) {
	ChangeFeedInfo& feed = *self->feed;
	feed.emptyVersion = popped - 1;
	while (!feed.mutations.empty() && feed.mutations.front().version < popped) {
		feed.mutations.pop_front();
	}
	self->data->counters.kvSystemClearRanges += feed.storageVersion != invalidVersion;
}
void crustacean_storage_updater_forget_stored_feed(CrustaceanStorageChange* self) {
	self->feed->storageVersion = invalidVersion;
	self->feed->durableVersion = invalidVersion;
}
void crustacean_storage_updater_report_created_feed(CrustaceanStorageChange* self, int64_t version) {
	TraceEvent event(SevDebug, "CreatingChangeFeed", self->data->thisServerID);
	self->describe(event, version);
}
void crustacean_storage_updater_stop_feed(CrustaceanStorageChange* self, int64_t version) {
	TraceEvent event(SevDebug, "StoppingChangeFeed", self->data->thisServerID);
	self->describe(event, version);
	self->feed->stopVersion = version;
}
void crustacean_storage_updater_destroy_feed(CrustaceanStorageChange* self, int64_t version) {
	StorageServer* data = self->data;
	{
		TraceEvent event(SevDebug, "DestroyingChangeFeed", data->thisServerID);
		self->describe(event, version);
	}
	const Key begin = self->feedId.withPrefix(persistChangeFeedKeys.begin);
	const Version cleanup = self->latest();
	self->recordClear(cleanup, begin, keyAfter(begin));
	++data->counters.kvSystemClearRanges;
	self->recordClear(cleanup, changeFeedDurableKey(self->feed->id, 0), changeFeedDurableKey(self->feed->id, version));
	++data->counters.kvSystemClearRanges;
	self->feed->destroy(version);
	data->changeFeedCleanupDurable[self->feedId] = cleanup;
	if (BUGGIFY) {
		data->maybeInjectTargetedRestart(cleanup);
	}
}
void crustacean_storage_updater_announce_destroyed_feed(CrustaceanStorageChange* self) {
	for (auto& it : self->data->changeFeedDestroys) {
		it.second.send(self->feedId);
	}
}
void crustacean_storage_updater_record_feed(CrustaceanStorageChange* self, int64_t cleared) {
	StorageServer* data = self->data;
	ChangeFeedInfo const& feed = *self->feed;
	const Version version = self->latest();
	self->record(version,
	             MutationRef(MutationRef::SetValue,
	                         persistChangeFeedKeys.begin.toString() + self->feedId.toString(),
	                         changeFeedSSValue(
	                             feed.range, feed.emptyVersion + 1, feed.stopVersion, feed.metadataVersion)));
	if (cleared != invalidVersion) {
		++data->counters.kvSystemClearRanges;
		self->recordClear(version, changeFeedDurableKey(feed.id, 0), changeFeedDurableKey(feed.id, cleared));
	}
	if (BUGGIFY) {
		data->maybeInjectTargetedRestart(version);
	}
}

uint32_t crustacean_storage_updater_role(CrustaceanStorageChange* self) {
	return self->data->isTss() + self->data->isTSSInQuarantine();
}
CrustaceanKey crustacean_storage_updater_boundaries(CrustaceanStorageChange* self) {
	return toCrustacean(self->data->sk);
}
void crustacean_storage_updater_start_version(CrustaceanStorageChange* self, int64_t version) {
	self->data->mutableData().createNewVersion(version);
}
CrustaceanOutcome crustacean_storage_updater_apply(CrustaceanStorageChange* self, int64_t version) {
	return attempted([&] {
		if (MUTATION_TRACKING_ENABLED) {
			DEBUG_MUTATION("SSUpdateMutation", version, self->mutation, self->data->thisServerID)
			    .detail("FromFetch", self->fetched);
		}
		splitMutation(self->data, self->data->shards, self->mutation, self->encrypted, version, self->fetched);
	});
}
void crustacean_storage_updater_report(CrustaceanStorageChange* self, int64_t version) {
	TraceEvent(SevDebug, "SSPrivateMutation", self->data->thisServerID)
	    .detail("Mutation", self->mutation)
	    .detail("Version", version);
}
void crustacean_storage_updater_cache(CrustaceanStorageChange* self, CrustaceanSpan range) {
	self->data->cachedRangeMap.insert(KeyRangeRef(toRef(range.begin), toRef(range.end)), true);
}
CrustaceanOutcome crustacean_storage_updater_change_checkpoint(CrustaceanStorageChange* self, int64_t version) {
	return attempted([&] {
		StorageServer* data = self->data;
		CheckpointMetaData checkpoint = decodeCheckpointValue(self->mutation.param2);
		const CheckpointMetaData::CheckpointState state = checkpoint.getState();
		const UID id = decodeCheckpointKey(self->subject());
		TraceEvent(SevDebug, "HandleCheckpointPrivateMutation", data->thisServerID)
		    .detail("Checkpoint", checkpoint.toString());
		if (!data->shardAware || data->isTss()) {
			return;
		}
		data->addVersionToMutationLog(version);
		if (state == CheckpointMetaData::Pending) {
			checkpoint.version = version;
			data->pendingCheckpoints[version].push_back(checkpoint);
			const Key key(persistPendingCheckpointKeys.begin.toString() + id.toString());
			self->record(version, MutationRef(MutationRef::SetValue, key, checkpointValue(checkpoint)));
			TraceEvent(SevInfo, "RegisterPendingCheckpoint", data->thisServerID)
			    .detail("Key", key)
			    .detail("Checkpoint", checkpoint.toString());
		} else if (state == CheckpointMetaData::Deleting) {
			ASSERT(std::find(checkpoint.src.begin(), checkpoint.src.end(), data->thisServerID) != checkpoint.src.end());
			checkpoint.src = { data->thisServerID };
			checkpoint.dir = serverCheckpointDir(data->checkpointFolder, checkpoint.checkpointID);
			const Key key(persistCheckpointKeys.begin.toString() + checkpoint.checkpointID.toString());
			self->record(version, MutationRef(MutationRef::SetValue, key, checkpointValue(checkpoint)));
			data->actors.add(deleteCheckpointQ(data, version, checkpoint));
			TraceEvent(SevInfo, "DeleteCheckpointScheduled", data->thisServerID)
			    .detail("Source", "PrivateMutation")
			    .detail("Checkpoint", checkpoint.toString());
		}
	});
}
CrustaceanOutcome crustacean_storage_updater_assignment(CrustaceanStorageChange* self,
                                                        CrustaceanShardAssignment* answer) {
	return attempted([&] {
		bool assigned = false;
		bool empty = false;
		DataMoveType type = DataMoveType::LOGICAL;
		UID movement;
		decodeServerKeysValue(self->mutation.param2, assigned, empty, type, movement);
		*answer = { { movement.first(), movement.second() },
			        assigned,
			        empty,
			        type == DataMoveType::PHYSICAL ||
			            (type == DataMoveType::PHYSICAL_EXP && self->data->isTss()) };
	});
}
CrustaceanOutcome crustacean_storage_updater_assign(CrustaceanStorageChange* self,
                                                    CrustaceanSpan range,
                                                    CrustaceanShardAssignment assignment,
                                                    int64_t version) {
	return attempted([&] {
		StorageServer* data = self->data;
		const KeyRangeRef keys(toRef(range.begin), toRef(range.end));
		const bool assigned = assignment.assigned;
		const ChangeServerKeysContext context = assignment.empty ? CSK_ASSIGN_EMPTY : CSK_UPDATE;
		setAssignedStatus(data, keys, assigned);
		if (data->shardAware) {
			TraceEvent(SevDebug, "SSSetAssignedStatus", data->thisServerID)
			    .detail("Range", keys)
			    .detail("NowAssigned", assigned)
			    .detail("Version", version + 1);
			changeServerKeysWithPhysicalShards(data,
			                                   keys,
			                                   UID(assignment.movement[0], assignment.movement[1]),
			                                   assigned,
			                                   version,
			                                   context,
			                                   EnablePhysicalShardMove(assignment.physical != 0));
		} else {
			changeServerKeys(data, keys, assigned, version, context);
		}
	});
}
CrustaceanOutcome crustacean_storage_updater_report_rollback(CrustaceanStorageChange* self, CrustaceanEpochs epochs) {
	return attempted([&] {
		StorageServer* data = self->data;
		TraceEvent(SevWarn, "Rollback", data->thisServerID)
		    .detail("FromVersion", epochs.from)
		    .detail("ToVersion", epochs.to)
		    .detail("AtVersion", epochs.at)
		    .detail("RestoredVersion", epochs.restored)
		    .detail("StorageVersion", data->storageVersion());
		ASSERT(epochs.to >= data->storageVersion());
		DEBUG_KEY_RANGE("Rollback", epochs.to, allKeys, data->thisServerID);
	});
}
void crustacean_storage_updater_report_skipped_rollback(CrustaceanStorageChange* self, CrustaceanEpochs epochs) {
	TraceEvent(SevDebug, "RollbackSkip", self->data->thisServerID)
	    .detail("FromVersion", epochs.from)
	    .detail("ToVersion", epochs.to)
	    .detail("AtVersion", epochs.at)
	    .detail("RestoredVersion", epochs.restored)
	    .detail("StorageVersion", self->data->storageVersion());
}
void crustacean_storage_updater_end_epoch(CrustaceanStorageChange* self, CrustaceanEpochs epochs) {
	StorageServer* data = self->data;
	for (auto& it : data->uidChangeFeed) {
		if (!it.second->removing && epochs.at < it.second->stopVersion) {
			auto& mutations = it.second->mutations;
			mutations.push_back(EncryptedMutationsAndVersionRef(epochs.at, epochs.to));
			mutations.back().mutations.push_back_deep(mutations.back().arena(), self->mutation);
			data->currentChangeFeeds.insert(it.first);
		}
	}
	data->recoveryVersionSkips.emplace_back(epochs.to, epochs.at - epochs.to);
}
void crustacean_storage_updater_report_kill(CrustaceanStorageChange* self) {
	TraceEvent("StorageServerWorkerRemoved", self->data->thisServerID).detail("Reason", "KillStorage");
}
uint32_t crustacean_storage_updater_tag_owner(CrustaceanStorageChange* self) {
	StorageServer* data = self->data;
	const UID owner = decodeServerTagKey(self->subject());
	const Optional<UID> partner = data->isTss() ? data->tssPairID : data->ssPairID;
	return owner == data->thisServerID ? 0 : partner.present() && owner == partner.get() ? 1 : 2;
}
void crustacean_storage_updater_report_lost_tag(CrustaceanStorageChange* self) {
	StorageServer* data = self->data;
	TraceEvent("StorageServerWorkerRemoved", data->thisServerID)
	    .detail("Reason", "ServerTag")
	    .detail("MutationType", getTypeString(self->mutation.type))
	    .detail("TagMatches", decodeServerTagKey(self->subject()) == data->thisServerID)
	    .detail("IsTSS", data->isTss());
}
void crustacean_storage_updater_reboot_after(CrustaceanStorageChange* self, int64_t version) {
	StorageServer* data = self->data;
	data->rebootAfterDurableVersion = version;
	TraceEvent("RebootWhenDurableSet", data->thisServerID)
	    .detail("DurableVersion", data->durableVersion.get())
	    .detail("RebootAfterDurableVersion", data->rebootAfterDurableVersion);
}
void crustacean_storage_updater_change_locality(CrustaceanStorageChange* self) {
	self->data->primaryLocality = BinaryReader::fromStringRef<int8_t>(self->mutation.param2, Unversioned());
	self->record(self->latest(), MutationRef(MutationRef::SetValue, persistPrimaryLocality, self->mutation.param2));
}
CrustaceanOutcome crustacean_storage_updater_insert_tenant(CrustaceanStorageChange* self, int64_t version) {
	return attempted(
	    [&] { self->data->insertTenant(TenantMapEntry::decode(self->mutation.param2), version, true); });
}
CrustaceanOutcome crustacean_storage_updater_clear_tenants(CrustaceanStorageChange* self, int64_t version) {
	return attempted([&] {
		self->data->clearTenants(self->mutation.param1.removePrefix(TenantMetadata::tenantMapPrivatePrefix()),
		                         self->mutation.param2.removePrefix(TenantMetadata::tenantMapPrivatePrefix()),
		                         version);
	});
}
CrustaceanOutcome crustacean_storage_updater_expect_itself(CrustaceanStorageChange* self) {
	return attempted([&] {
		const KeyRef subject = self->subject();
		const UID id = self->data->isTss() ? decodeTssQuarantineKey(subject)
		                                   : TupleCodec<UID>::unpack(subject.removePrefix(tssMappingKeys.begin));
		ASSERT(id == self->data->thisServerID);
	});
}
CrustaceanOutcome crustacean_storage_updater_join_partner(CrustaceanStorageChange* self) {
	return attempted([&] {
		const UID partner = TupleCodec<UID>::unpack(self->mutation.param2);
		self->data->setSSWithTssPair(partner);
		self->record(
		    self->latest(),
		    MutationRef(MutationRef::SetValue, persistSSPairID, BinaryWriter::toValue(partner, Unversioned())));
	});
}
void crustacean_storage_updater_leave_partner(CrustaceanStorageChange* self) {
	self->data->clearSSWithTssPair();
	self->recordClear(self->latest(), persistSSPairID, keyAfter(persistSSPairID));
}
void crustacean_storage_updater_start_quarantine(CrustaceanStorageChange* self) {
	TraceEvent(SevWarn, "TSSQuarantineStart", self->data->thisServerID).log();
	self->data->startTssQuarantine();
}
void crustacean_storage_updater_report_quarantine_end(CrustaceanStorageChange* self) {
	TraceEvent(SevWarn, "TSSQuarantineStop", self->data->thisServerID).log();
	TraceEvent("StorageServerWorkerRemoved", self->data->thisServerID).detail("Reason", "TSSQuarantineStop");
}
CrustaceanOutcome crustacean_storage_updater_construct_data(CrustaceanStorageChange* self) {
	return attempted([&] {
		ASSERT(SERVER_KNOBS->GENERATE_DATA_ENABLED);
		uint64_t valSize, keyCount, seed;
		Standalone<StringRef> prefix;
		std::tie(prefix, valSize, keyCount, seed) = decodeConstructKeys(self->mutation.param2);
		ASSERT(prefix.size() > 0 && keyCount < UINT16_MAX && valSize < CLIENT_KNOBS->VALUE_SIZE_LIMIT);
		std::string key;
		std::vector<uint8_t> value(valSize);
		const auto isServed = [&] {
			auto shard = self->data->shards.rangeContaining(StringRef(key)).value();
			return shard && (shard->adding || shard->moveInShard || shard->readWrite);
		};
		const auto advance = [&](uint32_t number) {
			key = prefix.toString() + std::string(number / 0xff, '\0') + char(number % 0xff);
			deterministicRandom()->randomBytes(value.data(), valSize);
		};
		setThreadLocalDeterministicRandomSeed(seed);
		for (uint32_t number = 1; number <= keyCount && (advance(number), isServed()); ++number) {
			self->data->constructedData.emplace_back(Standalone<StringRef>(StringRef(key)),
			                                         Standalone<StringRef>(StringRef(value.data(), valSize)));
		}
		TraceEvent(SevDebug, "ConstructDataBuilder")
		    .detail("Prefix", prefix)
		    .detail("KeyCount", keyCount)
		    .detail("ValSize", valSize)
		    .detail("Seed", seed);
	});
}
}

class StorageUpdater {
public:
	StorageUpdater() : StorageUpdater(invalidVersion, invalidVersion) {}
	StorageUpdater(Version from, Version restored)
	  : updater(crustacean_storage_updater_open(from, restored), crustacean_storage_updater_close) {}

	void applyMutation(StorageServer* data,
	                   MutationRef const& mutation,
	                   MutationRefAndCipherKeys const& encrypted,
	                   Version version,
	                   bool fetched) {
		CrustaceanStorageChange change(data, mutation, encrypted, fetched);
		const uint32_t kind = mutation.type == MutationRef::SetValue     ? 0
		                      : mutation.type == MutationRef::ClearRange ? 1
		                                                                 : 2;
		demand(crustacean_storage_updater_change(
		    updater.get(), &change, { kind, toCrustacean(mutation.param1), toCrustacean(mutation.param2) }, version));
		if (data->otherError.getFuture().isReady()) {
			data->otherError.getFuture().get();
		}
	}
	Version version() const { return crustacean_storage_updater_version(updater.get()); }

private:
	std::unique_ptr<CrustaceanUpdater, void (*)(CrustaceanUpdater*)> updater;
};
