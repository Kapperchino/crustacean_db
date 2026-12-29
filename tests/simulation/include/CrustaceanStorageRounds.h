#pragma once
#include "CrustaceanFlow.h"

struct CrustaceanStorageRoundTuning {
	int64_t commitBytes;
	uint64_t rememberedCommits;
	double commitReports, engineReports;
	uint32_t sharesBudget, reportsLateCommits, reportsLateEngineWork;
};
struct CrustaceanStorageRoundVersions {
	int64_t oldest, durable, desired, rebootsAfter;
};
struct CrustaceanStorageRoundWritten {
	int64_t reached, left;
	uint32_t complete;
};
struct CrustaceanStorageRoundFeed {
	int64_t fetched, durablyFetched, stored, cleanedAt;
	uint32_t known, leaving, cleaned;
};
enum class CrustaceanStorageErrand : uint32_t { Checkpoint, Removal, Addition };

class CrustaceanStorageRounds : NonCopyable {
public:
	explicit CrustaceanStorageRounds(StorageServer* data) : data(data) {}

	ChangeFeedInfo* feed(size_t index) {
		auto found = data->uidChangeFeed.find(feeds[index]);
		return found == data->uidChangeFeed.end() ? nullptr : found->second.getPtr();
	}

	StorageServer* const data;
	Future<Void> rest = Void();
	Promise<Void> round;
	std::vector<Key> feeds;
	Future<Void> durable;
};

extern "C" {
void crustacean_storage_rounds_drop(CrustaceanStorageRounds* rounds) {
	delete rounds;
}
CrustaceanStorageRoundTuning crustacean_storage_rounds_tuning(CrustaceanStorageRounds*) {
	return { int64_t(SERVER_KNOBS->STORAGE_COMMIT_BYTES),
		     uint64_t(SERVER_KNOBS->LOGGING_RECENT_STORAGE_COMMIT_SIZE),
		     SERVER_KNOBS->LOGGING_COMPLETE_STORAGE_COMMIT_PROBABILITY,
		     SERVER_KNOBS->LOGGING_ROCKSDB_BG_WORK_PROBABILITY,
		     uint32_t(SERVER_KNOBS->STORAGE_FETCH_KEYS_USE_COMMIT_BUDGET),
		     uint32_t(SERVER_KNOBS->LOGGING_STORAGE_COMMIT_WHEN_IO_TIMEOUT),
		     uint32_t(SERVER_KNOBS->LOGGING_ROCKSDB_BG_WORK_WHEN_IO_TIMEOUT) };
}
CrustaceanStorageRoundVersions crustacean_storage_rounds_versions(CrustaceanStorageRounds* rounds) {
	StorageServer* data = rounds->data;
	return { data->storageVersion(),
		     data->durableVersion.get(),
		     data->desiredOldestVersion.get(),
		     data->rebootAfterDurableVersion };
}
double crustacean_storage_rounds_disabled_until(CrustaceanStorageRounds* rounds) {
	return g_network->isSimulated()
	           ? g_simulator->checkDisabled(format("%s/updateStorage", rounds->data->thisServerID.toString().c_str()))
	           : 0;
}
uint32_t crustacean_storage_rounds_budget_used(CrustaceanStorageRounds* rounds) {
	return rounds->data->fetchKeysBudgetUsed.get();
}
void crustacean_storage_rounds_grant(CrustaceanStorageRounds* rounds, int64_t bytes) {
	StorageServer* data = rounds->data;
	data->fetchKeysBytesBudget += bytes;
	data->fetchKeysBudgetUsed.set(data->fetchKeysBytesBudget <= 0);
}
void crustacean_storage_rounds_renew_budget(CrustaceanStorageRounds* rounds) {
	StorageServer* data = rounds->data;
	data->fetchKeysBytesBudget =
	    data->shardAware ? SERVER_KNOBS->STORAGE_ROCKSDB_FETCH_BYTES : SERVER_KNOBS->STORAGE_FETCH_BYTES;
	data->fetchKeysBudgetUsed.set(false);
}
CrustaceanOperation* crustacean_storage_rounds_needed(CrustaceanStorageRounds* rounds, int64_t version) {
	StorageServer* data = rounds->data;
	return awaited(data->desiredOldestVersion.whenAtLeast(version) || data->fetchKeysBudgetUsed.onChange());
}
CrustaceanOperation* crustacean_storage_rounds_rested(CrustaceanStorageRounds* rounds) {
	return awaited(rounds->rest || rounds->data->fetchKeysBudgetUsed.onChange());
}
void crustacean_storage_rounds_rest(CrustaceanStorageRounds* rounds, uint32_t untilNextCommit) {
	rounds->rest = untilNextCommit ? delay(SERVER_KNOBS->STORAGE_COMMIT_INTERVAL, TaskPriority::UpdateStorage) : Void();
}

void crustacean_storage_rounds_open(CrustaceanStorageRounds* rounds) {
	rounds->round = Promise<Void>();
	rounds->data->durableInProgress = rounds->round.getFuture();
}
void crustacean_storage_rounds_close(CrustaceanStorageRounds* rounds, CrustaceanOutcome outcome) {
	if (outcome.state == CrustaceanState::Failed) {
		rounds->round.sendError(toError(outcome));
	} else {
		rounds->round.send(Void());
	}
}

void crustacean_storage_rounds_drop_stale_checkpoints(CrustaceanStorageRounds* rounds, int64_t version) {
	StorageServer* data = rounds->data;
	while (!data->pendingCheckpoints.empty() && data->pendingCheckpoints.begin()->first <= version) {
		for (auto& checkpoint : data->pendingCheckpoints.begin()->second) {
			data->actors.add(deleteCheckpointQ(data, version, checkpoint));
			TraceEvent(SevWarnAlways, "StorageStaleCheckpointRequest", data->thisServerID)
			    .detail("PendingCheckpoint", checkpoint.toString())
			    .detail("DurableVersion", version);
		}
		data->pendingCheckpoints.erase(data->pendingCheckpoints.begin());
	}
}
int64_t crustacean_storage_rounds_next(CrustaceanStorageRounds* rounds, CrustaceanStorageErrand errand) {
	StorageServer* data = rounds->data;
	auto first = [](auto const& pending) { return pending.empty() ? invalidVersion : pending.begin()->first; };
	switch (errand) {
	case CrustaceanStorageErrand::Checkpoint:
		return first(data->pendingCheckpoints);
	case CrustaceanStorageErrand::Removal:
		return first(data->pendingRemoveRanges);
	case CrustaceanStorageErrand::Addition:
		return first(data->pendingAddRanges);
	}
	UNREACHABLE();
}
CrustaceanOperation* crustacean_storage_rounds_add_ranges(CrustaceanStorageRounds* rounds) {
	StorageServer* data = rounds->data;
	auto const& [version, shards] = *data->pendingAddRanges.begin();
	ASSERT(!shards.empty());
	TraceEvent(SevVerbose, "SSAddKVSRangeBegin", data->thisServerID)
	    .detail("Version", version)
	    .detail("DurableVersion", data->durableVersion.get())
	    .detail("NewRanges", describe(shards));
	std::vector<Future<Void>> added;
	for (const auto& shard : shards) {
		TraceEvent(SevInfo, "SSAddKVSRange", data->thisServerID)
		    .detail("Range", shard.range)
		    .detail("PhysicalShardID", shard.shardId);
		added.push_back(data->storage.addRange(shard.range, shard.shardId));
	}
	return awaited(waitForAll(added));
}
void crustacean_storage_rounds_map_added(CrustaceanStorageRounds* rounds) {
	StorageServer* data = rounds->data;
	for (const auto& shard : data->pendingAddRanges.begin()->second) {
		data->storage.persistRangeMapping(shard.range, true);
	}
	data->pendingAddRanges.erase(data->pendingAddRanges.begin());
}
void crustacean_storage_rounds_unmap_removed(CrustaceanStorageRounds* rounds) {
	StorageServer* data = rounds->data;
	for (const auto& range : data->pendingRemoveRanges.begin()->second) {
		data->storage.persistRangeMapping(range, false);
	}
}
void crustacean_storage_rounds_remove_ranges(CrustaceanStorageRounds* rounds) {
	StorageServer* data = rounds->data;
	for (const auto& range : data->pendingRemoveRanges.begin()->second) {
		data->storage.removeRange(range);
	}
	data->pendingRemoveRanges.erase(data->pendingRemoveRanges.begin());
}
CrustaceanOperation* crustacean_storage_rounds_create_checkpoints(CrustaceanStorageRounds* rounds) {
	StorageServer* data = rounds->data;
	std::vector<Future<Void>> created;
	for (auto& checkpoint : data->pendingCheckpoints.begin()->second) {
		created.push_back(createCheckpoint(data, checkpoint));
	}
	return awaited(waitForAll(created));
}
void crustacean_storage_rounds_forget_checkpoints(CrustaceanStorageRounds* rounds) {
	StorageServer* data = rounds->data;
	data->pendingCheckpoints.erase(data->pendingCheckpoints.begin());
}

CrustaceanStorageRoundWritten crustacean_storage_rounds_write(CrustaceanStorageRounds* rounds,
                                                              int64_t after,
                                                              int64_t until,
                                                              int64_t left,
                                                              uint32_t unlimited) {
	bool complete =
	    rounds->data->storage.makeVersionMutationsDurable(after, until, left, UnlimitedCommitBytes(unlimited != 0));
	return { after, left, uint32_t(complete) };
}
CrustaceanOperation* crustacean_storage_rounds_forget(CrustaceanStorageRounds* rounds, int64_t version) {
	StorageServer* data = rounds->data;
	if (data->tenantMap.getLatestVersion() < version) {
		data->tenantMap.createNewVersion(version);
	}
	Future<Void> forgotten = data->mutableData().forgetVersionsBeforeAsync(version, TaskPriority::UpdateStorage) &&
	                         data->tenantMap.forgetVersionsBeforeAsync(version, TaskPriority::UpdateStorage);
	data->oldestVersion.set(version);
	return awaited(forgotten);
}
void crustacean_storage_rounds_write_moved(CrustaceanStorageRounds* rounds, int64_t after, int64_t until) {
	StorageServer* data = rounds->data;
	std::vector<CrustaceanRecentUpdate> recent;
	crustacean_moves_recent(data->moveInShards.moves,
	                        { &recent, [](void* recent, CrustaceanRecentUpdate update) {
		                         static_cast<std::vector<CrustaceanRecentUpdate>*>(recent)->push_back(update);
	                         } });
	for (const auto& [moving, update] : recent) {
		if (after < update->version && update->version <= until) {
			const MoveInShardMetaData meta = metaOf(moving);
			TraceEvent(SevDebug, "MoveInUpdatesPersist", meta.id)
			    .detail("MoveInShard", meta.toString())
			    .detail("Version", update->version)
			    .detail("Mutations", update->mutations.size());
			data->storage.writeKeyValue(KeyValueRef(persistUpdatesKey(meta.id, update->version),
			                                        BinaryWriter::toValue<VerUpdateRef>(*update, IncludeVersion())));
		}
	}
}
void crustacean_storage_rounds_record(CrustaceanStorageRounds* rounds, int64_t version) {
	rounds->data->storage.makeVersionDurable(version);
}

size_t crustacean_storage_rounds_changed_feeds(CrustaceanStorageRounds* rounds, int64_t version) {
	StorageServer* data = rounds->data;
	std::set<Key> changed = std::move(data->fetchingChangeFeeds);
	data->fetchingChangeFeeds.clear();
	while (!data->changeFeedVersions.empty() && data->changeFeedVersions.front().second <= version) {
		auto const& feeds = data->changeFeedVersions.front().first;
		changed.insert(feeds.begin(), feeds.end());
		data->changeFeedVersions.pop_front();
	}
	rounds->feeds.assign(changed.begin(), changed.end());
	return rounds->feeds.size();
}
CrustaceanStorageRoundFeed crustacean_storage_rounds_feed(CrustaceanStorageRounds* rounds, size_t index) {
	const ChangeFeedInfo* feed = rounds->feed(index);
	if (!feed) {
		return {};
	}
	auto cleaned = rounds->data->changeFeedCleanupDurable.find(feed->id);
	bool isCleaned = cleaned != rounds->data->changeFeedCleanupDurable.end();
	return { feed->fetchVersion, feed->durableFetchVersion.get(), feed->storageVersion,
		     isCleaned ? cleaned->second : invalidVersion, 1, uint32_t(feed->removing), uint32_t(isCleaned) };
}
size_t crustacean_storage_rounds_write_feed(CrustaceanStorageRounds* rounds,
                                            size_t index,
                                            int64_t after,
                                            int64_t until) {
	ChangeFeedInfo* feed = rounds->feed(index);
	size_t written = 0;
	for (auto& it : feed->mutations) {
		if (it.version > after && it.version > until) {
			break;
		}
		if (it.version > after) {
			rounds->data->storage.writeKeyValue(
			    KeyValueRef(changeFeedDurableKey(feed->id, it.version),
			                changeFeedDurableValue(it.encrypted.present() ? it.encrypted.get() : it.mutations,
			                                       it.knownCommittedVersion)));
			ASSERT(it.version >= feed->storageVersion);
			feed->storageVersion = it.version;
			++written;
		}
	}
	return written;
}
void crustacean_storage_rounds_feed_reached(CrustaceanStorageRounds* rounds, size_t index, int64_t version) {
	rounds->feed(index)->storageVersion = version;
}
void crustacean_storage_rounds_fetch_continues(CrustaceanStorageRounds* rounds, size_t index) {
	rounds->data->fetchingChangeFeeds.insert(rounds->feeds[index]);
}
void crustacean_storage_rounds_trim_feed(CrustaceanStorageRounds* rounds, size_t index, int64_t version) {
	ChangeFeedInfo* feed = rounds->feed(index);
	while (!feed->mutations.empty() && feed->mutations.front().version < version) {
		feed->mutations.pop_front();
	}
	ASSERT(feed->storageVersion >= feed->durableVersion);
	feed->durableVersion = feed->storageVersion;
}
void crustacean_storage_rounds_feed_durably_fetched(CrustaceanStorageRounds* rounds, size_t index, int64_t version) {
	rounds->feed(index)->durableFetchVersion.set(version);
}
void crustacean_storage_rounds_feed_fetch_ended(CrustaceanStorageRounds* rounds, size_t index) {
	rounds->feed(index)->fetchVersion = invalidVersion;
}
void crustacean_storage_rounds_drop_cleaned_feeds(CrustaceanStorageRounds* rounds, int64_t version) {
	StorageServer* data = rounds->data;
	auto cleaned = data->changeFeedCleanupDurable.begin();
	while (cleaned != data->changeFeedCleanupDurable.end()) {
		if (cleaned->second > version) {
			++cleaned;
			continue;
		}
		auto feed = data->uidChangeFeed.find(cleaned->first);
		ASSERT(feed != data->uidChangeFeed.end());
		if (feed->second->removing) {
			for (auto& range : data->keyChangeFeed.modify(feed->second->range)) {
				auto& sharing = range->value();
				for (int i = 0; i < sharing.size(); i++) {
					if (sharing[i]->id == cleaned->first) {
						swapAndPop(&sharing, i--);
					}
				}
			}
			data->keyChangeFeed.coalesce(feed->second->range.contents());
			data->uidChangeFeed.erase(feed);
		} else {
			CODE_PROBE(true, "Feed re-fetched after remove");
		}
		cleaned = data->changeFeedCleanupDurable.erase(cleaned);
	}
}
void crustacean_storage_rounds_count_feed_mutations(CrustaceanStorageRounds* rounds, size_t count) {
	rounds->data->counters.changeFeedMutationsDurable += count;
}

int64_t crustacean_storage_rounds_written(CrustaceanStorageRounds* rounds, double seconds, int64_t version) {
	StorageServer* data = rounds->data;
	const int64_t fetched = data->fetchKeysTotalCommitBytes;
	data->storageUpdatesDurableLatencyHistogram->sampleSeconds(seconds);
	data->fetchKeysHistograms.bytesPerCommit->sample(fetched);
	data->fetchKeysTotalCommitBytes = 0;
	debug_advanceMaxCommittedVersion(data->thisServerID, version);
	return fetched;
}
CrustaceanOperation* crustacean_storage_rounds_can_commit(CrustaceanStorageRounds* rounds) {
	return awaited(rounds->data->storage.canCommit());
}
int64_t crustacean_storage_rounds_commit(CrustaceanStorageRounds* rounds) {
	StorageServer* data = rounds->data;
	rounds->durable = data->storage.commit();
	++data->counters.kvCommits;
	return data->counters.kvCommits.getValue();
}
CrustaceanOperation* crustacean_storage_rounds_committed(CrustaceanStorageRounds* rounds) {
	return awaited(ioTimeoutError(rounds->durable, SERVER_KNOBS->MAX_STORAGE_COMMIT_TIME, "StorageCommit"));
}
int64_t crustacean_storage_rounds_fetched_bytes(CrustaceanStorageRounds* rounds) {
	return rounds->data->fetchKeysTotalCommitBytes;
}
uint32_t crustacean_storage_rounds_reports_engine_work(CrustaceanStorageRounds* rounds) {
	return rounds->data->storage.getKeyValueStoreType() == KeyValueStoreType::SSD_SHARDED_ROCKSDB;
}
void crustacean_storage_rounds_report_engine_work(CrustaceanStorageRounds* rounds, const char* reason) {
	rounds->data->storage.logRecentRocksDBBackgroundWorkStats(rounds->data->thisServerID, reason);
}
void crustacean_storage_rounds_commit_took(CrustaceanStorageRounds* rounds, double seconds) {
	StorageServer* data = rounds->data;
	data->storageCommitLatencyHistogram->sampleSeconds(seconds);
	debug_advanceMinCommittedVersion(data->thisServerID, data->storageMinRecoverVersion);
}

CrustaceanOperation* crustacean_storage_rounds_lock(CrustaceanStorageRounds* rounds) {
	return awaited(rounds->data->durableVersionLock.take());
}
void crustacean_storage_rounds_unlock(CrustaceanStorageRounds* rounds) {
	rounds->data->durableVersionLock.release();
}
void crustacean_storage_rounds_release_log(CrustaceanStorageRounds* rounds) {
	rounds->data->popVersion(rounds->data->storageMinRecoverVersion + 1);
}
uint32_t crustacean_storage_rounds_advance(CrustaceanStorageRounds* rounds, int64_t version) {
	return changeDurableVersion(rounds->data, version);
}
void crustacean_storage_rounds_advancing_took(CrustaceanStorageRounds* rounds, double seconds) {
	rounds->data->ssDurableVersionUpdateLatencyHistogram->sampleSeconds(seconds);
}

uint64_t crustacean_storage_rounds_run(CrustaceanStorageRounds*, const uint64_t server[2], CrustaceanCompletion);
}

Future<Void> updateStorage(StorageServer* data) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_rounds_run(new CrustaceanStorageRounds(data), server, completion);
	});
}
