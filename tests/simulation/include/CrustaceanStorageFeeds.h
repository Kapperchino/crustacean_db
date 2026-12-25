#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanIncoming.h"
#include "CrustaceanStorageFeedTypes.h"

struct CrustaceanFeedLocal {
	int64_t emptied, fetched, durablyFetched;
	uint32_t leaving;
};
struct CrustaceanFeedCopied {
	int64_t first, last, versions;
};
struct CrustaceanFeedListed {
	int64_t emptied, stopped, described;
	uint32_t present;
};
struct CrustaceanFeedKnown {
	int64_t emptied, stopped;
	uint32_t leaving, destroyed, present;
};
struct CrustaceanFeedMissing {
	int64_t leftAt, surveyedAt;
	uint32_t present;
};

inline Value crustaceanFeedDescription(ChangeFeedInfo const& feed, KeyRangeRef range) {
	return changeFeedSSValue(range, feed.emptyVersion + 1, feed.stopVersion, feed.metadataVersion);
}
inline void crustaceanDropPopped(ChangeFeedInfo& feed) {
	while (!feed.mutations.empty() && feed.mutations.front().version <= feed.emptyVersion) {
		feed.mutations.pop_front();
	}
}
inline void crustaceanLogDestroyedFeed(StorageServer* data, Key const& id, Version version) {
	Key description = id.withPrefix(persistChangeFeedKeys.begin);
	auto&& log = data->addVersionToMutationLog(version);
	data->addMutationToMutationLog(log, MutationRef(MutationRef::ClearRange, description, keyAfter(description)));
	++data->counters.kvSystemClearRanges;
	data->addMutationToMutationLog(
	    log,
	    MutationRef(MutationRef::ClearRange, changeFeedDurableKey(id, 0), changeFeedDurableKey(id, version)));
	++data->counters.kvSystemClearRanges;
}
inline void crustaceanExpectDestroyed(Key const& id) {
	if (g_network->isSimulated() && !g_simulator->restarted) {
		ASSERT(g_simulator->validationData.allDestroyedChangeFeedIDs.count(id.toString()));
	}
}

class CrustaceanFeedCopy : NonCopyable {
public:
	CrustaceanFeedCopy(StorageServer* data,
	                   Reference<ChangeFeedInfo> feed,
	                   Version begin,
	                   Version end,
	                   ReadOptions options)
	  : data(data), feed(feed), id(feed->id), range(feed->range), begin(std::max(begin, feed->emptyVersion + 1)),
	    end(end), options(options) {}

	StorageServer* const data;
	const Reference<ChangeFeedInfo> feed;
	const Key id;
	const KeyRange range;
	const Version begin, end;
	const ReadOptions options;
	FlowLock::Releaser turn;
	Reference<ChangeFeedData> results;
	Future<Void> stream;
	Standalone<VectorRef<MutationsAndVersionRef>> batch;
};

extern "C" {
void crustacean_storage_feed_copy_drop(CrustaceanFeedCopy* self) {
	delete self;
}
CrustaceanFeedExtent crustacean_storage_feed_copy_wanted(CrustaceanFeedCopy* self) {
	return { self->begin, self->end };
}
CrustaceanFeedLocal crustacean_storage_feed_copy_local(CrustaceanFeedCopy* self) {
	return { self->feed->emptyVersion,
		     self->feed->fetchVersion,
		     self->feed->durableFetchVersion.get(),
		     self->feed->removing };
}
CrustaceanOperation* crustacean_storage_feed_copy_lock(CrustaceanFeedCopy* self) {
	return awaited(self->feed->fetchLock.take());
}
void crustacean_storage_feed_copy_hold_lock(CrustaceanFeedCopy* self) {
	self->turn = FlowLock::Releaser(self->feed->fetchLock);
}
CrustaceanOperation* crustacean_storage_feed_copy_durably_fetched(CrustaceanFeedCopy* self, int64_t version) {
	return awaited(self->feed->durableFetchVersion.whenAtLeast(version));
}
void crustacean_storage_feed_copy_report_nothing(CrustaceanFeedCopy* self, int64_t start) {
	CODE_PROBE(true, "Change Feed popped before fetch");
	TraceEvent(SevDebug, "FetchChangeFeedNoOp", self->data->thisServerID)
	    .detail("FeedID", self->id)
	    .detail("Range", self->range)
	    .detail("StartVersion", start)
	    .detail("EndVersion", self->end)
	    .detail("Removing", self->feed->removing);
}
void crustacean_storage_feed_copy_open(CrustaceanFeedCopy* self, int64_t start) {
	self->results = makeReference<ChangeFeedData>();
	self->stream = self->data->cx->getChangeFeedStream(self->results,
	                                                   self->id,
	                                                   start,
	                                                   self->end,
	                                                   self->range,
	                                                   SERVER_KNOBS->CHANGEFEEDSTREAM_LIMIT_BYTES,
	                                                   true,
	                                                   self->options,
	                                                   true);
}
CrustaceanOperation* crustacean_storage_feed_copy_reached(CrustaceanFeedCopy* self, int64_t version) {
	return awaited(self->data->version.whenAtLeast(version));
}
uint32_t crustacean_storage_feed_copy_budget(CrustaceanFeedCopy* self) {
	return self->data->fetchKeysBudgetUsed.get();
}
CrustaceanOperation* crustacean_storage_feed_copy_budget_changed(CrustaceanFeedCopy* self) {
	return awaited(self->data->fetchKeysBudgetUsed.onChange());
}
CrustaceanOperation* crustacean_storage_feed_copy_next_batch(CrustaceanFeedCopy* self) {
	using Batch = Standalone<VectorRef<MutationsAndVersionRef>>;
	return new CrustaceanIncoming<Batch, Batch>(self->results->mutations.getFuture(),
	                                     self->batch,
	                                     [](Batch const& batch) { return uint64_t(batch.size()); });
}
int64_t crustacean_storage_feed_copy_batch_version(CrustaceanFeedCopy* self, size_t index) {
	return self->batch[index].version;
}
int64_t crustacean_storage_feed_copy_popped(CrustaceanFeedCopy* self) {
	return self->results->popVersion;
}
void crustacean_storage_feed_copy_pop(CrustaceanFeedCopy* self) {
	CODE_PROBE(true, "CF fetched updated popped version from src SS");
	StorageServer* data = self->data;
	ChangeFeedInfo& feed = *self->feed;
	const Version popped = self->results->popVersion;
	feed.emptyVersion = popped - 1;
	crustaceanDropPopped(feed);
	auto&& log = data->addVersionToMutationLog(data->data().getLatestVersion());
	data->addMutationToMutationLog(log,
	                               MutationRef(MutationRef::SetValue,
	                                           persistChangeFeedKeys.begin.toString() + feed.id.toString(),
	                                           crustaceanFeedDescription(feed, feed.range)));
	data->addMutationToMutationLog(log,
	                               MutationRef(MutationRef::ClearRange,
	                                           changeFeedDurableKey(feed.id, 0),
	                                           changeFeedDurableKey(feed.id, popped)));
	++data->counters.kvSystemClearRanges;
}
void crustacean_storage_feed_copy_write(CrustaceanFeedCopy* self, size_t index) {
	StorageServer* data = self->data;
	auto& versioned = self->batch[index];
	ASSERT(versioned.version <= data->version.get());
	if (MUTATION_TRACKING_ENABLED) {
		for (auto& m : versioned.mutations) {
			DEBUG_MUTATION("ChangeFeedWriteMove", versioned.version, m, data->thisServerID)
			    .detail("Range", self->range)
			    .detail("ChangeFeedID", self->id);
		}
	}
	data->storage.writeKeyValue(
	    KeyValueRef(changeFeedDurableKey(self->id, versioned.version),
	                changeFeedDurableValue(versioned.mutations, versioned.knownCommittedVersion)));
	++data->counters.kvSystemClearRanges;
	self->feed->fetchVersion = std::max(self->feed->fetchVersion, versioned.version);
}
void crustacean_storage_feed_copy_skip(CrustaceanFeedCopy* self, size_t index) {
	auto& versioned = self->batch[index];
	ASSERT(versioned.version <= self->data->version.get());
	CODE_PROBE(true, "Change feed ignoring write on move because it was popped concurrently");
	if (MUTATION_TRACKING_ENABLED) {
		for (auto& m : versioned.mutations) {
			DEBUG_MUTATION("ChangeFeedWriteMoveIgnore", versioned.version, m, self->data->thisServerID)
			    .detail("Range", self->range)
			    .detail("ChangeFeedID", self->id)
			    .detail("EmptyVersion", self->feed->emptyVersion);
		}
	}
}
void crustacean_storage_feed_copy_clear_written(CrustaceanFeedCopy* self, CrustaceanFeedExtent extent) {
	self->data->storage.clearRange(
	    KeyRangeRef(changeFeedDurableKey(self->id, extent.begin), changeFeedDurableKey(self->id, extent.end)));
	++self->data->counters.kvSystemClearRanges;
}
void crustacean_storage_feed_copy_clear_logged(CrustaceanFeedCopy* self, CrustaceanFeedExtent extent) {
	CODE_PROBE(true, "Change feed cleaning up popped data after move");
	StorageServer* data = self->data;
	auto&& log = data->addVersionToMutationLog(data->data().getLatestVersion());
	data->addMutationToMutationLog(log,
	                               MutationRef(MutationRef::ClearRange,
	                                           changeFeedDurableKey(self->id, extent.begin),
	                                           changeFeedDurableKey(self->id, extent.end)));
	++data->counters.kvSystemClearRanges;
}
void crustacean_storage_feed_copy_count_batch(CrustaceanFeedCopy* self) {
	StorageServer* data = self->data;
	const int64_t bytes = self->batch.expectedSize();
	data->fetchingChangeFeeds.insert(self->id);
	data->counters.feedBytesFetched += bytes;
	data->fetchKeysBytesBudget -= bytes;
	data->fetchKeysBudgetUsed.set(data->fetchKeysBytesBudget <= 0);
}
void crustacean_storage_feed_copy_report_failure(CrustaceanFeedCopy* self, CrustaceanOutcome outcome) {
	TraceEvent(SevDebug, "FetchChangeFeedError", self->data->thisServerID)
	    .errorUnsuppressed(toError(outcome))
	    .detail("FeedID", self->id)
	    .detail("Range", self->range)
	    .detail("EndVersion", self->end)
	    .detail("Removing", self->feed->removing)
	    .detail("Destroyed", self->feed->destroyed);
}
void crustacean_storage_feed_copy_report(CrustaceanFeedCopy* self, int64_t start, CrustaceanFeedCopied copied) {
	TraceEvent(SevDebug, "FetchChangeFeedDone", self->data->thisServerID)
	    .detail("FeedID", self->id)
	    .detail("Range", self->range)
	    .detail("StartVersion", start)
	    .detail("EndVersion", self->end)
	    .detail("EmptyVersion", self->feed->emptyVersion)
	    .detail("FirstFetchedVersion", copied.first)
	    .detail("LastFetchedVersion", copied.last)
	    .detail("VersionsFetched", copied.versions)
	    .detail("Removed", self->feed->removing);
}
uint64_t crustacean_storage_feed_copy_run(CrustaceanFeedCopy*, const uint64_t server[2], CrustaceanCompletion);
}

class CrustaceanFeedPursuit : NonCopyable {
public:
	CrustaceanFeedPursuit(StorageServer* data,
	                      Reference<ChangeFeedInfo> feed,
	                      Version begin,
	                      Version end,
	                      ReadOptions options)
	  : data(data), feed(feed), begin(begin), end(end), options(options) {}

	StorageServer* const data;
	const Reference<ChangeFeedInfo> feed;
	const Version begin, end;
	const ReadOptions options;
};

extern "C" {
void crustacean_storage_feed_pursuit_drop(CrustaceanFeedPursuit* self) {
	delete self;
}
CrustaceanFeedExtent crustacean_storage_feed_pursuit_wanted(CrustaceanFeedPursuit* self) {
	return { self->begin, self->end };
}
void crustacean_storage_feed_pursuit_announce(CrustaceanFeedPursuit* self) {
	TraceEvent(SevDebug, "FetchChangeFeed", self->data->thisServerID)
	    .detail("FeedID", self->feed->id)
	    .detail("Range", self->feed->range)
	    .detail("BeginVersion", self->begin)
	    .detail("EndVersion", self->end);
}
int64_t crustacean_storage_feed_pursuit_cleanup(CrustaceanFeedPursuit* self) {
	auto pending = self->data->changeFeedCleanupDurable.find(self->feed->id);
	return pending == self->data->changeFeedCleanupDurable.end() ? invalidVersion : pending->second;
}
void crustacean_storage_feed_pursuit_report_cleanup(CrustaceanFeedPursuit* self, int64_t version) {
	CODE_PROBE(true, "Change feed waiting for dirty previous move to finish");
	TraceEvent(SevDebug, "FetchChangeFeedWaitCleanup", self->data->thisServerID)
	    .detail("FeedID", self->feed->id)
	    .detail("Range", self->feed->range)
	    .detail("CleanupVersion", version)
	    .detail("EmptyVersion", self->feed->emptyVersion)
	    .detail("BeginVersion", self->begin)
	    .detail("EndVersion", self->end);
}
void crustacean_storage_feed_pursuit_report_interruption(CrustaceanFeedPursuit* self) {
	TraceEvent(SevDebug, "FetchChangeFeedCancelledByCleanup", self->data->thisServerID)
	    .detail("FeedID", self->feed->id)
	    .detail("Range", self->feed->range)
	    .detail("BeginVersion", self->begin)
	    .detail("EndVersion", self->end);
}
CrustaceanOperation* crustacean_storage_feed_pursuit_made_durable(CrustaceanFeedPursuit* self, int64_t version) {
	return awaited(self->data->durableVersion.whenAtLeast(version));
}
int64_t crustacean_storage_feed_pursuit_committed(CrustaceanFeedPursuit* self) {
	return self->data->desiredOldestVersion.get();
}
CrustaceanOperation* crustacean_storage_feed_pursuit_reached_commit(CrustaceanFeedPursuit* self, int64_t version) {
	return awaited(self->data->desiredOldestVersion.whenAtLeast(version));
}
CrustaceanOperation* crustacean_storage_feed_pursuit_copy(CrustaceanFeedPursuit* self) {
	const uint64_t server[2] = { self->data->thisServerID.first(), self->data->thisServerID.second() };
	return awaited(CrustaceanActor<Version>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_feed_copy_run(
		    new CrustaceanFeedCopy(self->data, self->feed, self->begin, self->end, self->options), server, completion);
	}));
}
void crustacean_storage_feed_pursuit_note_fetch(CrustaceanFeedPursuit* self) {
	self->data->fetchingChangeFeeds.insert(self->feed->id);
}
void crustacean_storage_feed_pursuit_destroy(CrustaceanFeedPursuit* self) {
	StorageServer* data = self->data;
	ChangeFeedInfo& feed = *self->feed;
	const Version version = data->data().getLatestVersion();
	TraceEvent(SevDebug, "DestroyingChangeFeedFromFetch", data->thisServerID)
	    .detail("FeedID", feed.id)
	    .detail("Range", feed.range)
	    .detail("Version", version);
	crustaceanExpectDestroyed(feed.id);
	crustaceanLogDestroyedFeed(data, feed.id, version);
	feed.destroy(version);
	if (data->uidChangeFeed.count(feed.id)) {
		data->changeFeedCleanupDurable[feed.id] = version;
	}
	for (auto& it : data->changeFeedDestroys) {
		it.second.send(feed.id);
	}
}
uint64_t crustacean_storage_feed_pursuit_run(CrustaceanFeedPursuit*, const uint64_t server[2], CrustaceanCompletion);
}

class CrustaceanFeedSurvey : NonCopyable {
public:
	CrustaceanFeedSurvey(StorageServer* data,
	                     KeyRange keys,
	                     PromiseStream<Key> destroyed,
	                     UID fetch,
	                     std::vector<Key>* selected)
	  : data(data), keys(keys), destroyed(destroyed), fetch(fetch), selected(selected) {}

	auto& entry(size_t index) { return metadata.feeds[index]; }
	ChangeFeedInfo& feed(size_t index) { return *data->uidChangeFeed.at(entry(index).feedId); }

	StorageServer* const data;
	const KeyRange keys;
	PromiseStream<Key> destroyed;
	const UID fetch;
	std::vector<Key>* const selected;
	OverlappingChangeFeedsInfo metadata;
	std::unordered_map<Key, Version> missing;
};

extern "C" {
void crustacean_storage_feed_survey_drop(CrustaceanFeedSurvey* self) {
	delete self;
}
int64_t crustacean_storage_feed_survey_version(CrustaceanFeedSurvey* self) {
	return self->data->version.get();
}
CrustaceanOperation* crustacean_storage_feed_survey_reached(CrustaceanFeedSurvey* self, int64_t version) {
	return awaited(self->data->version.whenAtLeast(version));
}
void crustacean_storage_feed_survey_announce(CrustaceanFeedSurvey* self, int64_t version) {
	TraceEvent(SevDebug, "FetchChangeFeedMetadata", self->data->thisServerID)
	    .detail("Range", self->keys)
	    .detail("FetchVersion", version)
	    .detail("FKID", self->fetch);
}
CrustaceanOperation* crustacean_storage_feed_survey_request(CrustaceanFeedSurvey* self, int64_t version) {
	return awaited(map(self->data->cx->getOverlappingChangeFeeds(self->keys, version),
	                   [self](OverlappingChangeFeedsInfo const& metadata) {
		                   self->metadata = metadata;
		                   return Void();
	                   }));
}
void crustacean_storage_feed_survey_collect_leaving(CrustaceanFeedSurvey* self) {
	auto ranges = self->data->keyChangeFeed.intersectingRanges(self->keys);
	for (auto& r : ranges) {
		for (auto& feed : r.value()) {
			if (feed->removing && !feed->destroyed) {
				self->missing.insert({ feed->id, feed->metadataVersion });
			}
		}
	}
}
CrustaceanOutcome crustacean_storage_feed_survey_drop_destroyed(CrustaceanFeedSurvey* self) {
	return attempted([&] {
		FutureStream<Key> stream = self->destroyed.getFuture();
		auto& feeds = self->metadata.feeds;
		while (stream.isReady()) {
			Key destroyed = stream.pop();
			for (int i = 0; i < feeds.size(); i++) {
				if (feeds[i].feedId == destroyed) {
					self->missing.erase(destroyed);
					swapAndPop(&feeds, i--);
				}
			}
		}
	});
}
CrustaceanFeedListed crustacean_storage_feed_survey_listed(CrustaceanFeedSurvey* self, size_t index) {
	if (index >= self->metadata.feeds.size()) {
		return {};
	}
	auto& entry = self->entry(index);
	return { entry.emptyVersion, entry.stopVersion, entry.feedMetadataVersion, 1 };
}
void crustacean_storage_feed_survey_report(CrustaceanFeedSurvey* self, size_t index, int64_t version) {
	StorageServer* data = self->data;
	auto& entry = self->entry(index);
	auto cleanup = data->changeFeedCleanupDurable.find(entry.feedId);
	const bool cleanupPending = cleanup != data->changeFeedCleanupDurable.end();
	auto existing = data->uidChangeFeed.find(entry.feedId);
	const bool exists = existing != data->uidChangeFeed.end();
	TraceEvent(SevDebug, "FetchedChangeFeedInfo", data->thisServerID)
	    .detail("FeedID", entry.feedId)
	    .detail("Range", entry.range)
	    .detail("FetchVersion", version)
	    .detail("EmptyVersion", entry.emptyVersion)
	    .detail("StopVersion", entry.stopVersion)
	    .detail("FeedMetadataVersion", entry.feedMetadataVersion)
	    .detail("Existing", exists)
	    .detail("ExistingMetadataVersion", exists ? existing->second->metadataVersion : invalidVersion)
	    .detail("CleanupPendingVersion", cleanupPending ? cleanup->second : invalidVersion)
	    .detail("FKID", self->fetch);
	CODE_PROBE(!exists && cleanupPending,
	           "Fetch change feed which is cleanup pending. This means there was a move away and a move back, "
	           "this will remake the metadata",
	           probe::decoration::rare);
	CODE_PROBE(exists && entry.feedMetadataVersion > data->version.get(),
	           "Change Feed fetched future metadata version");
}
CrustaceanFeedKnown crustacean_storage_feed_survey_known(CrustaceanFeedSurvey* self, size_t index) {
	auto existing = self->data->uidChangeFeed.find(self->entry(index).feedId);
	if (existing == self->data->uidChangeFeed.end()) {
		return {};
	}
	ChangeFeedInfo& feed = *existing->second;
	CODE_PROBE(feed.destroyed,
	           "Change feed fetched and destroyed by other fetch while fetching metadata",
	           probe::decoration::rare);
	return { feed.emptyVersion, feed.stopVersion, feed.removing, feed.destroyed, 1 };
}
void crustacean_storage_feed_survey_create(CrustaceanFeedSurvey* self, size_t index) {
	StorageServer* data = self->data;
	auto& entry = self->entry(index);
	Reference<ChangeFeedInfo> feed(new ChangeFeedInfo());
	feed->range = entry.range;
	feed->id = entry.feedId;
	feed->emptyVersion = entry.emptyVersion;
	feed->stopVersion = entry.stopVersion;
	data->uidChangeFeed[entry.feedId] = feed;
	auto rs = data->keyChangeFeed.modify(entry.range);
	for (auto r = rs.begin(); r != rs.end(); ++r) {
		r->value().push_back(feed);
	}
	data->keyChangeFeed.coalesce(entry.range);
}
uint32_t crustacean_storage_feed_survey_sight(CrustaceanFeedSurvey* self, size_t index) {
	return self->missing.erase(self->entry(index).feedId);
}
void crustacean_storage_feed_survey_revive(CrustaceanFeedSurvey* self, size_t index, int64_t version) {
	ChangeFeedInfo& feed = self->feed(index);
	TraceEvent(SevDebug, "ResetChangeFeedInfoFromFetch", self->data->thisServerID)
	    .detail("FeedID", feed.id.printable())
	    .detail("Range", feed.range)
	    .detail("FetchVersion", version)
	    .detail("EmptyVersion", feed.emptyVersion)
	    .detail("StopVersion", feed.stopVersion)
	    .detail("PreviousMetadataVersion", feed.metadataVersion)
	    .detail("NewMetadataVersion", self->entry(index).feedMetadataVersion)
	    .detail("FKID", self->fetch);
	CODE_PROBE(true, "re-fetching feed scheduled for deletion! Un-mark it as removing");
	feed.removing = false;
	feed.fetchVersion = invalidVersion;
	feed.durableFetchVersion = NotifiedVersion();
}
void crustacean_storage_feed_survey_stop(CrustaceanFeedSurvey* self, size_t index, int64_t version) {
	CODE_PROBE(true, "Change feed updated stop version from fetch metadata");
	self->feed(index).stopVersion = version;
}
void crustacean_storage_feed_survey_empty(CrustaceanFeedSurvey* self, size_t index, int64_t version) {
	CODE_PROBE(true, "Change feed updated empty version from fetch metadata");
	self->feed(index).emptyVersion = version;
}
void crustacean_storage_feed_survey_select(CrustaceanFeedSurvey* self, size_t index) {
	self->selected->push_back(self->entry(index).feedId);
}
uint32_t crustacean_storage_feed_survey_describe(CrustaceanFeedSurvey* self, size_t index, int64_t version) {
	return self->feed(index).updateMetadataVersion(version);
}
void crustacean_storage_feed_survey_record(CrustaceanFeedSurvey* self, size_t index) {
	StorageServer* data = self->data;
	auto& entry = self->entry(index);
	ChangeFeedInfo& feed = self->feed(index);
	const Version version = data->data().getLatestVersion();
	auto&& log = data->addVersionToMutationLog(version);
	data->addMutationToMutationLog(log,
	                               MutationRef(MutationRef::SetValue,
	                                           persistChangeFeedKeys.begin.toString() + entry.feedId.toString(),
	                                           crustaceanFeedDescription(feed, entry.range)));
	crustaceanDropPopped(feed);
	if (BUGGIFY) {
		data->maybeInjectTargetedRestart(version);
	}
}
CrustaceanFeedMissing crustacean_storage_feed_survey_missing(CrustaceanFeedSurvey* self, size_t index) {
	if (index >= self->missing.size()) {
		return {};
	}
	auto missing = std::next(self->missing.begin(), index);
	auto existing = self->data->uidChangeFeed.find(missing->first);
	ASSERT(existing != self->data->uidChangeFeed.end());
	ASSERT(existing->second->removing);
	ASSERT(!existing->second->destroyed);
	return { missing->second, self->metadata.getFeedMetadataVersion(existing->second->range), 1 };
}
void crustacean_storage_feed_survey_destroy(CrustaceanFeedSurvey* self, size_t index) {
	StorageServer* data = self->data;
	const Key id = std::next(self->missing.begin(), index)->first;
	ChangeFeedInfo& feed = *data->uidChangeFeed.at(id);
	const Version version = data->data().getLatestVersion();
	CODE_PROBE(true, "Destroying change feed from fetch metadata");
	TraceEvent(SevDebug, "DestroyingChangeFeedFromFetchMetadata", data->thisServerID)
	    .detail("FeedID", id)
	    .detail("Range", feed.range)
	    .detail("Version", version)
	    .detail("FKID", self->fetch);
	crustaceanExpectDestroyed(id);
	crustaceanLogDestroyedFeed(data, id, version);
	feed.destroy(version);
	data->changeFeedCleanupDurable[id] = version;
	for (auto& it : data->changeFeedDestroys) {
		it.second.send(id);
	}
	if (BUGGIFY) {
		data->maybeInjectTargetedRestart(version);
	}
}
uint64_t crustacean_storage_feed_survey_run(CrustaceanFeedSurvey*, CrustaceanCompletion);
}

Future<Void> fetchChangeFeedMetadata(StorageServer* data,
                                     KeyRange keys,
                                     PromiseStream<Key> destroyed,
                                     UID fetch,
                                     std::vector<Key>* selected) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_feed_survey_run(new CrustaceanFeedSurvey(data, keys, destroyed, fetch, selected),
		                                          completion);
	});
}

class CrustaceanFeedDispatch : NonCopyable {
public:
	CrustaceanFeedDispatch(StorageServer* data,
	                       UID fetch,
	                       KeyRange keys,
	                       Version begin,
	                       Version end,
	                       PromiseStream<Key> destroyed,
	                       std::vector<Key>* feeds,
	                       std::unordered_set<Key> const& newFeeds,
	                       ReadOptions options)
	  : data(data), fetch(fetch), keys(keys), begin(begin), end(end), destroyed(destroyed), feeds(feeds),
	    newFeeds(newFeeds), options(options) {}

	void start(Key const& id, Version from) {
		auto found = data->uidChangeFeed.find(id);
		if (found != data->uidChangeFeed.end() && !found->second->removing) {
			Reference<ChangeFeedInfo> feed = found->second;
			ReadOptions feedOptions = options;
			if (feed->range.contains(keys)) {
				feedOptions.cacheResult = true;
			}
			const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
			fetches[feed->id] = CrustaceanActor<Version>::run([&](CrustaceanCompletion completion) {
				return crustacean_storage_feed_pursuit_run(
				    new CrustaceanFeedPursuit(data, feed, from, end, feedOptions), server, completion);
			});
		}
	}

	StorageServer* const data;
	const UID fetch;
	const KeyRange keys;
	const Version begin, end;
	PromiseStream<Key> destroyed;
	std::vector<Key>* const feeds;
	const std::unordered_set<Key> newFeeds;
	const ReadOptions options;
	FlowLock::Releaser slot;
	std::map<Key, Future<Version>> fetches;
	Key removed;
};

extern "C" {
void crustacean_storage_feed_dispatch_drop(CrustaceanFeedDispatch* self) {
	delete self;
}
uint32_t crustacean_storage_feed_dispatch_server(CrustaceanFeedDispatch* self) {
	return self->data->shuttingDown;
}
uint32_t crustacean_storage_feed_dispatch_selection(CrustaceanFeedDispatch* self) {
	return !(self->feeds->empty() && self->newFeeds.empty());
}
CrustaceanOperation* crustacean_storage_feed_dispatch_take_slot(CrustaceanFeedDispatch* self) {
	return awaited(self->data->fetchKeysParallelismChangeFeedLock.take(TaskPriority::DefaultYield));
}
void crustacean_storage_feed_dispatch_hold_slot(CrustaceanFeedDispatch* self) {
	self->slot = FlowLock::Releaser(self->data->fetchKeysParallelismChangeFeedLock);
}
void crustacean_storage_feed_dispatch_start(CrustaceanFeedDispatch* self) {
	for (auto& feed : *self->feeds) {
		self->start(feed, self->begin);
	}
	for (auto& feed : self->newFeeds) {
		self->start(feed, 0);
	}
}
uint32_t crustacean_storage_feed_dispatch_removal(CrustaceanFeedDispatch* self) {
	return self->destroyed.getFuture().isReady();
}
CrustaceanOperation* crustacean_storage_feed_dispatch_next_removal(CrustaceanFeedDispatch* self) {
	return new CrustaceanIncoming<Key, Key>(self->destroyed.getFuture(), self->removed);
}
void crustacean_storage_feed_dispatch_drop_removed(CrustaceanFeedDispatch* self) {
	self->fetches.erase(self->removed);
	for (int i = 0; i < self->feeds->size(); i++) {
		if ((*self->feeds)[i] == self->removed) {
			swapAndPop(self->feeds, i--);
		}
	}
}
CrustaceanOutcome crustacean_storage_feed_dispatch_drop_fetched(CrustaceanFeedDispatch* self) {
	auto& fetches = self->fetches;
	CrustaceanOutcome outcome = attempted([&] {
		while (!fetches.empty() && fetches.begin()->second.isReady()) {
			fetches.begin()->second.get();
			fetches.erase(fetches.begin());
		}
	});
	outcome.value = fetches.size();
	return outcome;
}
CrustaceanOperation* crustacean_storage_feed_dispatch_first_fetched(CrustaceanFeedDispatch* self) {
	return awaited(self->fetches.begin()->second);
}
void crustacean_storage_feed_dispatch_forget_feed_removals(CrustaceanFeedDispatch* self) {
	self->data->changeFeedDestroys.erase(self->fetch);
}
uint64_t crustacean_storage_feed_dispatch_run(CrustaceanFeedDispatch*, const uint64_t server[2], CrustaceanCompletion);
}

Future<Void> dispatchChangeFeeds(StorageServer* data,
                                 UID fetch,
                                 KeyRange keys,
                                 Version begin,
                                 Version end,
                                 PromiseStream<Key> destroyed,
                                 std::vector<Key>* feeds,
                                 std::unordered_set<Key> const& newFeeds,
                                 ReadOptions options) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_feed_dispatch_run(
		    new CrustaceanFeedDispatch(data, fetch, keys, begin, end, destroyed, feeds, newFeeds, options),
		    server,
		    completion);
	});
}
