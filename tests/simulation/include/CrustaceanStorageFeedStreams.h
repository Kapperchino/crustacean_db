#pragma once
#include "CrustaceanFlow.h"
#include "CrustaceanIncoming.h"
#include "CrustaceanStorageFeedTypes.h"

struct CrustaceanFeedView {
	bool filters = false;
	int commonPrefix = 0;
};

class CrustaceanFeedRead : NonCopyable {
public:
	CrustaceanFeedRead(StorageServer* data,
	                   Reference<ChangeFeedInfo> feed,
	                   ChangeFeedStreamRequest const& request,
	                   bool latest,
	                   CrustaceanFeedView view,
	                   uint32_t mode,
	                   ChangeFeedStreamReply* answer)
	  : data(data), feed(feed), request(request), latest(latest), view(view), mode(mode), answer(answer) {}

	bool decrypts() const { return view.filters || !request.encrypted; }
	void expectReadable(MutationRef const& m) const {
		ASSERT(data->encryptionMode.present());
		ASSERT(!data->encryptionMode.get().isEncryptionEnabled() || m.isEncrypted() || isBackupLogMutation(m) ||
		       mutationForKey(m, lastEpochEndPrivateKey));
	}

	StorageServer* const data;
	const Reference<ChangeFeedInfo> feed;
	const ChangeFeedStreamRequest request;
	const bool latest;
	const CrustaceanFeedView view;
	const uint32_t mode;
	ChangeFeedStreamReply* const answer;
	ChangeFeedStreamReply reply;
	ChangeFeedStreamReply recent;
	uint64_t changeCounter = 0;
	Version emptied = invalidVersion;
	PriorityMultiLock::Lock lock;
	RangeResult rows;
	std::vector<std::pair<Standalone<VectorRef<MutationRef>>, Version>> decoded;
	std::unordered_set<BlobCipherDetails> cipherDetails;
	std::unordered_map<BlobCipherDetails, Reference<BlobCipherKey>> ciphers;
};

extern "C" {
void crustacean_storage_feed_read_drop(CrustaceanFeedRead* self) {
	delete self;
}
CrustaceanFeedQuery crustacean_storage_feed_read_query(CrustaceanFeedRead* self) {
	return { { self->request.begin, self->request.end },
		     int64_t(CLIENT_KNOBS->REPLY_BYTE_LIMIT),
		     self->mode,
		     self->latest,
		     self->request.canReadPopped };
}
int64_t crustacean_storage_feed_read_version(CrustaceanFeedRead* self) {
	return self->data->version.get();
}
CrustaceanOperation* crustacean_storage_feed_read_reached(CrustaceanFeedRead* self, int64_t version) {
	return awaited(self->data->version.whenAtLeast(version));
}
CrustaceanOutcome crustacean_storage_feed_read_check(CrustaceanFeedRead* self) {
	self->changeCounter = self->data->shardChangeCounter;
	if (!self->data->isReadable(self->request.range)) {
		return failed(wrong_shard_server());
	}
	return { uint64_t(self->feed->removing), CrustaceanState::Ready, 0, 0 };
}
CrustaceanFeedSnapshot crustacean_storage_feed_read_snapshot(CrustaceanFeedRead* self) {
	StorageServer* data = self->data;
	self->emptied = self->feed->emptyVersion;
	return { { data->version.get(), data->knownCommittedVersion.get() },
		     self->emptied,
		     self->feed->durableVersion,
		     self->feed->fetchVersion,
		     self->feed->durableFetchVersion.get(),
		     data->durableVersion.get() };
}
uint32_t crustacean_storage_feed_read_scrutiny(CrustaceanFeedRead*) {
	return EXPENSIVE_VALIDATION;
}
size_t crustacean_storage_feed_read_first_recorded(CrustaceanFeedRead* self) {
	return searchChangeFeedStart(self->feed->mutations, self->request.begin, self->latest) -
	       self->feed->mutations.cbegin();
}
CrustaceanFeedRecorded crustacean_storage_feed_read_recorded(CrustaceanFeedRead* self, size_t index) {
	if (index >= self->feed->mutations.size()) {
		return {};
	}
	auto& recorded = self->feed->mutations[index];
	return { recorded.version, int64_t(sizeof(MutationsAndVersionRef) + recorded.expectedSize()), 1 };
}
CrustaceanFeedStamp crustacean_storage_feed_read_remember(CrustaceanFeedRead* self, size_t index) {
	auto& recorded = self->feed->mutations[index];
	auto& recent = self->recent;
	const bool encrypted = self->request.encrypted;
	MutationsAndVersionRef m =
	    self->view.filters
	        ? filterMutations(recent.arena, recorded, self->request.range, encrypted, self->view.commonPrefix)
	        : MutationsAndVersionRef(encrypted && recorded.encrypted.present() ? recorded.encrypted.get()
	                                                                           : recorded.mutations,
	                                 recorded.version,
	                                 recorded.knownCommittedVersion);
	if (m.mutations.size()) {
		recent.arena.dependsOn(recorded.arena());
		recent.mutations.push_back(recent.arena, m);
	}
	return { m.version, m.knownCommittedVersion };
}
int64_t crustacean_storage_feed_read_remembered(CrustaceanFeedRead* self, size_t index) {
	return index < self->recent.mutations.size() ? self->recent.mutations[index].version : invalidVersion;
}
CrustaceanOperation* crustacean_storage_feed_read_durably_fetched(CrustaceanFeedRead* self, int64_t version) {
	CODE_PROBE(true, "getChangeFeedMutations before fetched data durable");
	return awaited(self->feed->durableFetchVersion.whenAtLeast(version));
}
CrustaceanOperation* crustacean_storage_feed_read_lock(CrustaceanFeedRead* self) {
	return awaited(map(self->data->getReadLock(self->request.options), [self](PriorityMultiLock::Lock const& lock) {
		self->lock = lock;
		return Void();
	}));
}
CrustaceanOperation* crustacean_storage_feed_read_read_disk(CrustaceanFeedRead* self, CrustaceanFeedExtent extent) {
	const Key begin = changeFeedDurableKey(self->request.rangeID, extent.begin);
	const Key end = changeFeedDurableKey(self->request.rangeID, extent.end);
	return awaited(map(self->data->storage.readRange(KeyRangeRef(begin, end),
	                                                 1 << 30,
	                                                 CLIENT_KNOBS->REPLY_BYTE_LIMIT,
	                                                 self->request.options),
	                   [self](RangeResult const& rows) {
		                   self->rows = rows;
		                   return Void();
	                   }));
}
CrustaceanOutcome crustacean_storage_feed_read_count_disk_read(CrustaceanFeedRead* self) {
	return attempted([&] {
		StorageServer* data = self->data;
		self->lock.release();
		data->counters.kvScanBytes += self->rows.logicalSize();
		++data->counters.changeFeedDiskReads;
		if (!self->request.range.empty()) {
			data->checkChangeCounter(self->changeCounter, self->request.range);
		}
	});
}
CrustaceanOutcome crustacean_storage_feed_read_decode(CrustaceanFeedRead* self) {
	CrustaceanOutcome outcome = attempted([&] {
		self->decoded.reserve(self->rows.size());
		for (auto& kv : self->rows) {
			self->decoded.push_back(decodeChangeFeedDurableValue(kv.value));
			if (self->decrypts()) {
				for (auto& m : self->decoded.back().first) {
					self->expectReadable(m);
					if (m.isEncrypted()) {
						m.updateEncryptCipherDetails(self->cipherDetails);
					}
				}
			}
		}
	});
	outcome.value = !self->cipherDetails.empty();
	return outcome;
}
CrustaceanOperation* crustacean_storage_feed_read_fetch_ciphers(CrustaceanFeedRead* self) {
	using Ciphers = std::unordered_map<BlobCipherDetails, Reference<BlobCipherKey>>;
	return awaited(map(GetEncryptCipherKeys<ServerDBInfo>::getEncryptCipherKeys(
	                       self->data->db, self->cipherDetails, BlobCipherMetrics::TLOG),
	                   [self](Ciphers const& ciphers) {
		                   self->ciphers = ciphers;
		                   return Void();
	                   }));
}
size_t crustacean_storage_feed_read_rows(CrustaceanFeedRead* self) {
	return self->rows.size();
}
int64_t crustacean_storage_feed_read_row_version(CrustaceanFeedRead* self, size_t index) {
	return decodeChangeFeedDurableKey(self->rows[index].key).second;
}
CrustaceanFeedRow crustacean_storage_feed_read_answer_row(CrustaceanFeedRead* self, size_t index) {
	auto& reply = self->reply;
	const bool sendsEncrypted = self->request.encrypted;
	const Version version = decodeChangeFeedDurableKey(self->rows[index].key).second;
	const Version knownCommitted = self->decoded[index].second;
	Standalone<VectorRef<MutationRef>> encrypted = self->decoded[index].first;
	Standalone<VectorRef<MutationRef>> plain;
	std::vector<TextAndHeaderCipherKeys> cipherKeys(encrypted.size());
	if (self->decrypts()) {
		plain.resize(plain.arena(), encrypted.size());
		for (int i = 0; i < encrypted.size(); i++) {
			self->expectReadable(encrypted[i]);
			if (encrypted[i].isEncrypted()) {
				cipherKeys[i] = encrypted[i].getCipherKeys(self->ciphers);
				plain[i] = encrypted[i].decrypt(cipherKeys[i], plain.arena(), BlobCipherMetrics::TLOG);
			} else {
				plain[i] = encrypted[i];
			}
		}
	} else {
		plain = encrypted;
	}
	MutationsAndVersionRef m =
	    self->view.filters
	        ? filterMutations(reply.arena,
	                          EncryptedMutationsAndVersionRef(plain, encrypted, cipherKeys, version, knownCommitted),
	                          self->request.range,
	                          sendsEncrypted,
	                          self->view.commonPrefix)
	        : MutationsAndVersionRef(sendsEncrypted ? encrypted : plain, version, knownCommitted);
	if (m.mutations.size()) {
		reply.arena.dependsOn(plain.arena());
		reply.arena.dependsOn(encrypted.arena());
		reply.mutations.push_back(reply.arena, m);
	}
	return { { version, knownCommitted },
		     int64_t(sizeof(KeyValueRef) + self->rows[index].expectedSize()),
		     uint32_t(m.mutations.size() != 0) };
}
int64_t crustacean_storage_feed_read_emptied(CrustaceanFeedRead* self) {
	return self->feed->emptyVersion;
}
uint32_t crustacean_storage_feed_read_is_forced_to_catch_up(CrustaceanFeedRead*) {
	return BUGGIFY_WITH_PROB(0.001);
}
int64_t crustacean_storage_feed_read_answered(CrustaceanFeedRead* self) {
	return self->reply.mutations.empty() ? invalidVersion : self->reply.mutations.back().version;
}
void crustacean_storage_feed_read_answer_remembered(CrustaceanFeedRead* self, size_t from) {
	auto& recent = self->recent.mutations;
	self->reply.arena.dependsOn(self->recent.arena);
	self->reply.mutations.append(self->reply.arena, recent.begin() + from, recent.size() - from);
}
void crustacean_storage_feed_read_answer_nothing_new(CrustaceanFeedRead* self, CrustaceanFeedStamp stamp) {
	CODE_PROBE(true, "Change feed adding empty version");
	self->reply.mutations.push_back(self->reply.arena, MutationsAndVersionRef(stamp.version, stamp.knownCommitted));
}
void crustacean_storage_feed_read_report_popped(CrustaceanFeedRead* self) {
	StorageServer* data = self->data;
	auto& request = self->request;
	const Version emptied = self->feed->emptyVersion;
	const Version minVersion = data->minFeedVersionForAddress(request.reply.getEndpoint().getPrimaryAddress());
	const bool ok = self->latest && minVersion > emptied;
	CODE_PROBE(ok, "feed popped while valid read waiting");
	CODE_PROBE(!ok, "feed popped while invalid read waiting");
	if (!ok) {
		TraceEvent("ChangeFeedMutationsPopped", data->thisServerID)
		    .detail("FeedID", request.rangeID)
		    .detail("StreamUID", request.id)
		    .detail("Range", request.range)
		    .detail("Begin", request.begin)
		    .detail("End", request.end)
		    .detail("EmptyVersion", emptied)
		    .detail("AtLatest", self->latest)
		    .detail("MinVersionSent", minVersion);
	}
}
void crustacean_storage_feed_read_finish(CrustaceanFeedRead* self) {
	if (MUTATION_TRACKING_ENABLED) {
		for (auto& versioned : self->reply.mutations) {
			for (auto& m : versioned.mutations) {
				DEBUG_MUTATION("ChangeFeedSSRead", versioned.version, m, self->data->thisServerID)
				    .detail("ChangeFeedID", self->request.rangeID)
				    .detail("StreamUID", self->request.id)
				    .detail("ReqBegin", self->request.begin)
				    .detail("ReqEnd", self->request.end)
				    .detail("ReqRange", self->request.range);
			}
		}
	}
	self->reply.popVersion = self->feed->emptyVersion + 1;
	*self->answer = self->reply;
}
uint64_t crustacean_storage_feed_read_run(CrustaceanFeedRead*, const uint64_t server[2], CrustaceanCompletion);
}

class CrustaceanFeedSubscription : NonCopyable {
public:
	CrustaceanFeedSubscription(StorageServer* data, ChangeFeedStreamRequest const& request)
	  : data(data), request(request), span("SS:getChangeFeedStream"_loc, request.spanContext) {}

	NetworkAddress address() const { return request.reply.getEndpoint().getPrimaryAddress(); }

	StorageServer* const data;
	ChangeFeedStreamRequest request;
	Span span;
	uint32_t mode = 0;
	Reference<ChangeFeedInfo> feed;
	Future<Void> ended;
	CrustaceanFeedView view;
	Future<Void> room;
	ChangeFeedStreamReply reply;
	Future<int> reading;
};

extern "C" {
void crustacean_storage_feed_stream_drop(CrustaceanFeedSubscription* self) {
	delete self;
}
CrustaceanFeedExtent crustacean_storage_feed_stream_extent(CrustaceanFeedSubscription* self) {
	return { self->request.begin, self->request.end };
}
uint32_t crustacean_storage_feed_stream_popped(CrustaceanFeedSubscription* self) {
	return self->request.canReadPopped;
}
void crustacean_storage_feed_stream_count(CrustaceanFeedSubscription* self) {
	++self->data->counters.feedStreamQueries;
}
uint32_t crustacean_storage_feed_stream_admission(CrustaceanFeedSubscription* self) {
	return !(self->data->activeFeedQueries >= SERVER_KNOBS->STORAGE_FEED_QUERY_HARD_LIMIT ||
	         (g_network->isSimulated() && BUGGIFY_WITH_PROB(0.005)));
}
void crustacean_storage_feed_stream_refuse(CrustaceanFeedSubscription* self) {
	self->request.reply.sendError(storage_too_many_feed_streams());
	++self->data->counters.rejectedFeedStreamQueries;
}
void crustacean_storage_feed_stream_open(CrustaceanFeedSubscription* self) {
	self->data->activeFeedQueries++;
	const int64_t limit = SERVER_KNOBS->CHANGEFEEDSTREAM_LIMIT_BYTES;
	const int64_t asked = self->request.replyBufferSize;
	self->request.reply.setByteLimit(asked <= 0 ? limit : std::min(asked, limit));
}
void crustacean_storage_feed_stream_close(CrustaceanFeedSubscription* self) {
	self->data->activeFeedQueries--;
}
CrustaceanOperation* crustacean_storage_feed_stream_available(CrustaceanFeedSubscription* self, int64_t version) {
	return awaited(success(waitForVersionNoTooOld(self->data, version)));
}
uint32_t crustacean_storage_feed_stream_find(CrustaceanFeedSubscription* self) {
	auto found = self->data->uidChangeFeed.find(self->request.rangeID);
	if (found == self->data->uidChangeFeed.end()) {
		return 0;
	}
	self->feed = found->second;
	return 1 + self->feed->removing;
}
uint32_t crustacean_storage_feed_stream_custody(CrustaceanFeedSubscription* self) {
	return self->feed->removing;
}
void crustacean_storage_feed_stream_watch_end(CrustaceanFeedSubscription* self) {
	auto& request = self->request;
	auto& range = self->feed->range;
	self->ended = request.end == std::numeric_limits<Version>::max() ? Never()
	                                                                 : self->data->version.whenAtLeast(request.end);
	self->view.filters = !request.range.contains(range);
	self->view.commonPrefix = self->view.filters ? commonPrefixLength(range.begin, range.end) : 0;
}
CrustaceanOutcome crustacean_storage_feed_stream_greet(CrustaceanFeedSubscription* self, int64_t version) {
	ChangeFeedStreamReply greeting;
	MutationsAndVersionRef nothing;
	nothing.version = version;
	greeting.mutations.push_back_deep(greeting.arena, nothing);
	ASSERT(greeting.atLatestVersion == false);
	ASSERT(greeting.minStreamVersion == invalidVersion);
	return attempted([&] { self->request.reply.send(greeting); });
}
uint32_t crustacean_storage_feed_stream_ask_room(CrustaceanFeedSubscription* self) {
	self->room = self->request.reply.onReady();
	return self->room.isReady();
}
CrustaceanOperation* crustacean_storage_feed_stream_has_room(CrustaceanFeedSubscription* self) {
	return awaited(self->room);
}
uint32_t crustacean_storage_feed_stream_start_reading(CrustaceanFeedSubscription* self,
                                                      int64_t begin,
                                                      uint32_t latest) {
	StorageServer* data = self->data;
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	self->request.begin = begin;
	self->reading = CrustaceanActor<int>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_feed_read_run(
		    new CrustaceanFeedRead(data, self->feed, self->request, latest, self->view, self->mode, &self->reply),
		    server,
		    completion);
	});
	return self->reading.isReady();
}
CrustaceanOperation* crustacean_storage_feed_stream_finish_reading(CrustaceanFeedSubscription* self) {
	return awaited(map(self->reading, [self](int answered) {
		self->mode = answered >> 1;
		return uint32_t(answered & 1);
	}));
}
int64_t crustacean_storage_feed_stream_answered(CrustaceanFeedSubscription* self) {
	ASSERT(self->reply.mutations.size() > 0);
	return self->reply.mutations.back().version;
}
int64_t crustacean_storage_feed_stream_version(CrustaceanFeedSubscription* self) {
	return self->data->version.get();
}
int64_t crustacean_storage_feed_stream_previous_version(CrustaceanFeedSubscription* self) {
	return self->data->prevVersion;
}
void crustacean_storage_feed_stream_register(CrustaceanFeedSubscription* self, int64_t version) {
	self->data->changeFeedClientVersions[self->address()][self->request.id] = version;
}
void crustacean_storage_feed_stream_unregister(CrustaceanFeedSubscription* self) {
	auto client = self->data->changeFeedClientVersions.find(self->address());
	if (client != self->data->changeFeedClientVersions.end()) {
		client->second.erase(self->request.id);
	}
}
int64_t crustacean_storage_feed_stream_slowest(CrustaceanFeedSubscription* self, int64_t version) {
	Version slowest = version;
	for (auto& it : self->data->changeFeedClientVersions[self->address()]) {
		slowest = std::min(slowest, it.second);
	}
	return slowest;
}
CrustaceanOutcome crustacean_storage_feed_stream_send(CrustaceanFeedSubscription* self,
                                                      int64_t begin,
                                                      uint32_t latest,
                                                      int64_t slowest) {
	auto& reply = self->reply;
	self->request.begin = begin;
	reply.atLatestVersion = latest;
	reply.minStreamVersion = slowest;
	self->data->counters.feedRowsQueried += reply.mutations.size();
	self->data->counters.feedBytesQueried += reply.mutations.expectedSize();
	return attempted([&] {
		self->request.reply.send(reply);
		self->reading = Future<int>();
		self->reply = ChangeFeedStreamReply();
	});
}
CrustaceanOperation* crustacean_storage_feed_stream_triggered(CrustaceanFeedSubscription* self) {
	return awaited(self->feed->newMutations.onTrigger());
}
CrustaceanOperation* crustacean_storage_feed_stream_ended(CrustaceanFeedSubscription* self) {
	return awaited(self->ended);
}
void crustacean_storage_feed_stream_fail(CrustaceanFeedSubscription* self, CrustaceanOutcome outcome) {
	self->request.reply.sendError(toError(outcome));
}
void crustacean_storage_feed_stream_drop_idle_client(CrustaceanFeedSubscription* self) {
	auto client = self->data->changeFeedClientVersions.find(self->address());
	if (client != self->data->changeFeedClientVersions.end() && client->second.empty()) {
		self->data->changeFeedClientVersions.erase(client);
	}
}
CrustaceanOutcome crustacean_storage_feed_stream_reply_error(CrustaceanFeedSubscription* self,
                                                             CrustaceanOutcome outcome) {
	const Error error = toError(outcome);
	if (!canReplyWith(error)) {
		return failed(error);
	}
	self->request.reply.sendError(error);
	return { 0, CrustaceanState::Ready, 0, 0 };
}
uint64_t crustacean_storage_feed_stream_run(CrustaceanFeedSubscription*,
                                            const uint64_t server[2],
                                            CrustaceanCompletion);
}

class CrustaceanFeedWatch : NonCopyable {
public:
	CrustaceanFeedWatch(StorageServer* data, ChangeFeedStreamRequest const& request) : data(data), request(request) {}

	StorageServer* const data;
	const ChangeFeedStreamRequest request;
	Promise<Void> moved;
};

extern "C" {
void crustacean_storage_feed_watch_drop(CrustaceanFeedWatch* self) {
	delete self;
}
uint32_t crustacean_storage_feed_watch_start(CrustaceanFeedWatch* self) {
	auto feed = self->data->uidChangeFeed.find(self->request.rangeID);
	const bool kept = feed != self->data->uidChangeFeed.end() && !feed->second->removing;
	if (kept) {
		feed->second->triggerOnMove(self->request.range, self->request.id, self->moved);
	}
	return kept;
}
CrustaceanOperation* crustacean_storage_feed_watch_moved(CrustaceanFeedWatch* self) {
	return awaited(self->moved.getFuture());
}
void crustacean_storage_feed_watch_stop(CrustaceanFeedWatch* self) {
	auto feed = self->data->uidChangeFeed.find(self->request.rangeID);
	if (feed != self->data->uidChangeFeed.end()) {
		feed->second->removeOnMoveTrigger(self->request.range, self->request.id);
	}
}
void crustacean_storage_feed_watch_fail(CrustaceanFeedWatch* self, CrustaceanOutcome outcome) {
	const Error error = toError(outcome);
	CODE_PROBE(error.code() == error_code_wrong_shard_server, "Change feed moved away cancelling queries");
	self->request.reply.sendError(error);
}
uint64_t crustacean_storage_feed_watch_run(CrustaceanFeedWatch*, CrustaceanCompletion);
}

class CrustaceanFeedOverlap : NonCopyable {
public:
	CrustaceanFeedOverlap(StorageServer* data, OverlappingChangeFeedsRequest const& request)
	  : data(data), request(request) {}

	StorageServer* const data;
	const OverlappingChangeFeedsRequest request;
	std::vector<Reference<ChangeFeedInfo>> feeds;
	std::map<Key, OverlappingChangeFeedEntry> listed;
	OverlappingChangeFeedsReply reply;
};

extern "C" {
void crustacean_storage_feed_overlap_drop(CrustaceanFeedOverlap* self) {
	delete self;
}
int64_t crustacean_storage_feed_overlap_wanted(CrustaceanFeedOverlap* self) {
	return self->request.minVersion;
}
CrustaceanOperation* crustacean_storage_feed_overlap_available(CrustaceanFeedOverlap* self, int64_t version) {
	return awaited(success(waitForVersionNoTooOld(self->data, version)));
}
CrustaceanOutcome crustacean_storage_feed_overlap_check(CrustaceanFeedOverlap* self) {
	if (!self->data->isReadable(self->request.range)) {
		return failed(wrong_shard_server());
	}
	for (auto r : self->data->keyChangeFeed.intersectingRanges(self->request.range)) {
		for (auto& feed : r.value()) {
			self->feeds.push_back(feed);
		}
	}
	return { 0, CrustaceanState::Ready, 0, 0 };
}
CrustaceanFeedDescribed crustacean_storage_feed_overlap_feed(CrustaceanFeedOverlap* self, size_t index) {
	if (index >= self->feeds.size()) {
		return {};
	}
	auto& feed = *self->feeds[index];
	return { feed.metadataCreateVersion, feed.stopVersion, feed.metadataVersion, feed.removing, feed.destroyed, 1 };
}
void crustacean_storage_feed_overlap_list(CrustaceanFeedOverlap* self, size_t index, int64_t stopped) {
	auto& feed = *self->feeds[index];
	self->listed[feed.id] =
	    OverlappingChangeFeedEntry(feed.id, feed.range, feed.emptyVersion, stopped, feed.metadataVersion);
}
void crustacean_storage_feed_overlap_prepare(CrustaceanFeedOverlap* self) {
	auto& reply = self->reply;
	reply.feedMetadataVersion = self->data->version.get();
	for (auto& it : self->listed) {
		auto& entry = it.second;
		reply.feeds.push_back_deep(reply.arena, entry);
		TraceEvent(SevDebug, "OverlappingChangeFeedEntry", self->data->thisServerID)
		    .detail("MinVersion", self->request.minVersion)
		    .detail("FeedID", entry.feedId)
		    .detail("Range", entry.range)
		    .detail("EmptyVersion", entry.emptyVersion)
		    .detail("StopVersion", entry.stopVersion)
		    .detail("FeedMetadataVersion", entry.feedMetadataVersion);
	}
}
int64_t crustacean_storage_feed_overlap_safe(CrustaceanFeedOverlap* self) {
	return self->data->desiredOldestVersion.get();
}
CrustaceanOperation* crustacean_storage_feed_overlap_made_safe(CrustaceanFeedOverlap* self, int64_t version) {
	CODE_PROBE(true, "overlapping change feeds waiting for metadata version to be safe from rollback");
	return awaited(self->data->desiredOldestVersion.whenAtLeast(version));
}
void crustacean_storage_feed_overlap_send(CrustaceanFeedOverlap* self) {
	self->request.reply.send(self->reply);
}
CrustaceanOutcome crustacean_storage_feed_overlap_reply_error(CrustaceanFeedOverlap* self,
                                                              CrustaceanOutcome outcome) {
	const Error error = toError(outcome);
	if (!canReplyWith(error)) {
		return failed(error);
	}
	self->request.reply.sendError(error);
	return { 0, CrustaceanState::Ready, 0, 0 };
}
uint64_t crustacean_storage_feed_overlap_run(CrustaceanFeedOverlap*, const uint64_t server[2], CrustaceanCompletion);
}

class CrustaceanFeedVersionUpdate : NonCopyable {
public:
	CrustaceanFeedVersionUpdate(StorageServer* data, ChangeFeedVersionUpdateRequest const& request)
	  : data(data), request(request) {}

	StorageServer* const data;
	const ChangeFeedVersionUpdateRequest request;
};

extern "C" {
void crustacean_storage_feed_update_drop(CrustaceanFeedVersionUpdate* self) {
	delete self;
}
void crustacean_storage_feed_update_count(CrustaceanFeedVersionUpdate* self) {
	++self->data->counters.feedVersionQueries;
}
CrustaceanOperation* crustacean_storage_feed_update_reached(CrustaceanFeedVersionUpdate* self) {
	return awaited(self->data->version.whenAtLeast(self->request.minVersion));
}
void crustacean_storage_feed_update_send(CrustaceanFeedVersionUpdate* self) {
	auto& reply = self->request.reply;
	reply.send(ChangeFeedVersionUpdateReply(
	    self->data->minFeedVersionForAddress(reply.getEndpoint().getPrimaryAddress())));
}
uint64_t crustacean_storage_feed_update_run(CrustaceanFeedVersionUpdate*,
                                            const uint64_t server[2],
                                            CrustaceanCompletion);
}

Future<Void> stopChangeFeedOnMove(StorageServer* data, ChangeFeedStreamRequest const& request) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_feed_watch_run(new CrustaceanFeedWatch(data, request), completion);
	});
}
Future<Void> changeFeedStreamQ(StorageServer* data, ChangeFeedStreamRequest const& request) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_feed_stream_run(new CrustaceanFeedSubscription(data, request), server, completion);
	});
}
Future<Void> overlappingChangeFeedsQ(StorageServer* data, OverlappingChangeFeedsRequest const& request) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_feed_overlap_run(new CrustaceanFeedOverlap(data, request), server, completion);
	});
}
Future<Void> changeFeedVersionUpdateQ(StorageServer* data, ChangeFeedVersionUpdateRequest const& request) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_feed_update_run(new CrustaceanFeedVersionUpdate(data, request), server, completion);
	});
}
