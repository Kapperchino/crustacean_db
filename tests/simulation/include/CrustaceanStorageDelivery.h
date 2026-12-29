#pragma once
#include "CrustaceanFlow.h"

struct CrustaceanRecipient {
	uint32_t holding;
	uint32_t phase;
	int64_t fetched;
};

enum class CrustaceanDelivery : uint64_t { Skip, Discard, Save, Defer, DeferInMemory, Apply };

extern "C" {
CrustaceanOutcome crustacean_storage_delivery_accept(CrustaceanRecipient recipient,
                                                     uint32_t clears,
                                                     uint32_t fetched,
                                                     int64_t version);
uint32_t crustacean_storage_delivery_interests(int64_t emptied, int64_t stopped, uint32_t removing, int64_t version);
}

static CrustaceanDelivery accept(CrustaceanRecipient recipient,
                                 MutationRef const& mutation,
                                 bool fromFetch,
                                 Version version) {
	const CrustaceanOutcome outcome =
	    crustacean_storage_delivery_accept(recipient, mutation.type == MutationRef::ClearRange, fromFetch, version);
	demand(outcome);
	return static_cast<CrustaceanDelivery>(outcome.value);
}

static void checkExtent(KeyRangeRef const& keys, MutationRef const& mutation) {
	if (mutation.type == MutationRef::ClearRange) {
		ASSERT(keys.begin <= mutation.param1 && mutation.param2 <= keys.end);
	} else if (isSingleKeyMutation((MutationRef::Type)mutation.type)) {
		ASSERT(keys.contains(mutation.param1));
	}
}

struct CrustaceanFeedWrite {
	StorageServer* data;
	MutationRef const& mutation;
	MutationRefAndCipherKeys const& encryption;
	Version version;
	KeyRangeRef const& shard;

	bool interests(ChangeFeedInfo const& feed) const {
		return crustacean_storage_delivery_interests(feed.emptyVersion, feed.stopVersion, feed.removing, version);
	}
	void write(ChangeFeedInfo& feed, MutationRef const& written, Optional<MutationRef> const& encrypted) const {
		if (feed.mutations.empty() || feed.mutations.back().version != version) {
			feed.mutations.push_back(EncryptedMutationsAndVersionRef(version, data->knownCommittedVersion.get()));
		}
		auto& entry = feed.mutations.back();
		if (encrypted.present() && !entry.encrypted.present()) {
			entry.encrypted = entry.mutations;
			entry.cipherKeys.resize(entry.mutations.size());
		}
		if (entry.encrypted.present()) {
			entry.encrypted.get().push_back_deep(entry.arena(), encrypted.present() ? encrypted.get() : mutation);
			entry.cipherKeys.push_back(encrypted.present() ? encryption.cipherKeys : TextAndHeaderCipherKeys());
		}
		entry.mutations.push_back_deep(entry.arena(), written);
		data->currentChangeFeeds.insert(feed.id);
		data->addFeedBytesAtVersion(mutation.totalSize(), version);
		++data->counters.changeFeedMutations;
	}
	void set(ChangeFeedInfo& feed) const {
		write(feed,
		      mutation,
		      encryption.mutation.isValid() ? Optional<MutationRef>(encryption.mutation) : Optional<MutationRef>());
	}
	void clear(ChangeFeedInfo& feed) const {
		const MutationRef clamped(MutationRef::ClearRange,
		                          std::max(mutation.param1, KeyRef(feed.range.begin)),
		                          std::min(mutation.param2, KeyRef(feed.range.end)));
		const bool changed = clamped.param1 != mutation.param1 || clamped.param2 != mutation.param2 ||
		                     clamped.param1 == shard.begin || clamped.param2 == shard.end;
		Arena scratch;
		Optional<MutationRef> encrypted;
		if (encryption.mutation.isEncrypted()) {
			encrypted = changed ? clamped.encrypt(encryption.cipherKeys, scratch, BlobCipherMetrics::TLOG)
			                    : encryption.mutation;
		}
		write(feed, clamped, encrypted);
	}
	void apply() const {
		ASSERT(data->encryptionMode.present());
		ASSERT(!data->encryptionMode.get().isEncryptionEnabled() || encryption.mutation.isEncrypted() ||
		       isBackupLogMutation(mutation) || mutationForKey(mutation, lastEpochEndPrivateKey));
		if (mutation.type == MutationRef::SetValue) {
			for (auto& feed : data->keyChangeFeed[mutation.param1]) {
				if (interests(*feed)) {
					set(*feed);
				}
			}
		} else if (mutation.type == MutationRef::ClearRange) {
			auto ranges = data->keyChangeFeed.intersectingRanges(KeyRangeRef(mutation.param1, mutation.param2));
			for (auto& range : ranges) {
				for (auto& feed : range.value()) {
					if (interests(*feed)) {
						clear(*feed);
					}
				}
			}
		}
	}
};

static void applyToWindow(StorageServer* data, MutationRef const& mutation, Version version) {
	StorageMetrics metrics;
	metrics.bytesWrittenPerKSecond = mvccStorageBytes(mutation) / 2;
	metrics.iosPerKSecond = 1;
	data->metrics.notify(mutation.param1, metrics);
	const CrustaceanStoragePlacement placement = data->getJournal().applyLast(data->mutableData(), version);
	if (placement == CrustaceanStoragePlacement::Splitting) {
		++data->counters.pTreeClearSplits;
	}
	if (mutation.type == MutationRef::ClearRange) {
		data->watches.triggerRange(mutation.param1, mutation.param2);
		++data->counters.pTreeClears;
	} else {
		data->watches.trigger(mutation.param1);
		++data->counters.pTreeSets;
	}
}

void StorageServer::addMutation(Version version,
                                bool fromFetch,
                                MutationRef const& mutation,
                                MutationRefAndCipherKeys const& encryptedMutation,
                                KeyRangeRef const& shard,
                                UpdateEagerReadInfo* eagerReads) {
	auto&& log = addVersionToMutationLog(version);
	Arena scratch;
	const CrustaceanEffect effect = eagerReads->effect(mutation, data(), shard.end, scratch);
	if (effect.applied.present()) {
		const MutationRef applied = addMutationToMutationLog(log, effect.applied.get());
		DEBUG_MUTATION("applyMutation", version, applied, thisServerID)
		    .detail("ShardBegin", shard.begin)
		    .detail("ShardEnd", shard.end);
		if (!fromFetch) {
			MutationRefAndCipherKeys encryption = encryptedMutation;
			if (encryption.mutation.isEncrypted() && mutation.type != MutationRef::SetValue &&
			    mutation.type != MutationRef::ClearRange) {
				encryption.mutation = applied.encrypt(encryption.cipherKeys, scratch, BlobCipherMetrics::TLOG);
			}
			const MutationRef written = applied.type == MutationRef::ClearRange ? effect.requested.get() : applied;
			CrustaceanFeedWrite{ this, written, encryption, version, shard }.apply();
		}
		applyToWindow(this, applied, version);
	}
}

static void deliverToArrival(StorageServer* data,
                             ShardInfo const& shard,
                             Version version,
                             bool fromFetch,
                             MutationRef const& mutation,
                             MutationRefAndCipherKeys const& encryptedMutation) {
	const CrustaceanDelivery delivery =
	    accept({ 1, uint32_t(shard.phase), shard.fetched }, mutation, fromFetch, version);
	if (delivery != CrustaceanDelivery::Skip) {
		data->counters.logicalBytesMoveInOverhead += mutation.expectedSize();
		checkExtent(shard.keys, mutation);
	}
	if (delivery == CrustaceanDelivery::Save) {
		const CrustaceanOutcome withheld = crustacean_arrival_withhold(shard.arrival, version);
		demand(withheld);
		auto* update = reinterpret_cast<Standalone<VerUpdateRef>*>(withheld.value);
		update->mutations.push_back_deep(update->arena(), mutation);
	} else if (delivery == CrustaceanDelivery::Apply) {
		data->addMutation(version, fromFetch, mutation, encryptedMutation, shard.keys, data->updateEagerReads);
	}
}

static KeyRange affectedByMove(const CrustaceanMoving* moving, MutationRef const& mutation) {
	KeyRange affected;
	const bool clears = mutation.type == MutationRef::ClearRange;
	if (clears || isSingleKeyMutation((MutationRef::Type)mutation.type)) {
		demand(crustacean_moving_affected(
		    moving,
		    clears,
		    toCrustacean(mutation.param1),
		    toCrustacean(mutation.param2),
		    { &affected, [](void* affected, CrustaceanSpan range) {
			     *static_cast<KeyRange*>(affected) = KeyRangeRef(toRef(range.begin), toRef(range.end));
		     } }));
	}
	return affected;
}

static void deliverToMove(StorageServer* data,
                          ShardInfo const& shard,
                          Version version,
                          bool fromFetch,
                          MutationRef const& mutation,
                          MutationRefAndCipherKeys const& encryptedMutation) {
	DEBUG_MUTATION("MoveInShardAddMutation", version, mutation, shard.movedBy);
	data->counters.logicalBytesMoveInOverhead += mutation.expectedSize();
	const CrustaceanMoving* moving = crustacean_move_state(shard.moving);
	const KeyRange range = affectedByMove(moving, mutation);
	checkExtent(range, mutation);
	const CrustaceanDelivery delivery = accept({ 2, uint32_t(shard.movePhase), 0 }, mutation, fromFetch, version);
	if (delivery == CrustaceanDelivery::Apply) {
		data->addMutation(version, fromFetch, mutation, encryptedMutation, range, data->updateEagerReads);
	} else if (delivery != CrustaceanDelivery::Discard) {
		if (CrustaceanUpdate* last = crustacean_moving_admit(moving, version)) {
			last->mutations.push_back_deep(last->arena(), mutation);
			crustacean_moving_grow(moving, sizeof(MutationRef) + mutation.expectedSize());
			TraceEvent(SevDebug, "MoveInUpdatesAddMutation", shard.movedBy)
			    .detail("Version", version)
			    .detail("Mutation", mutation);
			if (delivery == CrustaceanDelivery::Defer) {
				crustacean_moving_spill(moving, SERVER_KNOBS->FETCH_SHARD_BUFFER_BYTE_LIMIT, data->durableVersion.get());
			}
		}
	}
}

void ShardInfo::addMutation(StorageServer* data,
                            Version version,
                            bool fromFetch,
                            MutationRef const& mutation,
                            MutationRefAndCipherKeys const& encryptedMutation) {
	ASSERT(keys.contains(mutation.param1));
	if (isArriving()) {
		deliverToArrival(data, *this, version, fromFetch, mutation, encryptedMutation);
	} else if (isMovingIn()) {
		deliverToMove(data, *this, version, fromFetch, mutation, encryptedMutation);
	} else if (isReadable()) {
		data->addMutation(version, fromFetch, mutation, encryptedMutation, keys, data->updateEagerReads);
	} else {
		if (mutation.type != MutationRef::ClearRange) {
			TraceEvent(SevError, "DeliveredToNotAssigned").detail("Version", version).detail("Mutation", mutation);
		}
		accept({ 0, 0, 0 }, mutation, fromFetch, version);
	}
}
