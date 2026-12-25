#pragma once
#include "CrustaceanFlow.h"

struct CrustaceanStorageIntakeLimits {
	int64_t queueBytes, spareBytes, spareVersions;
};
struct CrustaceanStorageIntakeQueue {
	int64_t bytes, input, version, durable, desired, brakedInput, brakedDurable;
};
struct CrustaceanStorageIntakeHorizon {
	int64_t oldest, desired, first, committed, logged, keptVersions;
	uint32_t primary;
};
struct CrustaceanStorageIntakePortion {
	int64_t bytes;
	double pause;
};
enum class CrustaceanStorageIntakeContents : uint32_t { Encrypted, Settled, Ordinary };
enum class CrustaceanStorageIntakeStep : uint32_t { Peek, Lock, EagerReads, FetchedChanges, Messages };

typedef std::unordered_map<BlobCipherDetails, Reference<BlobCipherKey>> CrustaceanStorageCipherKeys;

class CrustaceanStorageIntake : NonCopyable {
public:
	CrustaceanStorageIntake(StorageServer* data, bool* received)
	  : data(data), received(received),
	    clearRangeEagerReads(data->storage.getKeyValueStoreType() == KeyValueStoreType::SSD_ROCKSDB_V1 ||
	                                 data->storage.getKeyValueStoreType() == KeyValueStoreType::SSD_SHARDED_ROCKSDB
	                             ? SERVER_KNOBS->ROCKSDB_ENABLE_CLEAR_RANGE_EAGER_READS
	                             : SERVER_KNOBS->ENABLE_CLEAR_RANGE_EAGER_READS),
	    eager(clearRangeEagerReads) {}

	CrustaceanStorageIntakeContents collect() {
		bool epochEnd = false;
		bool hasPrivateData = false;
		bool firstMutation = true;
		bool followsProtocol = false;
		wantedKeys.clear();
		Reference<ILogSystem::IPeekCursor> ahead = messages->cloneNoMore();
		ahead->setProtocolVersion(data->logProtocol);
		for (; ahead->hasMessage(); ahead->nextMessage()) {
			ArenaReader& reader = *ahead->reader();
			if (LogProtocolMessage::isNextIn(reader)) {
				LogProtocolMessage protocol;
				reader >> protocol;
				followsProtocol = true;
				ahead->setProtocolVersion(reader.protocolVersion());
			} else if (reader.protocolVersion().hasSpanContext() && SpanContextMessage::isNextIn(reader)) {
				SpanContextMessage span;
				reader >> span;
			} else if (reader.protocolVersion().hasOTELSpanContext() && OTELSpanContextMessage::isNextIn(reader)) {
				OTELSpanContextMessage span;
				reader >> span;
			} else {
				MutationRef mutation;
				reader >> mutation;
				checkEncryption(mutation);
				if (!mutation.isEncrypted()) {
					ASSERT(mutation.validateChecksum());
				} else if (cipherKeys.present()) {
					mutation = mutation.decrypt(cipherKeys.get(), eager.arena, BlobCipherMetrics::TLOG);
				} else {
					mutation.updateEncryptCipherDetails(wantedKeys);
				}
				if (wantedKeys.empty()) {
					hasPrivateData = hasPrivateData || (firstMutation && mutation.param1.startsWith(systemKeys.end));
					firstMutation = false;
					if (mutation.param1 == lastEpochEndPrivateKey) {
						epochEnd = true;
						ASSERT(followsProtocol);
					}
					eager.addMutation(mutation);
					followsProtocol = false;
				}
			}
		}
		return !wantedKeys.empty()         ? CrustaceanStorageIntakeContents::Encrypted
		       : hasPrivateData || epochEnd ? CrustaceanStorageIntakeContents::Settled
		                                    : CrustaceanStorageIntakeContents::Ordinary;
	}

	int64_t applyMessage(Version version) {
		ArenaReader& reader = *messages->reader();
		if (LogProtocolMessage::isNextIn(reader)) {
			LogProtocolMessage protocol;
			reader >> protocol;
			data->logProtocol = reader.protocolVersion();
			data->storage.changeLogProtocol(version, data->logProtocol);
			messages->setProtocolVersion(reader.protocolVersion());
			spanContext.traceID = UID();
			return 0;
		}
		if (reader.protocolVersion().hasSpanContext() && SpanContextMessage::isNextIn(reader)) {
			SpanContextMessage span;
			reader >> span;
			CODE_PROBE(true, "storageserveractor converting SpanContextMessage into OTEL SpanContext");
			spanContext = SpanContext(UID(span.spanContext.first(), span.spanContext.second()),
			                          0,
			                          span.spanContext.first() != 0 && span.spanContext.second() != 0
			                              ? TraceFlags::sampled
			                              : TraceFlags::unsampled);
			return 0;
		}
		if (reader.protocolVersion().hasOTELSpanContext() && OTELSpanContextMessage::isNextIn(reader)) {
			CODE_PROBE(true, "storageserveractor reading OTELSpanContextMessage");
			OTELSpanContextMessage span;
			reader >> span;
			spanContext = span.spanContext;
			return 0;
		}
		return applyMutation(reader, version);
	}

	int64_t applyGenerated() {
		auto const& [key, value] = data->constructedData.front();
		auto shard = data->shards.rangeContaining(key).value();
		int64_t applied = 0;
		if (shard && (shard->adding || shard->moveInShard || shard->readWrite)) {
			MutationRef mutation(MutationRef::SetValue, key, value);
			updater.applyMutation(data, mutation, MutationRefAndCipherKeys(), generatedAt, false);
			applied = count(mutation);
			++data->counters.setMutations;
		}
		data->constructedData.pop_front();
		return applied;
	}

	StorageServer* const data;
	bool* const received;
	const bool clearRangeEagerReads;
	UpdateEagerReadInfo eager;
	Reference<ILogSystem::IPeekCursor> cursor;
	FlowLock::Releaser held;
	FetchInjectionInfo fetched;
	Reference<ILogSystem::IPeekCursor> messages;
	Optional<CrustaceanStorageCipherKeys> cipherKeys;
	std::unordered_set<BlobCipherDetails> wantedKeys;
	Future<CrustaceanStorageCipherKeys> foundKeys;
	StorageUpdater updater;
	SpanContext spanContext;
	std::set<Key> updatedFeeds;
	Version generatedAt = invalidVersion;

private:
	void checkEncryption(MutationRef const& mutation) {
		ASSERT(data->encryptionMode.present());
		ASSERT(!data->encryptionMode.get().isEncryptionEnabled() || mutation.isEncrypted() ||
		       isBackupLogMutation(mutation) || isAccumulativeChecksumMutation(mutation));
	}

	int64_t count(MutationRef const& mutation) {
		const int64_t size = mutation.totalSize();
		data->counters.mutationBytes += size;
		data->counters.logicalBytesInput += mutation.expectedSize();
		++data->counters.mutations;
		return size;
	}

	bool dropsMutation(MutationRef const& mutation) {
		const bool isPrivate =
		    mutation.param1.size() >= 2 && mutation.param1[0] == 0xff && mutation.param1[1] == 0xff;
		if (g_network->isSimulated() && data->isTss() && !g_simulator->speedUpSimulation &&
		    g_simulator->tssMode == ISimulator::TSSMode::EnabledDropMutations && data->tssFaultInjectTime.present() &&
		    data->tssFaultInjectTime.get() < now() &&
		    (mutation.type == MutationRef::SetValue || mutation.type == MutationRef::ClearRange) && !isPrivate &&
		    deterministicRandom()->random01() < 0.05) {
			TraceEvent(SevWarnAlways, "TSSInjectDropMutation", data->thisServerID)
			    .detail("Mutation", mutation)
			    .detail("Version", messages->version().toString());
			return true;
		}
		if (data->isTSSInQuarantine() && !isPrivate) {
			TraceEvent("TSSQuarantineDropMutation", data->thisServerID)
			    .suppressFor(10.0)
			    .detail("Version", messages->version().toString());
			return true;
		}
		return false;
	}

	int64_t applyMutation(ArenaReader& reader, Version version) {
		MutationRef mutation;
		MutationRefAndCipherKeys encrypted;
		reader >> mutation;
		checkEncryption(mutation);
		if (mutation.isEncrypted()) {
			ASSERT(cipherKeys.present());
			encrypted.mutation = mutation;
			encrypted.cipherKeys = mutation.getCipherKeys(cipherKeys.get());
			mutation = mutation.decrypt(encrypted.cipherKeys, reader.arena(), BlobCipherMetrics::TLOG);
		}
		Span span("SS:update"_loc, spanContext);
		if (dropsMutation(mutation)) {
			return 0;
		}
		if (version == invalidVersion) {
			TraceEvent(SevError, "DiscardingPeekedData", data->thisServerID)
			    .detail("Mutation", mutation)
			    .detail("Version", messages->version().toString());
			return 0;
		}
		DEBUG_MUTATION("SSPeek", version, mutation, data->thisServerID);
		if (version == data->initialClusterVersion) {
			TraceEvent("SSPeekMutation", data->thisServerID)
			    .detail("Mutation", mutation)
			    .detail("Version", messages->version().toString());
		}
		updater.applyMutation(data, mutation, encrypted, version, false);
		const int64_t size = count(mutation);
		countKind(MutationRef::Type(mutation.type));
		return size;
	}

	void countKind(MutationRef::Type type) {
		switch (type) {
		case MutationRef::SetValue:
			++data->counters.setMutations;
			break;
		case MutationRef::ClearRange:
			++data->counters.clearRangeMutations;
			break;
		case MutationRef::AddValue:
		case MutationRef::And:
		case MutationRef::AndV2:
		case MutationRef::AppendIfFits:
		case MutationRef::ByteMax:
		case MutationRef::ByteMin:
		case MutationRef::Max:
		case MutationRef::Min:
		case MutationRef::MinV2:
		case MutationRef::Or:
		case MutationRef::Xor:
		case MutationRef::CompareAndClear:
			++data->counters.atomicMutations;
			break;
		default:
			break;
		}
	}
};

inline void throwOtherError(StorageServer* data) {
	if (data->otherError.getFuture().isReady()) {
		data->otherError.getFuture().get();
	}
}

extern "C" {
void crustacean_storage_intake_drop(CrustaceanStorageIntake* intake) {
	delete intake;
}
CrustaceanStorageIntakeLimits crustacean_storage_intake_limits(CrustaceanStorageIntake*) {
	const bool hurries = g_network->isSimulated() && g_simulator->speedUpSimulation;
	return { hurries ? SERVER_KNOBS->STORAGE_HARD_LIMIT_BYTES_SPEED_UP_SIM : SERVER_KNOBS->STORAGE_HARD_LIMIT_BYTES,
		     hurries ? SERVER_KNOBS->STORAGE_HARD_LIMIT_BYTES_OVERAGE_SPEED_UP_SIM
		             : SERVER_KNOBS->STORAGE_HARD_LIMIT_BYTES_OVERAGE,
		     SERVER_KNOBS->STORAGE_HARD_LIMIT_VERSION_OVERAGE };
}
CrustaceanStorageIntakeQueue crustacean_storage_intake_queue(CrustaceanStorageIntake* intake) {
	StorageServer* data = intake->data;
	return { data->queueSize(),
		     data->counters.bytesInput.getValue(),
		     data->version.get(),
		     data->durableVersion.get(),
		     data->desiredOldestVersion.get(),
		     data->lastBytesInputEBrake,
		     data->lastDurableVersionEBrake };
}
void crustacean_storage_intake_fall_behind(CrustaceanStorageIntake* intake) {
	intake->data->behind = true;
}
void crustacean_storage_intake_release_brake(CrustaceanStorageIntake* intake, int64_t input, int64_t durable) {
	intake->data->lastBytesInputEBrake = input;
	intake->data->lastDurableVersionEBrake = durable;
}
uint32_t crustacean_storage_intake_delays(CrustaceanStorageIntake* intake) {
	StorageServer* data = intake->data;
	return g_network->isSimulated() && data->isTss() &&
	       g_simulator->tssMode == ISimulator::TSSMode::EnabledAddDelay && !g_simulator->speedUpSimulation &&
	       data->tssFaultInjectTime.present() && data->tssFaultInjectTime.get() < now();
}
CrustaceanOperation* crustacean_storage_intake_stay_stuck(CrustaceanStorageIntake*) {
	return awaited(tssDelayForever());
}
uint32_t crustacean_storage_intake_held_up(CrustaceanStorageIntake* intake) {
	return intake->data->maybeInjectDelay();
}
CrustaceanOperation* crustacean_storage_intake_sample_fits(CrustaceanStorageIntake* intake) {
	auto& tooLarge = intake->data->byteSampleClearsTooLarge;
	return tooLarge.get() ? awaited(tooLarge.onChange()) : nullptr;
}

void crustacean_storage_intake_open_cursor(CrustaceanStorageIntake* intake) {
	intake->cursor = intake->data->logCursor;
}
CrustaceanOperation* crustacean_storage_intake_more(CrustaceanStorageIntake* intake) {
	return awaited(guarded([&] { return intake->cursor->getMore(); }));
}
uint32_t crustacean_storage_intake_exhausted(CrustaceanStorageIntake* intake) {
	return intake->cursor->isExhausted();
}
int64_t crustacean_storage_intake_popped(CrustaceanStorageIntake* intake) {
	return intake->cursor->popped();
}
CrustaceanOutcome crustacean_storage_intake_acknowledge(CrustaceanStorageIntake* intake) {
	return attempted([&] {
		StorageServer* data = intake->data;
		++data->counters.updateBatches;
		data->lastTLogVersion = intake->cursor->getMaxKnownVersion();
		if (intake->cursor->getMinKnownCommittedVersion() > data->knownCommittedVersion.get()) {
			data->knownCommittedVersion.set(intake->cursor->getMinKnownCommittedVersion());
		}
		data->versionLag = std::max<int64_t>(0, data->lastTLogVersion - data->version.get());
		ASSERT(*intake->received == false);
		*intake->received = true;
	});
}
void crustacean_storage_intake_took(CrustaceanStorageIntake* intake, CrustaceanStorageIntakeStep step, double seconds) {
	StorageServer* data = intake->data;
	switch (step) {
	case CrustaceanStorageIntakeStep::Peek:
		data->tlogCursorReadsLatencyHistogram->sampleSeconds(seconds);
		break;
	case CrustaceanStorageIntakeStep::Lock:
		data->ssVersionLockLatencyHistogram->sampleSeconds(seconds);
		break;
	case CrustaceanStorageIntakeStep::EagerReads:
		data->eagerReadsLatencyHistogram->sampleSeconds(seconds);
		break;
	case CrustaceanStorageIntakeStep::FetchedChanges:
		data->fetchKeysPTreeUpdatesLatencyHistogram->sampleSeconds(seconds);
		break;
	case CrustaceanStorageIntakeStep::Messages:
		data->tLogMsgsPTreeUpdatesLatencyHistogram->sampleSeconds(seconds);
		break;
	}
}
CrustaceanOperation* crustacean_storage_intake_lock(CrustaceanStorageIntake* intake) {
	return awaited(intake->data->durableVersionLock.take(TaskPriority::TLogPeekReply, 1));
}
void crustacean_storage_intake_hold(CrustaceanStorageIntake* intake) {
	intake->held = FlowLock::Releaser(intake->data->durableVersionLock);
}
uint64_t crustacean_storage_intake_last_balanced(CrustaceanStorageIntake*) {
	return debug_lastLoadBalanceResultEndpointToken;
}

void crustacean_storage_intake_prepare(CrustaceanStorageIntake* intake) {
	intake->messages = intake->cursor->cloneNoMore();
}
uint64_t crustacean_storage_intake_epoch(CrustaceanStorageIntake* intake) {
	return intake->data->shardChangeCounter;
}
CrustaceanOutcome crustacean_storage_intake_collect(CrustaceanStorageIntake* intake,
                                                    CrustaceanStorageIntakeContents* contents) {
	return attempted([&] { *contents = intake->collect(); });
}
CrustaceanOperation* crustacean_storage_intake_find_keys(CrustaceanStorageIntake* intake) {
	intake->foundKeys = GetEncryptCipherKeys<ServerDBInfo>::getEncryptCipherKeys(
	    intake->data->db, intake->wantedKeys, BlobCipherMetrics::TLOG);
	return awaited(success(intake->foundKeys));
}
void crustacean_storage_intake_adopt_keys(CrustaceanStorageIntake* intake) {
	intake->cipherKeys = intake->foundKeys.get();
	intake->eager = UpdateEagerReadInfo(intake->clearRangeEagerReads);
}
void crustacean_storage_intake_finish_fetches(CrustaceanStorageIntake* intake) {
	auto& ready = intake->data->readyFetchKeys;
	while (!ready.empty()) {
		auto fetch = ready.back();
		ready.pop_back();
		fetch.send(&intake->fetched);
	}
}
CrustaceanOperation* crustacean_storage_intake_read_eagerly(CrustaceanStorageIntake* intake) {
	for (auto& change : intake->fetched.changes) {
		intake->eager.addMutations(change.mutations);
	}
	return awaited(doEagerReads(intake->data, &intake->eager));
}
void crustacean_storage_intake_start_over(CrustaceanStorageIntake* intake) {
	CODE_PROBE(true, "A fetchKeys completed while we were doing this, so eager might be outdated.  Read it again.");
	intake->eager = UpdateEagerReadInfo(intake->clearRangeEagerReads);
	intake->messages = intake->cursor->cloneNoMore();
}

CrustaceanOutcome crustacean_storage_intake_start_applying(CrustaceanStorageIntake* intake) {
	return attempted([&] {
		StorageServer* data = intake->data;
		data->updateEagerReads = &intake->eager;
		data->debug_inApplyUpdate = true;
		intake->updater = StorageUpdater(data->lastVersionWithData, data->restoredVersion);
		if (EXPENSIVE_VALIDATION) {
			data->data().atLatest().validate();
		}
		validate(data);
	});
}
CrustaceanStorageIntakePortion crustacean_storage_intake_portion(CrustaceanStorageIntake*) {
	return { SERVER_KNOBS->DESIRED_UPDATE_BYTES, SERVER_KNOBS->UPDATE_DELAY };
}
size_t crustacean_storage_intake_changes(CrustaceanStorageIntake* intake) {
	return intake->fetched.changes.size();
}
size_t crustacean_storage_intake_mutations(CrustaceanStorageIntake* intake, size_t change) {
	return intake->fetched.changes[change].mutations.size();
}
CrustaceanOutcome crustacean_storage_intake_apply_fetched(CrustaceanStorageIntake* intake,
                                                          size_t change,
                                                          size_t index,
                                                          int64_t* bytes) {
	return attempted([&] {
		VerUpdateRef const& update = intake->fetched.changes[change];
		MutationRef const& mutation = update.mutations[index];
		intake->updater.applyMutation(intake->data, mutation, MutationRefAndCipherKeys(), update.version, true);
		*bytes = intake->fetched.changes[change].mutations[index].totalSize();
	});
}
void crustacean_storage_intake_start_messages(CrustaceanStorageIntake* intake) {
	intake->messages->setProtocolVersion(intake->data->logProtocol);
}
int64_t crustacean_storage_intake_message(CrustaceanStorageIntake* intake) {
	return intake->messages->hasMessage() ? intake->messages->version().version : invalidVersion;
}
void crustacean_storage_intake_open_version(CrustaceanStorageIntake* intake) {
	++intake->data->counters.updateVersions;
}
CrustaceanOutcome crustacean_storage_intake_apply_message(CrustaceanStorageIntake* intake,
                                                          int64_t version,
                                                          int64_t* bytes) {
	return attempted([&] { *bytes = intake->applyMessage(version); });
}
void crustacean_storage_intake_skip_message(CrustaceanStorageIntake* intake) {
	intake->messages->nextMessage();
}
CrustaceanOutcome crustacean_storage_intake_apply_generated(CrustaceanStorageIntake* intake, int64_t version) {
	return attempted([&] {
		StorageServer* data = intake->data;
		if (SERVER_KNOBS->GENERATE_DATA_ENABLED && version != invalidVersion) {
			intake->generatedAt = version;
			const int count = std::min<int>(data->constructedData.size(), SERVER_KNOBS->GENERATE_DATA_PER_VERSION_MAX);
			for (int i = 0; i < count; ++i) {
				intake->applyGenerated();
			}
		}
	});
}
void crustacean_storage_intake_close_feeds(CrustaceanStorageIntake* intake, int64_t version) {
	auto& changed = intake->data->currentChangeFeeds;
	if (!changed.empty()) {
		intake->data->changeFeedVersions.emplace_back(std::vector<Key>(changed.begin(), changed.end()), version);
		intake->updatedFeeds.insert(changed.begin(), changed.end());
		changed.clear();
	}
}
void crustacean_storage_intake_last_with_data(CrustaceanStorageIntake* intake, int64_t version) {
	intake->data->lastVersionWithData = version;
}
int64_t crustacean_storage_intake_end_of_messages(CrustaceanStorageIntake* intake) {
	return intake->messages->version().version;
}
int64_t crustacean_storage_intake_applied(CrustaceanStorageIntake* intake) {
	return intake->updater.currentVersion;
}
void crustacean_storage_intake_finish_applying(CrustaceanStorageIntake* intake) {
	intake->data->updateEagerReads = nullptr;
	intake->data->debug_inApplyUpdate = false;
}

CrustaceanOutcome crustacean_storage_intake_publish(CrustaceanStorageIntake* intake, int64_t version) {
	return attempted([&] {
		StorageServer* data = intake->data;
		data->mutableData().createNewVersion(version);
		throwOtherError(data);
		data->counters.fetchedVersions += version - data->version.get();
		++data->counters.fetchesFromLogs;
		Optional<UID> source = intake->cursor->getCurrentPeekLocation();
		if (source != data->sourceTLogID) {
			data->sourceTLogID = source;
			TraceEvent("StorageServerSourceTLogID", data->thisServerID)
			    .detail("SourceTLogID", source.present() ? source.get().toString() : "unknown")
			    .trackLatest(data->storageServerSourceTLogIDEventHolder->trackingKey);
		}
		data->noRecentUpdates.set(false);
		data->lastUpdate = now();
		data->prevVersion = data->version.get();
		data->version.set(version);
		for (auto& id : intake->updatedFeeds) {
			auto feed = data->uidChangeFeed.find(id);
			if (feed != data->uidChangeFeed.end()) {
				feed->second->newMutations.trigger();
			}
		}
		setDataVersion(data->thisServerID, data->version.get());
		throwOtherError(data);
	});
}
CrustaceanStorageIntakeHorizon crustacean_storage_intake_horizon(CrustaceanStorageIntake* intake) {
	StorageServer* data = intake->data;
	int64_t keptVersions =
	    g_network->isSimulated() && g_simulator->speedUpSimulation
	        ? std::max(5 * SERVER_KNOBS->VERSIONS_PER_SECOND, SERVER_KNOBS->MAX_READ_TRANSACTION_LIFE_VERSIONS)
	        : SERVER_KNOBS->MAX_READ_TRANSACTION_LIFE_VERSIONS;
	for (int i = 0; i < data->recoveryVersionSkips.size(); ++i) {
		keptVersions += data->recoveryVersionSkips[i].second;
	}
	return { data->oldestVersion.get(),
		     data->desiredOldestVersion.get(),
		     data->initialClusterVersion,
		     intake->cursor->getMinKnownCommittedVersion(),
		     data->lastTLogVersion,
		     keptVersions,
		     uint32_t(data->primaryLocality == tagLocalitySpecial || data->tag.locality == data->primaryLocality) };
}
void crustacean_storage_intake_retain_from(CrustaceanStorageIntake* intake, int64_t version) {
	auto& skips = intake->data->recoveryVersionSkips;
	while (!skips.empty() && version > skips.front().first) {
		skips.pop_front();
	}
	intake->data->desiredOldestVersion.set(version);
}
CrustaceanOutcome crustacean_storage_intake_check(CrustaceanStorageIntake* intake) {
	return attempted([&] { validate(intake->data); });
}
uint32_t crustacean_storage_intake_registers(CrustaceanStorageIntake* intake) {
	StorageServer* data = intake->data;
	return data->lastTLogVersion - data->version.get() < SERVER_KNOBS->STORAGE_RECOVERY_VERSION_LAG_LIMIT &&
	       data->registerInterfaceAcceptingRequests.canBeSet();
}
CrustaceanOperation* crustacean_storage_intake_register(CrustaceanStorageIntake* intake) {
	intake->data->registerInterfaceAcceptingRequests.send(Void());
	return awaited(intake->data->interfaceRegistered);
}
CrustaceanOutcome crustacean_storage_intake_finish(CrustaceanStorageIntake* intake) {
	return attempted([&] {
		StorageServer* data = intake->data;
		data->logCursor->advanceTo(intake->messages->version());
		const Version reached = intake->cursor->version().version;
		if (reached >= data->lastTLogVersion) {
			if (data->behind) {
				TraceEvent("StorageServerNoLongerBehind", data->thisServerID)
				    .detail("CursorVersion", reached)
				    .detail("TLogVersion", data->lastTLogVersion);
			}
			data->behind = false;
		}
	});
}
void crustacean_storage_intake_succeeded(CrustaceanStorageIntake* intake, double seconds) {
	intake->data->counters.updateLatencySample.addMeasurement(seconds);
}
void crustacean_storage_intake_failed(CrustaceanStorageIntake* intake, CrustaceanOutcome outcome, uint32_t grave) {
	TraceEvent(grave ? SevError : SevWarn, "SSUpdateError", intake->data->thisServerID)
	    .error(toError(outcome))
	    .backtrace();
}
CrustaceanOperation* crustacean_storage_intake_became_durable(CrustaceanStorageIntake* intake) {
	return awaited(intake->data->durableInProgress);
}

uint64_t crustacean_storage_intake_run(CrustaceanStorageIntake*, const uint64_t server[2], CrustaceanCompletion);
}

Future<Void> update(StorageServer* data, bool* received) {
	const uint64_t server[2] = { data->thisServerID.first(), data->thisServerID.second() };
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_storage_intake_run(new CrustaceanStorageIntake(data, received), server, completion);
	});
}
