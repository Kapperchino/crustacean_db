#pragma once
#include "CrustaceanFeed.h"
#include "CrustaceanForesight.h"
#include "CrustaceanJournal.h"
#include "CrustaceanMeters.h"
#include "CrustaceanStorageRules.h"
#include "CrustaceanWatchBook.h"
#include "CrustaceanChore.h"

enum class CrustaceanShardTenure : uint32_t {
	Unassigned,
	Readable,
	Adding,
	AddedButUnread,
	MovingIn,
	MovedButUnread,
	MovedIn
};
struct CrustaceanShardDescription {
	uint32_t state, isNamed;
};
extern "C" CrustaceanShardDescription crustacean_shard_describe(CrustaceanShardTenure);

#define SHORT_CIRCUT_ACTUAL_STORAGE 0

namespace {
enum ChangeServerKeysContext { CSK_UPDATE, CSK_RESTORE, CSK_ASSIGN_EMPTY, CSK_FALL_BACK };

std::string changeServerKeysContextName(const ChangeServerKeysContext& context) {
	switch (context) {
	case CSK_UPDATE:
		return "Update";
	case CSK_RESTORE:
		return "Restore";
	case CSK_ASSIGN_EMPTY:
		return "AssignEmpty";
	case CSK_FALL_BACK:
		return "FallBackToFetchKeys";
	default:
		ASSERT(false);
	}
	return "UnknownContext";
}

bool canReplyWith(Error e) {
	return crustacean_storage_answers_client(e.code());
}

} // namespace

#define PERSIST_PREFIX "\xff\xff"

FDB_BOOLEAN_PARAM(UnlimitedCommitBytes);
FDB_BOOLEAN_PARAM(MoveInFailed);
FDB_BOOLEAN_PARAM(MoveInUpdatesSpilled);
static const KeyValueRef persistFormat(PERSIST_PREFIX "Format"_sr, "FoundationDB/StorageServer/1/4"_sr);
static const KeyValueRef persistShardAwareFormat(PERSIST_PREFIX "Format"_sr, "FoundationDB/StorageServer/1/5"_sr);
static const KeyRangeRef persistFormatReadableRange("FoundationDB/StorageServer/1/2"_sr,
                                                    "FoundationDB/StorageServer/1/6"_sr);
static const KeyRef persistID = PERSIST_PREFIX "ID"_sr;
static const KeyRef persistTssPairID = PERSIST_PREFIX "tssPairID"_sr;
static const KeyRef persistSSPairID = PERSIST_PREFIX "ssWithTSSPairID"_sr;
static const KeyRef persistTssQuarantine = PERSIST_PREFIX "tssQ"_sr;
static const KeyRef persistVersion = PERSIST_PREFIX "Version"_sr;
static const KeyRangeRef persistShardAssignedKeys =
    KeyRangeRef(PERSIST_PREFIX "ShardAssigned/"_sr, PERSIST_PREFIX "ShardAssigned0"_sr);
static const KeyRangeRef persistShardAvailableKeys =
    KeyRangeRef(PERSIST_PREFIX "ShardAvailable/"_sr, PERSIST_PREFIX "ShardAvailable0"_sr);
static const KeyRangeRef persistByteSampleKeys = KeyRangeRef(PERSIST_PREFIX "BS/"_sr, PERSIST_PREFIX "BS0"_sr);
static const KeyRangeRef persistByteSampleSampleKeys =
    KeyRangeRef(PERSIST_PREFIX "BS/"_sr PERSIST_PREFIX "BS/"_sr, PERSIST_PREFIX "BS/"_sr PERSIST_PREFIX "BS0"_sr);
static const KeyRef persistLogProtocol = PERSIST_PREFIX "LogProtocol"_sr;
static const KeyRef persistPrimaryLocality = PERSIST_PREFIX "PrimaryLocality"_sr;
static const KeyRangeRef persistChangeFeedKeys = KeyRangeRef(PERSIST_PREFIX "CF/"_sr, PERSIST_PREFIX "CF0"_sr);
static const KeyRangeRef persistTenantMapKeys = KeyRangeRef(PERSIST_PREFIX "TM/"_sr, PERSIST_PREFIX "TM0"_sr);

static const KeyRangeRef persistStorageServerShardKeys =
    KeyRangeRef(PERSIST_PREFIX "StorageServerShard/"_sr, PERSIST_PREFIX "StorageServerShard0"_sr);
static const KeyRangeRef persistCheckpointKeys =
    KeyRangeRef(PERSIST_PREFIX "Checkpoint/"_sr, PERSIST_PREFIX "Checkpoint0"_sr);
static const KeyRangeRef persistPendingCheckpointKeys =
    KeyRangeRef(PERSIST_PREFIX "PendingCheckpoint/"_sr, PERSIST_PREFIX "PendingCheckpoint0"_sr);
static const std::string serverCheckpointFolder = "serverCheckpoints";
static const std::string checkpointBytesSampleTempFolder = "/metadata_temp";
static const std::string fetchedCheckpointFolder = "fetchedCheckpoints";
#include "CrustaceanMovingUpdates.h"
struct MoveInShard {
	std::shared_ptr<MoveInShardMetaData> meta;
	struct StorageServer* server;
	std::shared_ptr<MoveInUpdates> updates;
	bool isRestored;
	Version transferredVersion;

	Future<Void> fetchClient; // holds FetchShard() actor
	Promise<Void> fetchComplete;
	Promise<Void> readWrite;

	Severity logSev = static_cast<Severity>(SERVER_KNOBS->PHYSICAL_SHARD_MOVE_LOG_SEVERITY);

	MoveInShard() = default;
	MoveInShard(StorageServer* server, const UID& id, const UID& dataMoveId, const Version version, MoveInPhase phase);
	MoveInShard(StorageServer* server, const UID& id, const UID& dataMoveId, const Version version);
	MoveInShard(StorageServer* server, MoveInShardMetaData meta);
	~MoveInShard();

	UID id() const { return this->meta->id; }
	UID dataMoveId() const { return this->meta->dataMoveId; }
	void setPhase(const MoveInPhase& phase) { this->meta->setPhase(phase); }
	MoveInPhase getPhase() const { return this->meta->getPhase(); }
	const std::vector<KeyRange>& ranges() const { return this->meta->ranges; }
	const std::vector<CheckpointMetaData>& checkpoints() const { return this->meta->checkpoints; }
	std::string destShardIdString() const { return this->meta->destShardIdString(); }
	void addRange(const KeyRangeRef range);
	void removeRange(const KeyRangeRef range);
	void cancel(const MoveInFailed failed = MoveInFailed::False);
	bool isDataTransferred() const { return meta->getPhase() >= MoveInPhase::ApplyingUpdates; }
	bool isDataAndCFTransferred() const { throw not_implemented(); }
	bool failed() const { return this->getPhase() == MoveInPhase::Cancel || this->getPhase() == MoveInPhase::Error; }
	void setHighWatermark(const Version version) { this->meta->highWatermark = version; }
	Version getHighWatermark() const { return this->meta->highWatermark; }

	void addMutation(Version version,
	                 bool fromFetch,
	                 MutationRef const& mutation,
	                 MutationRefAndCipherKeys const& encryptedMutation);

	KeyRangeRef getAffectedRange(const MutationRef& mutation) const;

	std::string toString() const { return meta != nullptr ? meta->toString() : "Empty"; }
};

struct AddingShard : NonCopyable {
	KeyRange keys;
	Future<Void> fetchClient; // holds FetchKeys() actor
	Promise<Void> fetchComplete;
	Promise<Void> readWrite;
	std::deque<Standalone<VerUpdateRef>> updates;

	struct StorageServer* server;
	Version transferredVersion;
	Version fetchVersion;
	enum Phase {
		WaitPrevious,
		Fetching,
		FetchingCF,
		Waiting
	};

	Phase phase;

	AddingShard(StorageServer* server, KeyRangeRef const& keys);
	AddingShard(AddingShard* prev, KeyRange const& keys)
	  : keys(keys), fetchClient(prev->fetchClient), server(prev->server), transferredVersion(prev->transferredVersion),
	    fetchVersion(prev->fetchVersion), phase(prev->phase) {}
	~AddingShard() {
		if (!fetchComplete.isSet())
			fetchComplete.send(Void());
		if (!readWrite.isSet())
			readWrite.send(Void());
	}

	void addMutation(Version version,
	                 bool fromFetch,
	                 MutationRef const& mutation,
	                 MutationRefAndCipherKeys const& encryptedMutation);

	bool isDataTransferred() const { return phase >= FetchingCF; }
	bool isDataAndCFTransferred() const { return phase >= Waiting; }
};

class ShardInfo : public ReferenceCounted<ShardInfo>, NonCopyable {
	ShardInfo(KeyRange keys, std::unique_ptr<AddingShard>&& adding, StorageServer* readWrite)
	  : adding(std::move(adding)), readWrite(readWrite), keys(keys), shardId(0LL), desiredShardId(0LL), version(0) {}
	ShardInfo(KeyRange keys, std::shared_ptr<MoveInShard> moveInShard)
	  : adding(nullptr), readWrite(nullptr), moveInShard(moveInShard), keys(keys),
	    shardId(moveInShard->meta->destShardId()), desiredShardId(moveInShard->meta->destShardId()),
	    version(moveInShard->meta->createVersion) {}

public:
	std::unique_ptr<AddingShard> adding;
	struct StorageServer* readWrite;
	std::shared_ptr<MoveInShard> moveInShard; // The shard is being moved in via physical-shard-move.
	KeyRange keys;
	uint64_t changeCounter;
	uint64_t shardId;
	uint64_t desiredShardId;
	Version version;

	static ShardInfo* newNotAssigned(KeyRange keys) { return new ShardInfo(keys, nullptr, nullptr); }
	static ShardInfo* newReadWrite(KeyRange keys, StorageServer* data) { return new ShardInfo(keys, nullptr, data); }
	static ShardInfo* newAdding(StorageServer* data, KeyRange keys) {
		return new ShardInfo(keys, std::make_unique<AddingShard>(data, keys), nullptr);
	}
	static ShardInfo* addingSplitLeft(KeyRange keys, AddingShard* oldShard) {
		return new ShardInfo(keys, std::make_unique<AddingShard>(oldShard, keys), nullptr);
	}

	static ShardInfo* newShard(StorageServer* data, const StorageServerShard& shard);

	CrustaceanShardTenure tenure() const {
		return isReadable()    ? CrustaceanShardTenure::Readable
		       : !assigned()   ? CrustaceanShardTenure::Unassigned
		       : moveInShard   ? tenureOf(moveInShard->getPhase())
		       : adding->phase == AddingShard::Waiting ? CrustaceanShardTenure::AddedButUnread
		                                               : CrustaceanShardTenure::Adding;
	}
	static CrustaceanShardTenure tenureOf(MoveInPhase phase) {
		return phase == MoveInPhase::ReadWritePending ? CrustaceanShardTenure::MovedButUnread
		       : phase == MoveInPhase::Complete       ? CrustaceanShardTenure::MovedIn
		                                              : CrustaceanShardTenure::MovingIn;
	}

	StorageServerShard toStorageServerShard() const {
		const auto description = crustacean_shard_describe(tenure());
		return StorageServerShard(keys,
		                          version,
		                          shardId,
		                          desiredShardId,
		                          StorageServerShard::ShardState(description.state),
		                          description.isNamed ? moveInShard->id() : Optional<UID>());
	}

	void populateShard(const StorageServerShard& shard) {
		this->version = shard.version;
		this->shardId = shard.id;
		this->desiredShardId = shard.desiredId;
	}
	void absorb(const ShardInfo& next) {
		keys = KeyRangeRef(keys.begin, next.keys.end);
		version = std::max(version, next.version);
	}

	void validate() const {
	}

	bool isReadable() const { return readWrite != nullptr; }
	bool notAssigned() const { return !readWrite && !adding && !moveInShard; }
	bool assigned() const { return readWrite || adding || moveInShard; }
	bool isInVersionedData() const {
		return readWrite || (adding && adding->isDataTransferred()) ||
		       (moveInShard && moveInShard->isDataTransferred());
	}
	bool isCFInVersionedData() const { return readWrite || (adding && adding->isDataAndCFTransferred()); }
	bool isReadWritePending() const {
		return isCFInVersionedData() || (moveInShard && (moveInShard->getPhase() == MoveInPhase::ReadWritePending ||
		                                                 moveInShard->getPhase() == MoveInPhase::Complete));
	}
	void addMutation(Version version,
	                 bool fromFetch,
	                 MutationRef const& mutation,
	                 MutationRefAndCipherKeys const& encryptedMutation);
	bool isFetched() const {
		return readWrite || (adding && adding->fetchComplete.isSet()) ||
		       (moveInShard && moveInShard->fetchComplete.isSet());
	}

	std::string debugDescribeState() const {
		if (notAssigned()) {
			return "NotAssigned";
		} else if (adding && !adding->isDataAndCFTransferred()) {
			return "AddingFetchingCF";
		} else if (adding && !adding->isDataTransferred()) {
			return "AddingFetching";
		} else if (adding) {
			return "AddingTransferred";
		} else if (moveInShard) {
			return moveInShard->meta->toString();
		} else {
			return "ReadWrite";
		}
	}
};

struct StorageServerDisk {
	explicit StorageServerDisk(struct StorageServer* data, IKeyValueStore* storage) : data(data), storage(storage) {}

	IKeyValueStore* getKeyValueStore() const { return this->storage; }

	void makeNewStorageServerDurable(const bool shardAware);
	bool makeVersionMutationsDurable(Version& prevStorageVersion,
	                                 Version newStorageVersion,
	                                 int64_t& bytesLeft,
	                                 UnlimitedCommitBytes unlimitedCommitBytes);
	void makeVersionDurable(Version version);
	void makeTssQuarantineDurable();
	Future<bool> restoreDurableState();

	void changeLogProtocol(Version version, ProtocolVersion protocol);

	void writeMutation(MutationRef mutation);
	void writeKeyValue(KeyValueRef kv);
	void clearRange(KeyRangeRef keys);

	Future<Void> addRange(KeyRangeRef range, std::string id) {
		return storage->addRange(range, id, !SERVER_KNOBS->SHARDED_ROCKSDB_DELAY_COMPACTION_FOR_DATA_MOVE);
	}

	std::vector<std::string> removeRange(KeyRangeRef range) { return storage->removeRange(range); }

	void markRangeAsActive(KeyRangeRef range) { storage->markRangeAsActive(range); }

	Future<Void> replaceRange(KeyRange range, Standalone<VectorRef<KeyValueRef>> data) {
		return storage->replaceRange(range, data);
	}

	void persistRangeMapping(KeyRangeRef range, bool isAdd) { storage->persistRangeMapping(range, isAdd); }

	CoalescedKeyRangeMap<std::string> getExistingRanges() { return storage->getExistingRanges(); }

	Future<Void> getError() { return storage->getError(); }
	Future<Void> init() { return storage->init(); }
	Future<Void> canCommit() { return storage->canCommit(); }
	Future<Void> commit() { return storage->commit(); }

	void logRecentRocksDBBackgroundWorkStats(UID ssId, std::string logReason) {
		return storage->logRecentRocksDBBackgroundWorkStats(ssId, logReason);
	}
	Future<Key> readNextKeyInclusive(KeyRef key, Optional<ReadOptions> options = Optional<ReadOptions>()) {
		++(*kvScans);
		return readFirstKey(storage, KeyRangeRef(key, allKeys.end), options);
	}
	Future<Optional<Value>> readValue(KeyRef key, Optional<ReadOptions> options = Optional<ReadOptions>()) {
		++(*kvGets);
		return storage->readValue(key, options);
	}
	Future<Optional<Value>> readValuePrefix(KeyRef key,
	                                        int maxLength,
	                                        Optional<ReadOptions> options = Optional<ReadOptions>()) {
		++(*kvGets);
		return storage->readValuePrefix(key, maxLength, options);
	}
	Future<RangeResult> readRange(KeyRangeRef keys,
	                              int rowLimit = 1 << 30,
	                              int byteLimit = 1 << 30,
	                              Optional<ReadOptions> options = Optional<ReadOptions>()) {
		++(*kvScans);
		return storage->readRange(keys, rowLimit, byteLimit, options);
	}

	Future<CheckpointMetaData> checkpoint(const CheckpointRequest& request) { return storage->checkpoint(request); }

	Future<Void> restore(const std::vector<CheckpointMetaData>& checkpoints) { return storage->restore(checkpoints); }

	Future<Void> restore(const std::string& shardId,
	                     const std::vector<KeyRange>& ranges,
	                     const std::vector<CheckpointMetaData>& checkpoints) {
		return storage->restore(shardId, ranges, checkpoints);
	}

	Future<Void> deleteCheckpoint(const CheckpointMetaData& checkpoint) {
		return storage->deleteCheckpoint(checkpoint);
	}

	KeyValueStoreType getKeyValueStoreType() const { return storage->getType(); }
	StorageBytes getStorageBytes() const { return storage->getStorageBytes(); }
	std::tuple<size_t, size_t, size_t> getSize() const { return storage->getSize(); }

	Future<EncryptionAtRestMode> encryptionMode() { return storage->encryptionMode(); }
	Counter* kvCommitLogicalBytes;
	Counter* kvClearRanges;
	Counter* kvClearSingleKey;
	Counter* kvGets;
	Counter* kvScans;
	Counter* kvCommits;

private:
	struct StorageServer* data;
	IKeyValueStore* storage;
	void writeMutations(const VectorRef<MutationRef>& mutations, Version debugVersion, const char* debugContext);
	void writeMutationsBuggy(const VectorRef<MutationRef>& mutations, Version debugVersion, const char* debugContext);

	static Future<Key> readFirstKey(IKeyValueStore* storage, KeyRangeRef range, Optional<ReadOptions> options) {
		const Key end = range.end;
		return map(storage->readRange(range, 1, 1 << 30, options),
		           [end](const RangeResult& rows) { return rows.empty() ? end : Key(rows[0].key); });
	}

};

const int VERSION_OVERHEAD =
    64 + sizeof(Version) + sizeof(Standalone<VerUpdateRef>) + // mutationLog, 64b overhead for map
    2 * (64 + sizeof(Version) +
         sizeof(Reference<VersionedMap<KeyRef, ValueOrClearToRef>::PTreeT>)); // versioned map [ x2 for

static int mvccStorageBytes(MutationRef const& m) {
	return mvccStorageBytes(m.param1.size() + m.param2.size());
}

struct FetchInjectionInfo {
	Arena arena;
	std::vector<VerUpdateRef> changes;
};

struct ChangeFeedInfo : ReferenceCounted<ChangeFeedInfo> {
	std::deque<Standalone<EncryptedMutationsAndVersionRef>> mutations;
	Version fetchVersion = invalidVersion; // The version that commits from a fetch have been written to storage, but
	Version storageVersion = invalidVersion; // The version between the storage version and the durable version are
	Version durableVersion = invalidVersion; // All versions before the durable version are durable on disk
	Version metadataVersion = invalidVersion; // Last update to the change feed metadata. Used for reasoning about
	Version emptyVersion = 0; // The change feed does not have any mutations before emptyVersion
	KeyRange range;
	Key id;
	AsyncTrigger newMutations;
	NotifiedVersion durableFetchVersion;
	Version stopVersion = MAX_VERSION;
	Version metadataCreateVersion = invalidVersion;

	FlowLock fetchLock = FlowLock(1);

	bool removing = false;
	bool destroyed = false;

	KeyRangeMap<std::unordered_map<UID, Promise<Void>>> moveTriggers;

	void triggerOnMove(KeyRange range, UID streamUID, Promise<Void> p) {
		auto toInsert = moveTriggers.modify(range);
		for (auto triggerRange = toInsert.begin(); triggerRange != toInsert.end(); ++triggerRange) {
			triggerRange->value().insert({ streamUID, p });
		}
	}

	void moved(KeyRange range) {
		auto toTrigger = moveTriggers.intersectingRanges(range);
		for (auto& triggerRange : toTrigger) {
			for (auto& triggerStream : triggerRange.cvalue()) {
				if (triggerStream.second.canBeSet()) {
					triggerStream.second.send(Void());
				}
			}
		}
		moveTriggers.insert(range, std::unordered_map<UID, Promise<Void>>());
	}

	void removeOnMoveTrigger(KeyRange range, UID streamUID) {
		auto toRemove = moveTriggers.modify(range);
		for (auto triggerRange = toRemove.begin(); triggerRange != toRemove.end(); ++triggerRange) {
			auto streamToRemove = triggerRange->value().find(streamUID);
			if (streamToRemove == triggerRange->cvalue().end()) {
				ASSERT(destroyed);
			} else {
				triggerRange->value().erase(streamToRemove);
			}
		}
	}

	void destroy(Version destroyVersion) {
		updateMetadataVersion(destroyVersion);
		removing = true;
		destroyed = true;
		moved(range);
		newMutations.trigger();
	}

	bool updateMetadataVersion(Version version) {
		if (!removing && version > metadataVersion) {
			metadataVersion = version;
			return true;
		}
		return false;
	}
};

struct BusiestWriteTagContext {
	const std::string busiestWriteTagTrackingKey;
	UID ratekeeperID;
	Reference<EventCacheHolder> busiestWriteTagEventHolder;
	double lastUpdateTime;

	BusiestWriteTagContext(const UID& thisServerID)
	  : busiestWriteTagTrackingKey(thisServerID.toString() + "/BusiestWriteTag"), ratekeeperID(UID()),
	    busiestWriteTagEventHolder(makeReference<EventCacheHolder>(busiestWriteTagTrackingKey)), lastUpdateTime(-1) {}
};
class SSPhysicalShard {
public:
	SSPhysicalShard(const int64_t id) : id(id) {}

	void addRange(Reference<ShardInfo> shard);
	void removeRange(Reference<ShardInfo> shard);
	void removeRange(KeyRangeRef range);

	bool supportCheckpoint() const;

	bool hasRange(Reference<ShardInfo> shard) const;

private:
	const int64_t id;
	std::vector<Reference<ShardInfo>> ranges;
};

void SSPhysicalShard::addRange(Reference<ShardInfo> shard) {
	TraceEvent(SevVerbose, "SSPhysicalShardAddShard")
	    .detail("ShardID", format("%016llx", this->id))
	    .detail("Assigned", !shard->notAssigned())
	    .detail("Range", shard->keys);
	ASSERT(!shard->notAssigned());

	removeRange(shard->keys);

	ranges.push_back(shard);
}

void SSPhysicalShard::removeRange(Reference<ShardInfo> shard) {
	TraceEvent(SevVerbose, "SSPhysicalShardRemoveShard")
	    .detail("ShardID", format("%016llx", this->id))
	    .detail("Assigned", !shard->notAssigned())
	    .detail("Range", shard->keys);

	for (int i = 0; i < this->ranges.size(); ++i) {
		const auto& r = this->ranges[i];
		if (r.getPtr() == shard.getPtr()) {
			this->ranges[i] = this->ranges.back();
			this->ranges.pop_back();
			return;
		}
	}
}

void SSPhysicalShard::removeRange(KeyRangeRef range) {
	TraceEvent(SevVerbose, "SSPhysicalShardRemoveRange")
	    .detail("ShardID", format("%016llx", this->id))
	    .detail("Range", range);
	for (int i = 0; i < this->ranges.size();) {
		const auto& r = this->ranges[i];
		if (r->keys.intersects(range)) {
			this->ranges[i] = this->ranges.back();
			this->ranges.pop_back();
		} else {
			++i;
		}
	}
}

bool SSPhysicalShard::hasRange(Reference<ShardInfo> shard) const {
	for (int i = 0; i < this->ranges.size(); ++i) {
		if (this->ranges[i].getPtr() == shard.getPtr()) {
			return true;
		}
	}

	return false;
}

struct TenantSSInfo {
	constexpr static FileIdentifier file_identifier = 3253114;
	TenantAPI::TenantLockState lockState;

	template <class Ar>
	void serialize(Ar& ar) {
		serializer(ar, lockState);
	}
};

struct StorageServer : public IStorageMetricsService {
	CrustaceanStorageMetrics metrics;
	typedef CrustaceanWindow VersionedData;

private:

	VersionedData versionedData;
	CrustaceanJournal journal;

public:
	const CrustaceanOwnWatchBook watchBook{ crustacean_storage_watch_book_open() };
	struct PendingNewShard {
		PendingNewShard(uint64_t shardId, KeyRangeRef range) : shardId(format("%016llx", shardId)), range(range) {}

		std::string toString() const {
			return fmt::format("PendingNewShard: [ShardID]: {} [Range]: {}",
			                   this->shardId,
			                   Traceable<KeyRangeRef>::toString(this->range));
		}

		std::string shardId;
		KeyRange range;
	};

	std::map<Version, std::vector<CheckpointMetaData>> pendingCheckpoints; // Pending checkpoint requests
	std::unordered_map<UID, CheckpointMetaData> checkpoints; // Existing and deleting checkpoints
	std::unordered_map<UID, ICheckpointReader*> liveCheckpointReaders; // Active checkpoint readers
	VersionedMap<int64_t, TenantSSInfo> tenantMap;
	std::map<Version, std::vector<PendingNewShard>>
	    pendingAddRanges; // Pending requests to add ranges to physical shards
	std::map<Version, std::vector<KeyRange>>
	    pendingRemoveRanges; // Pending requests to remove ranges from physical shards
	std::deque<std::pair<Standalone<StringRef>, Standalone<StringRef>>> constructedData;

	bool shardAware; // True if the storage server is aware of the physical shards.
	struct FetchKeysHistograms {
		const Reference<Histogram> latency;
		const Reference<Histogram> bytes;
		const Reference<Histogram> bandwidth;
		const Reference<Histogram> bytesPerCommit;

		FetchKeysHistograms()
		  : latency(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
		                                    FETCH_KEYS_LATENCY_HISTOGRAM,
		                                    Histogram::Unit::milliseconds)),
		    bytes(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
		                                  FETCH_KEYS_BYTES_HISTOGRAM,
		                                  Histogram::Unit::bytes)),
		    bandwidth(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
		                                      FETCH_KEYS_BYTES_PER_SECOND_HISTOGRAM,
		                                      Histogram::Unit::bytes_per_second)),
		    bytesPerCommit(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
		                                           FETCH_KEYS_BYTES_PER_COMMIT_HISTOGRAM,
		                                           Histogram::Unit::bytes)) {}
	} fetchKeysHistograms;

	Reference<Histogram> tlogCursorReadsLatencyHistogram;
	Reference<Histogram> ssVersionLockLatencyHistogram;
	Reference<Histogram> eagerReadsLatencyHistogram;
	Reference<Histogram> fetchKeysPTreeUpdatesLatencyHistogram;
	Reference<Histogram> tLogMsgsPTreeUpdatesLatencyHistogram;
	Reference<Histogram> storageUpdatesDurableLatencyHistogram;
	Reference<Histogram> storageCommitLatencyHistogram;
	Reference<Histogram> ssDurableVersionUpdateLatencyHistogram;
	Reference<Histogram> readRangeBytesReturnedHistogram;
	Reference<Histogram> readRangeBytesLimitHistogram;
	Reference<Histogram> readRangeKVPairsReturnedHistogram;
	Reference<Histogram> readRangePrefixLengthHistogram;
	void insertTenant(TenantMapEntry const& tenant, Version version, bool persist);
	void clearTenants(StringRef startTenant, StringRef endTenant, Version version);

	void checkTenantEntry(Version version, TenantInfo tenant, bool lockAware);

	std::vector<StorageServerShard> getStorageServerShards(KeyRangeRef range);
	std::shared_ptr<MoveInShard> getMoveInShard(const UID& dataMoveId, const Version version);

	class CurrentRunningFetchKeys {
		std::unordered_map<UID, double> startTimeMap;
		std::unordered_map<UID, KeyRange> keyRangeMap;

		static const StringRef emptyString;
		static const KeyRangeRef emptyKeyRange;

	public:
		void recordStart(const UID id, const KeyRange& keyRange) {
			startTimeMap[id] = now();
			keyRangeMap[id] = keyRange;
		}

		void recordFinish(const UID id) {
			startTimeMap.erase(id);
			keyRangeMap.erase(id);
		}

		template <class Visit>
		void visit(Visit found) const {
			for (const auto& [id, since] : startTimeMap) {
				found(since, keyRangeMap.at(id));
			}
		}

		int numRunning() const { return startTimeMap.size(); }
	} currentRunningFetchKeys;

	Tag tag;
	std::vector<std::pair<Version, Tag>> history;
	std::vector<std::pair<Version, Tag>> allHistory;
	Version poppedAllAfter;
	double cpuUsage;
	double diskUsage;

	CrustaceanJournal& getJournal() { return journal; }
	VersionedData const& data() const { return versionedData; }
	VersionedData& mutableData() { return versionedData; }

	mutable double old_rate = 1.0;
	double currentRate() const {
		const uint64_t server[2] = { thisServerID.first(), thisServerID.second() };
		old_rate = crustacean_storage_rate(server,
		                                   old_rate,
		                                   version.get() - durableVersion.get(),
		                                   { SERVER_KNOBS->STORAGE_DURABILITY_LAG_SOFT_MAX,
		                                     SERVER_KNOBS->STORAGE_DURABILITY_LAG_HARD_MAX });
		return old_rate;
	}

	void addMutationToMutationLogOrStorage(
	    Version ver,
	    MutationRef m); // Appends m to mutationLog@ver, or to storage if ver==invalidVersion
	void byteSampleApplyMutation(MutationRef const& m, Version ver);
	void byteSampleApplySet(KeyValueRef kv, Version ver);
	void byteSampleApplyClear(KeyRangeRef range, Version ver);

	void popVersion(Version v, bool popAllTags = false) {
		if (logSystem && !isTss()) {
			const std::vector<CrustaceanTagTenure> held = toTenures(history);
			const std::vector<CrustaceanTagTenure> every = toTenures(allHistory);
			struct Pops {
				ILogSystem* logs;
				Version version;
			} pops{ logSystem.getPtr(), v };
			const CrustaceanPopped popped = crustacean_storage_pop(
			    { v, poppedAllAfter, popAllTags },
			    { held.data(), held.size() },
			    { every.data(), every.size() },
			    CrustaceanTag::from(tag),
			    { &pops, [](void* context, CrustaceanTag tag) {
				     auto* pops = static_cast<Pops*>(context);
				     pops->logs->pop(pops->version, tag.decoded());
			     } });
			history.erase(history.begin() + popped.held, history.end());
			poppedAllAfter = popped.everyTagAfter;
		}
	}

	typedef CrustaceanStoragePage LogEntry;

	LogEntry addVersionToMutationLog(Version version) {
		if (journal.open(version)) {
			counters.bytesInput += VERSION_OVERHEAD;
		}
		return { version };
	}

	MutationRef addMutationToMutationLog(LogEntry const& entry, MutationRef const& mutation) {
		byteSampleApplyMutation(mutation, entry.version);
		counters.bytesInput += mvccStorageBytes(mutation);
		return journal.append(entry.version, mutation);
	}

	void setTssPair(UID pairId) {
		tssPairID = Optional<UID>(pairId);
		if (g_network->isSimulated() && !g_simulator->speedUpSimulation &&
		    g_simulator->tssMode >= ISimulator::TSSMode::EnabledAddDelay) {
			tssFaultInjectTime = now() + deterministicRandom()->randomInt(60, 300);
			TraceEvent(SevWarnAlways, "TSSInjectFaultEnabled", thisServerID)
			    .detail("Mode", g_simulator->tssMode)
			    .detail("At", tssFaultInjectTime.get());
		}
	}
	bool isTSSInQuarantine() const { return tssPairID.present() && tssInQuarantine; }

	void startTssQuarantine() {
		if (!tssInQuarantine) {
			storage.makeTssQuarantineDurable();
		}
		tssInQuarantine = true;
	}

	StorageServerDisk storage;

	KeyRangeMap<Reference<ShardInfo>> shards;
	std::unordered_map<int64_t, SSPhysicalShard> physicalShards;
	uint64_t shardChangeCounter; // max( shards->changecounter )

	KeyRangeMap<bool> cachedRangeMap; // indicates if a key-range is being cached

	KeyRangeMap<std::vector<Reference<ChangeFeedInfo>>> keyChangeFeed;
	std::unordered_map<Key, Reference<ChangeFeedInfo>> uidChangeFeed;
	Deque<std::pair<std::vector<Key>, Version>> changeFeedVersions;
	std::map<UID, PromiseStream<Key>> changeFeedDestroys;
	std::set<Key> currentChangeFeeds;
	std::set<Key> fetchingChangeFeeds;
	std::unordered_map<NetworkAddress, std::unordered_map<UID, Version>> changeFeedClientVersions;
	std::unordered_map<Key, Version> changeFeedCleanupDurable;
	int64_t activeFeedQueries = 0;
	int64_t changeFeedMemoryBytes = 0;
	std::deque<std::pair<Version, int64_t>> feedMemoryBytesByVersion;
	CoalescedKeyRangeMap<Version> newestAvailableVersion;

	CoalescedKeyRangeMap<Version> newestDirtyVersion; // Similar to newestAvailableVersion, but includes (only) keys
	Version lastTLogVersion, lastVersionWithData, restoredVersion, prevVersion;
	NotifiedVersion version;
	NotifiedVersion desiredOldestVersion; // We can increase oldestVersion (and then durableVersion) to this version
	NotifiedVersion oldestVersion; // See also storageVersion()
	NotifiedVersion durableVersion; // At least this version will be readable from storage after a power failure
	Version storageMinRecoverVersion = 0;
	Version rebootAfterDurableVersion;
	int8_t primaryLocality;
	NotifiedVersion knownCommittedVersion;

	Deque<std::pair<Version, Version>> recoveryVersionSkips;
	int64_t versionLag; // An estimate for how many versions it takes for the data to move from the logs to this storage

	Optional<UID> sourceTLogID; // the tLog from which the latest batch of versions were fetched

	ProtocolVersion logProtocol;

	Reference<ILogSystem> logSystem;
	Reference<ILogSystem::IPeekCursor> logCursor;
	Version initialClusterVersion = 1;
	UID thisServerID;
	Optional<UID> tssPairID; // if this server is a tss, this is the id of its (ss) pair
	Optional<UID> ssPairID; // if this server is an ss, this is the id of its (tss) pair
	Optional<double> tssFaultInjectTime;
	bool tssInQuarantine;

	Key sk;
	Reference<AsyncVar<ServerDBInfo> const> db;
	Database cx;
	ActorCollection actors;

	CoalescedKeyRangeMap<bool, int64_t, KeyBytesMetric<int64_t>> byteSampleClears;
	AsyncVar<bool> byteSampleClearsTooLarge;
	Future<Void> byteSampleRecovery;
	Future<Void> durableInProgress;

	AsyncMap<Key, bool> watches;
	AsyncMap<int64_t, bool> tenantWatches;
	int64_t watchBytes;
	int64_t numWatches;
	AsyncVar<bool> noRecentUpdates;
	double lastUpdate;

	std::string folder;
	std::string checkpointFolder;
	std::string fetchedCheckpointFolder;
	UpdateEagerReadInfo* updateEagerReads;

	FlowLock durableVersionLock;
	FlowLock fetchKeysParallelismLock;
	FlowLock fetchKeysParallelismChangeFeedLock;
	int64_t fetchKeysBytesBudget;
	AsyncVar<bool> fetchKeysBudgetUsed;
	int64_t fetchKeysTotalCommitBytes;
	std::vector<Promise<FetchInjectionInfo*>> readyFetchKeys;

	FlowLock serveFetchCheckpointParallelismLock;

	std::unordered_map<UID, std::shared_ptr<MoveInShard>> moveInShards;

	Reference<PriorityMultiLock> ssLock;
	std::vector<int> readPriorityRanks;

	Future<PriorityMultiLock::Lock> getReadLock(const Optional<ReadOptions>& options) {
		int readType = (int)(options.present() ? options.get().type : ReadType::NORMAL);
		readType = std::clamp<int>(readType, 0, readPriorityRanks.size() - 1);
		return ssLock->lock(readPriorityRanks[readType]);
	}

	FlowLock serveAuditStorageParallelismLock;

	int64_t instanceID;

	Promise<Void> otherError;
	Promise<Void> coreStarted;
	bool shuttingDown;

	Promise<Void> registerInterfaceAcceptingRequests;
	Future<Void> interfaceRegistered;

	bool behind;
	bool versionBehind;

	bool debug_inApplyUpdate;
	double debug_lastValidateTime;

	int64_t lastBytesInputEBrake;
	Version lastDurableVersionEBrake;

	int maxQueryQueue;
	int getAndResetMaxQueryQueueSize() {
		int val = maxQueryQueue;
		maxQueryQueue = 0;
		return val;
	}

	TransactionTagCounter transactionTagCounter;
	BusiestWriteTagContext busiestWriteTagContext;

	Optional<LatencyBandConfig> latencyBandConfig;

	Optional<EncryptionAtRestMode> encryptionMode;

	struct Counters {
		CounterCollection cc;
		Counter allQueries, systemKeyQueries, getKeyQueries, getValueQueries, getRangeQueries, getRangeSystemKeyQueries,
		    getRangeStreamQueries, finishedQueries, lowPriorityQueries, rowsQueried, bytesQueried, watchQueries,
		    emptyQueries, feedRowsQueried, feedBytesQueried, feedStreamQueries, rejectedFeedStreamQueries,
		    feedVersionQueries;
		Counter getMappedRangeBytesQueried, finishedGetMappedRangeSecondaryQueries, getMappedRangeQueries,
		    finishedGetMappedRangeQueries;
		Counter bytesInput;
		Counter logicalBytesInput;
		Counter logicalBytesMoveInOverhead;
		Counter kvCommitLogicalBytes;
		Counter kvClearRanges;
		Counter kvClearSingleKey;
		Counter kvSystemClearRanges;
		Counter bytesDurable;
		Counter bytesFetched;
		Counter mutationBytes;
		Counter feedBytesFetched;

		Counter sampledBytesCleared;
		Counter kvFetched;
		Counter mutations, setMutations, clearRangeMutations, atomicMutations, changeFeedMutations,
		    changeFeedMutationsDurable;
		Counter updateBatches, updateVersions;
		Counter loops;
		Counter fetchWaitingMS, fetchWaitingCount, fetchExecutingMS, fetchExecutingCount;
		Counter readsRejected;
		Counter wrongShardServer;
		Counter fetchedVersions;
		Counter fetchesFromLogs;
		Counter quickGetValueHit, quickGetValueMiss, quickGetKeyValuesHit, quickGetKeyValuesMiss;
		Counter kvScanBytes;
		Counter kvGetBytes;
		Counter eagerReadsKeys;
		Counter kvGets;
		Counter kvScans;
		Counter kvCommits;
		Counter changeFeedDiskReads;
		Counter changeServerKeysAssigned;
		Counter changeServerKeysUnassigned;
		Counter pTreeSets;
		Counter pTreeClears;
		Counter pTreeClearSplits;

		LatencySample readLatencySample;
		LatencySample readKeyLatencySample;
		LatencySample readValueLatencySample;
		LatencySample readRangeLatencySample;
		LatencySample readVersionWaitSample;
		LatencySample readQueueWaitSample;
		LatencySample kvReadRangeLatencySample;
		LatencySample updateLatencySample;

		LatencyBands readLatencyBands;
		LatencySample mappedRangeSample; // Samples getMappedRange latency
		LatencySample mappedRangeRemoteSample; // Samples getMappedRange remote subquery latency
		LatencySample mappedRangeLocalSample; // Samples getMappedRange local subquery latency

		Counters(StorageServer* self)
		  : cc("StorageServer", self->thisServerID.toString()), allQueries("QueryQueue", cc),
		    systemKeyQueries("SystemKeyQueries", cc), getKeyQueries("GetKeyQueries", cc),
		    getValueQueries("GetValueQueries", cc), getRangeQueries("GetRangeQueries", cc),
		    getRangeSystemKeyQueries("GetRangeSystemKeyQueries", cc),
		    getMappedRangeQueries("GetMappedRangeQueries", cc), getRangeStreamQueries("GetRangeStreamQueries", cc),
		    finishedQueries("FinishedQueries", cc), lowPriorityQueries("LowPriorityQueries", cc),
		    rowsQueried("RowsQueried", cc), bytesQueried("BytesQueried", cc), watchQueries("WatchQueries", cc),
		    emptyQueries("EmptyQueries", cc), feedRowsQueried("FeedRowsQueried", cc),
		    feedBytesQueried("FeedBytesQueried", cc), feedStreamQueries("FeedStreamQueries", cc),
		    rejectedFeedStreamQueries("RejectedFeedStreamQueries", cc), feedVersionQueries("FeedVersionQueries", cc),
		    bytesInput("BytesInput", cc), logicalBytesInput("LogicalBytesInput", cc),
		    logicalBytesMoveInOverhead("LogicalBytesMoveInOverhead", cc),
		    kvCommitLogicalBytes("KVCommitLogicalBytes", cc), kvClearRanges("KVClearRanges", cc),
		    kvClearSingleKey("KVClearSingleKey", cc), kvSystemClearRanges("KVSystemClearRanges", cc),
		    bytesDurable("BytesDurable", cc), bytesFetched("BytesFetched", cc), mutationBytes("MutationBytes", cc),
		    feedBytesFetched("FeedBytesFetched", cc), sampledBytesCleared("SampledBytesCleared", cc),
		    kvFetched("KVFetched", cc), mutations("Mutations", cc), setMutations("SetMutations", cc),
		    clearRangeMutations("ClearRangeMutations", cc), atomicMutations("AtomicMutations", cc),
		    changeFeedMutations("ChangeFeedMutations", cc),
		    changeFeedMutationsDurable("ChangeFeedMutationsDurable", cc), updateBatches("UpdateBatches", cc),
		    updateVersions("UpdateVersions", cc), loops("Loops", cc), fetchWaitingMS("FetchWaitingMS", cc),
		    fetchWaitingCount("FetchWaitingCount", cc), fetchExecutingMS("FetchExecutingMS", cc),
		    fetchExecutingCount("FetchExecutingCount", cc), readsRejected("ReadsRejected", cc),
		    wrongShardServer("WrongShardServer", cc), fetchedVersions("FetchedVersions", cc),
		    fetchesFromLogs("FetchesFromLogs", cc), quickGetValueHit("QuickGetValueHit", cc),
		    quickGetValueMiss("QuickGetValueMiss", cc), quickGetKeyValuesHit("QuickGetKeyValuesHit", cc),
		    quickGetKeyValuesMiss("QuickGetKeyValuesMiss", cc), kvScanBytes("KVScanBytes", cc),
		    kvGetBytes("KVGetBytes", cc), eagerReadsKeys("EagerReadsKeys", cc), kvGets("KVGets", cc),
		    kvScans("KVScans", cc), kvCommits("KVCommits", cc), changeFeedDiskReads("ChangeFeedDiskReads", cc),
		    getMappedRangeBytesQueried("GetMappedRangeBytesQueried", cc),
		    finishedGetMappedRangeQueries("FinishedGetMappedRangeQueries", cc),
		    finishedGetMappedRangeSecondaryQueries("FinishedGetMappedRangeSecondaryQueries", cc),
		    pTreeSets("PTreeSets", cc), pTreeClears("PTreeClears", cc), pTreeClearSplits("PTreeClearSplits", cc),
		    changeServerKeysAssigned("ChangeServerKeysAssigned", cc),
		    changeServerKeysUnassigned("ChangeServerKeysUnassigned", cc),
		    readLatencySample("ReadLatencyMetrics",
		                      self->thisServerID,
		                      SERVER_KNOBS->LATENCY_METRICS_LOGGING_INTERVAL,
		                      SERVER_KNOBS->LATENCY_SKETCH_ACCURACY),
		    readKeyLatencySample("GetKeyMetrics",
		                         self->thisServerID,
		                         SERVER_KNOBS->LATENCY_METRICS_LOGGING_INTERVAL,
		                         SERVER_KNOBS->LATENCY_SKETCH_ACCURACY),
		    readValueLatencySample("GetValueMetrics",
		                           self->thisServerID,
		                           SERVER_KNOBS->LATENCY_METRICS_LOGGING_INTERVAL,
		                           SERVER_KNOBS->LATENCY_SKETCH_ACCURACY),
		    readRangeLatencySample("GetRangeMetrics",
		                           self->thisServerID,
		                           SERVER_KNOBS->LATENCY_METRICS_LOGGING_INTERVAL,
		                           SERVER_KNOBS->LATENCY_SKETCH_ACCURACY),
		    readVersionWaitSample("ReadVersionWaitMetrics",
		                          self->thisServerID,
		                          SERVER_KNOBS->LATENCY_METRICS_LOGGING_INTERVAL,
		                          SERVER_KNOBS->LATENCY_SKETCH_ACCURACY),
		    readQueueWaitSample("ReadQueueWaitMetrics",
		                        self->thisServerID,
		                        SERVER_KNOBS->LATENCY_METRICS_LOGGING_INTERVAL,
		                        SERVER_KNOBS->LATENCY_SKETCH_ACCURACY),
		    readLatencyBands("ReadLatencyBands", self->thisServerID, SERVER_KNOBS->STORAGE_LOGGING_DELAY),
		    mappedRangeSample("GetMappedRangeMetrics",
		                      self->thisServerID,
		                      SERVER_KNOBS->LATENCY_METRICS_LOGGING_INTERVAL,
		                      SERVER_KNOBS->LATENCY_SKETCH_ACCURACY),
		    mappedRangeRemoteSample("GetMappedRangeRemoteMetrics",
		                            self->thisServerID,
		                            SERVER_KNOBS->LATENCY_METRICS_LOGGING_INTERVAL,
		                            SERVER_KNOBS->LATENCY_SKETCH_ACCURACY),
		    mappedRangeLocalSample("GetMappedRangeLocalMetrics",
		                           self->thisServerID,
		                           SERVER_KNOBS->LATENCY_METRICS_LOGGING_INTERVAL,
		                           SERVER_KNOBS->LATENCY_SKETCH_ACCURACY),
		    kvReadRangeLatencySample("KVGetRangeMetrics",
		                             self->thisServerID,
		                             SERVER_KNOBS->LATENCY_METRICS_LOGGING_INTERVAL,
		                             SERVER_KNOBS->LATENCY_SKETCH_ACCURACY),
		    updateLatencySample("UpdateLatencyMetrics",
		                        self->thisServerID,
		                        SERVER_KNOBS->LATENCY_METRICS_LOGGING_INTERVAL,
		                        SERVER_KNOBS->LATENCY_SKETCH_ACCURACY) {
			specialCounter(cc, "LastTLogVersion", [self]() { return self->lastTLogVersion; });
			specialCounter(cc, "Version", [self]() { return self->version.get(); });
			specialCounter(cc, "StorageVersion", [self]() { return self->storageVersion(); });
			specialCounter(cc, "DurableVersion", [self]() { return self->durableVersion.get(); });
			specialCounter(cc, "DesiredOldestVersion", [self]() { return self->desiredOldestVersion.get(); });
			specialCounter(cc, "VersionLag", [self]() { return self->versionLag; });
			specialCounter(cc, "LocalRate", [self] { return int64_t(self->currentRate() * 100); });

			specialCounter(cc, "BytesReadSampleCount", [self]() { return self->metrics.readsWaiting(); });
			specialCounter(
			    cc, "FetchKeysFetchActive", [self]() { return self->fetchKeysParallelismLock.activePermits(); });
			specialCounter(cc, "FetchKeysWaiting", [self]() { return self->fetchKeysParallelismLock.waiters(); });
			specialCounter(cc, "FetchKeysChangeFeedFetchActive", [self]() {
				return self->fetchKeysParallelismChangeFeedLock.activePermits();
			});
			specialCounter(cc, "FetchKeysFullFetchWaiting", [self]() {
				return self->fetchKeysParallelismChangeFeedLock.waiters();
			});
			specialCounter(cc, "ServeFetchCheckpointActive", [self]() {
				return self->serveFetchCheckpointParallelismLock.activePermits();
			});
			specialCounter(cc, "ServeFetchCheckpointWaiting", [self]() {
				return self->serveFetchCheckpointParallelismLock.waiters();
			});
			specialCounter(cc, "ServeValidateStorageActive", [self]() {
				return self->serveAuditStorageParallelismLock.activePermits();
			});
			specialCounter(cc, "ServeValidateStorageWaiting", [self]() {
				return self->serveAuditStorageParallelismLock.waiters();
			});
			specialCounter(cc, "QueryQueueMax", [self]() { return self->getAndResetMaxQueryQueueSize(); });
			specialCounter(cc, "BytesStored", [self]() { return self->metrics.bytes(allKeys); });
			specialCounter(cc, "ActiveWatches", [self]() { return self->numWatches; });
			specialCounter(cc, "WatchBytes", [self]() { return self->watchBytes; });
			specialCounter(cc, "KvstoreSizeTotal", [self]() { return std::get<0>(self->storage.getSize()); });
			specialCounter(cc, "KvstoreNodeTotal", [self]() { return std::get<1>(self->storage.getSize()); });
			specialCounter(cc, "KvstoreInlineKey", [self]() { return std::get<2>(self->storage.getSize()); });
			specialCounter(cc, "ActiveChangeFeeds", [self]() { return self->uidChangeFeed.size(); });
			specialCounter(cc, "ActiveChangeFeedQueries", [self]() { return self->activeFeedQueries; });
			specialCounter(cc, "ChangeFeedMemoryBytes", [self]() { return self->changeFeedMemoryBytes; });
		}
	} counters;
	int64_t bytesRestored = 0;

	Reference<EventCacheHolder> storageServerSourceTLogIDEventHolder;

	StorageServer(IKeyValueStore* storage,
	              Reference<AsyncVar<ServerDBInfo> const> const& db,
	              StorageServerInterface const& ssi)
	  : shardAware(false), tlogCursorReadsLatencyHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                                               TLOG_CURSOR_READS_LATENCY_HISTOGRAM,
	                                                                               Histogram::Unit::milliseconds)),
	    ssVersionLockLatencyHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                          SS_VERSION_LOCK_LATENCY_HISTOGRAM,
	                                                          Histogram::Unit::milliseconds)),
	    eagerReadsLatencyHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                       EAGER_READS_LATENCY_HISTOGRAM,
	                                                       Histogram::Unit::milliseconds)),
	    fetchKeysPTreeUpdatesLatencyHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                                  FETCH_KEYS_PTREE_UPDATES_LATENCY_HISTOGRAM,
	                                                                  Histogram::Unit::milliseconds)),
	    tLogMsgsPTreeUpdatesLatencyHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                                 TLOG_MSGS_PTREE_UPDATES_LATENCY_HISTOGRAM,
	                                                                 Histogram::Unit::milliseconds)),
	    storageUpdatesDurableLatencyHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                                  STORAGE_UPDATES_DURABLE_LATENCY_HISTOGRAM,
	                                                                  Histogram::Unit::milliseconds)),
	    storageCommitLatencyHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                          STORAGE_COMMIT_LATENCY_HISTOGRAM,
	                                                          Histogram::Unit::milliseconds)),
	    ssDurableVersionUpdateLatencyHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                                   SS_DURABLE_VERSION_UPDATE_LATENCY_HISTOGRAM,
	                                                                   Histogram::Unit::milliseconds)),
	    readRangeBytesReturnedHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                            SS_READ_RANGE_BYTES_RETURNED_HISTOGRAM,
	                                                            Histogram::Unit::bytes)),
	    readRangeBytesLimitHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                         SS_READ_RANGE_BYTES_LIMIT_HISTOGRAM,
	                                                         Histogram::Unit::bytes)),
	    readRangeKVPairsReturnedHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                              SS_READ_RANGE_KV_PAIRS_RETURNED_HISTOGRAM,
	                                                              Histogram::Unit::bytes)),
	    readRangePrefixLengthHistogram(Histogram::getHistogram(STORAGESERVER_HISTOGRAM_GROUP,
	                                                           SS_READ_RANGE_PREFIX_LENGTH_HISTOGRAM,
	                                                           Histogram::Unit::countLinear,
	                                                           0,
	                                                           50)),
	    tag(invalidTag), poppedAllAfter(std::numeric_limits<Version>::max()), cpuUsage(0.0), diskUsage(0.0),
	    storage(this, storage), shardChangeCounter(0), lastTLogVersion(0), lastVersionWithData(0), restoredVersion(0),
	    prevVersion(0), rebootAfterDurableVersion(std::numeric_limits<Version>::max()),
	    primaryLocality(tagLocalityInvalid), knownCommittedVersion(0), versionLag(0), logProtocol(0),
	    thisServerID(ssi.id()), tssInQuarantine(false), db(db), actors(false),
	    trackShardAssignmentMinVersion(invalidVersion), byteSampleClears(false, "\xff\xff\xff"_sr),
	    durableInProgress(Void()), watchBytes(0), numWatches(0), noRecentUpdates(false), lastUpdate(now()),
	    updateEagerReads(nullptr), fetchKeysParallelismLock(SERVER_KNOBS->FETCH_KEYS_PARALLELISM),
	    fetchKeysParallelismChangeFeedLock(SERVER_KNOBS->FETCH_KEYS_PARALLELISM_CHANGE_FEED),
	    fetchKeysBytesBudget(SERVER_KNOBS->STORAGE_FETCH_BYTES), fetchKeysBudgetUsed(false),
	    fetchKeysTotalCommitBytes(0),
	    serveFetchCheckpointParallelismLock(SERVER_KNOBS->SERVE_FETCH_CHECKPOINT_PARALLELISM),
	    ssLock(makeReference<PriorityMultiLock>(SERVER_KNOBS->STORAGE_SERVER_READ_CONCURRENCY,
	                                            SERVER_KNOBS->STORAGESERVER_READ_PRIORITIES)),
	    serveAuditStorageParallelismLock(SERVER_KNOBS->SERVE_AUDIT_STORAGE_PARALLELISM),
	    instanceID(deterministicRandom()->randomUniqueID().first()), shuttingDown(false), behind(false),
	    versionBehind(false), debug_inApplyUpdate(false), debug_lastValidateTime(0), lastBytesInputEBrake(0),
	    lastDurableVersionEBrake(0), maxQueryQueue(0), transactionTagCounter(ssi.id()),
	    busiestWriteTagContext(ssi.id()), counters(this),
	    storageServerSourceTLogIDEventHolder(
	        makeReference<EventCacheHolder>(ssi.id().toString() + "/StorageServerSourceTLogID")) {
		readPriorityRanks = parseStringToVector<int>(SERVER_KNOBS->STORAGESERVER_READTYPE_PRIORITY_MAP, ',');
		ASSERT(readPriorityRanks.size() > (int)ReadType::MAX);
		version.initMetric("StorageServer.Version"_sr, counters.cc.getId());
		oldestVersion.initMetric("StorageServer.OldestVersion"_sr, counters.cc.getId());
		durableVersion.initMetric("StorageServer.DurableVersion"_sr, counters.cc.getId());
		desiredOldestVersion.initMetric("StorageServer.DesiredOldestVersion"_sr, counters.cc.getId());

		newestAvailableVersion.insert(allKeys, invalidVersion);
		newestDirtyVersion.insert(allKeys, invalidVersion);
		if (storage->shardAware()) {
			addShard(ShardInfo::newShard(this, StorageServerShard::notAssigned(allKeys)));
		} else {
			addShard(ShardInfo::newNotAssigned(allKeys));
		}

		cx = openDBOnServer(db, TaskPriority::DefaultEndpoint, LockAware::True);

		this->storage.kvCommitLogicalBytes = &counters.kvCommitLogicalBytes;
		this->storage.kvClearRanges = &counters.kvClearRanges;
		this->storage.kvClearSingleKey = &counters.kvClearSingleKey;
		this->storage.kvGets = &counters.kvGets;
		this->storage.kvScans = &counters.kvScans;
		this->storage.kvCommits = &counters.kvCommits;

	}
	void addRangeToPhysicalShard(Reference<ShardInfo> newRange) {
		if (!shardAware || newRange->notAssigned()) {
			return;
		}

		auto [it, ignored] =
		    physicalShards.insert(std::make_pair(newRange->desiredShardId, SSPhysicalShard(newRange->desiredShardId)));
		it->second.addRange(newRange);
	}

	void removeRangeFromPhysicalShard(Reference<ShardInfo> range) {
		if (!range.isValid() || !shardAware || range->notAssigned()) {
			return;
		}

		auto it = physicalShards.find(range->desiredShardId);
		ASSERT(it != physicalShards.end());
		it->second.removeRange(range);
	}
	void addShard(ShardInfo* newShard) {
		ASSERT(!newShard->keys.empty());
		newShard->changeCounter = ++shardChangeCounter;

		if (shardAware && newShard->notAssigned()) {
			auto sh = shards.intersectingRanges(newShard->keys);
			for (auto it = sh.begin(); it != sh.end(); ++it) {
				if (it->value().isValid() && !it->value()->notAssigned()) {
					TraceEvent(SevVerbose, "StorageServerAddShardClear")
					    .detail("NewShardRange", newShard->keys)
					    .detail("Range", it->value()->keys)
					    .detail("ShardID", format("%016llx", it->value()->desiredShardId))
					    .detail("NewShardID", format("%016llx", newShard->desiredShardId))
					    .detail("NewShardActualID", format("%016llx", newShard->shardId));
					removeRangeFromPhysicalShard(it->value());
				}
			}
		}

		Reference<ShardInfo> rShard(newShard);
		shards.insert(newShard->keys, rShard);
		addRangeToPhysicalShard(rShard);
	}
	void addMutation(Version version,
	                 bool fromFetch,
	                 MutationRef const& mutation,
	                 MutationRefAndCipherKeys const& encryptedMutation,
	                 KeyRangeRef const& shard,
	                 UpdateEagerReadInfo* eagerReads);
	void setInitialVersion(Version ver) {
		version = ver;
		desiredOldestVersion = ver;
		oldestVersion = ver;
		durableVersion = ver;
		storageMinRecoverVersion = ver;
		lastVersionWithData = ver;
		restoredVersion = ver;

		mutableData().createNewVersion(ver);
		mutableData().forgetVersionsBefore(ver);
	}

	bool isTss() const { return tssPairID.present(); }

	bool isSSWithTSSPair() const { return ssPairID.present(); }

	void setSSWithTssPair(UID idOfTSS) { ssPairID = Optional<UID>(idOfTSS); }

	void clearSSWithTssPair() { ssPairID = Optional<UID>(); }
	Version storageVersion() const { return oldestVersion.get(); }

	bool isReadable(KeyRangeRef const& keys) const override {
		auto sh = shards.intersectingRanges(keys);
		for (auto i = sh.begin(); i != sh.end(); ++i)
			if (!i->value()->isReadable())
				return false;
		return true;
	}

	void checkChangeCounter(uint64_t oldShardChangeCounter, KeyRef const& key) {
		if (oldShardChangeCounter != shardChangeCounter && shards[key]->changeCounter > oldShardChangeCounter) {
			CODE_PROBE(true, "shard change during getValueQ");
			throw wrong_shard_server();
		}
	}

	void checkChangeCounter(uint64_t oldShardChangeCounter, KeyRangeRef const& keys) {
		if (oldShardChangeCounter != shardChangeCounter) {
			auto sh = shards.intersectingRanges(keys);
			for (auto i = sh.begin(); i != sh.end(); ++i)
				if (i->value()->changeCounter > oldShardChangeCounter) {
					CODE_PROBE(true, "shard change during range operation");
					throw wrong_shard_server();
				}
		}
	}

	Counter::Value queueSize() const { return counters.bytesInput.getValue() - counters.bytesDurable.getValue(); }
	double getPenalty() const override {
		return crustacean_storage_penalty(
		    queueSize(),
		    currentRate(),
		    { SERVER_KNOBS->TARGET_BYTES_PER_STORAGE_SERVER, SERVER_KNOBS->SPRING_BYTES_STORAGE_SERVER });
	}
	Future<Void> getQueryDelay() {
		if ((version.get() - durableVersion.get() > SERVER_KNOBS->LOW_PRIORITY_DURABILITY_LAG) ||
		    (queueSize() > SERVER_KNOBS->LOW_PRIORITY_STORAGE_QUEUE_BYTES)) {
			++counters.lowPriorityQueries;
			return delay(0, TaskPriority::LowPriorityRead);
		}
		return delay(0, TaskPriority::DefaultEndpoint);
	}

	template <class Reply>
	using isLoadBalancedReply = std::is_base_of<LoadBalancedReply, Reply>;

	template <class Reply>
	typename std::enable_if<isLoadBalancedReply<Reply>::value, void>::type
	sendErrorWithPenalty(const ReplyPromise<Reply>& promise, const Error& err, double penalty) {
		if (err.code() == error_code_wrong_shard_server) {
			++counters.wrongShardServer;
		}
		Reply reply;
		reply.error = err;
		reply.penalty = penalty;
		promise.send(reply);
	}

	template <class Reply>
	typename std::enable_if<!isLoadBalancedReply<Reply>::value, void>::type
	sendErrorWithPenalty(const ReplyPromise<Reply>& promise, const Error& err, double) {
		if (err.code() == error_code_wrong_shard_server) {
			++counters.wrongShardServer;
		}
		promise.sendError(err);
	}

	template <class Request>
	bool shouldRead(const Request& request) {
		const bool refused = isTSSInQuarantine() || crustacean_storage_refuses(
		                                                currentRate(),
		                                                { SERVER_KNOBS->STORAGE_DURABILITY_LAG_REJECT_THRESHOLD,
		                                                  SERVER_KNOBS->STORAGE_DURABILITY_LAG_MIN_RATE });
		if (refused) {
			sendErrorWithPenalty(request.reply, server_overloaded(), getPenalty());
			++counters.readsRejected;
		}
		return !refused;
	}

	template <class Request, class HandleFunction>
	Future<Void> readGuard(const Request& request, const HandleFunction& fun) {
		bool read = shouldRead(request);
		if (!read) {
			return Void();
		}
		return fun(this, request);
	}

	Version minFeedVersionForAddress(const NetworkAddress& addr) {
		auto& clientVersions = changeFeedClientVersions[addr];
		Version minVersion = version.get();
		for (auto& it : clientVersions) {
			minVersion = std::min(minVersion, it.second);
		}
		return minVersion;
	}
	void addFeedBytesAtVersion(int64_t bytes, Version version) {
		if (feedMemoryBytesByVersion.empty() || version != feedMemoryBytesByVersion.back().first) {
			ASSERT(feedMemoryBytesByVersion.empty() || version >= feedMemoryBytesByVersion.back().first);
			feedMemoryBytesByVersion.push_back({ version, 0 });
		}
		feedMemoryBytesByVersion.back().second += bytes;
		changeFeedMemoryBytes += bytes;
		if (SERVER_KNOBS->STORAGE_INCLUDE_FEED_STORAGE_QUEUE) {
			counters.bytesInput += bytes;
		}
	}

	void getSplitPoints(SplitRangeRequest const& req) override {
		try {
			checkTenantEntry(version.get(), req.tenantInfo, true);
			metrics.getSplitPoints(req, req.tenantInfo.prefix);
		} catch (Error& e) {
			req.reply.sendError(e);
		}
	}

	void maybeInjectTargetedRestart(Version v) {
		if (g_network->isSimulated() && !g_simulator->speedUpSimulation &&
		    now() > g_simulator->injectTargetedSSRestartTime &&
		    rebootAfterDurableVersion == std::numeric_limits<Version>::max()) {
			CODE_PROBE(true, "Injecting SS targeted restart");
			TraceEvent("SimSSInjectTargetedRestart", thisServerID).detail("Version", v);
			rebootAfterDurableVersion = v;
			g_simulator->injectTargetedSSRestartTime = std::numeric_limits<double>::max();
		}
	}

	bool maybeInjectDelay() {
		if (g_network->isSimulated() && !g_simulator->speedUpSimulation && now() > g_simulator->injectSSDelayTime) {
			CODE_PROBE(true, "Injecting SS targeted delay");
			TraceEvent("SimSSInjectDelay", thisServerID).log();
			g_simulator->injectSSDelayTime = std::numeric_limits<double>::max();
			return true;
		}
		return false;
	}

	Future<Void> waitMetricsTenantAware(const WaitMetricsRequest& req) override;

	void addActor(Future<Void> future) override { actors.add(future); }

	void getStorageMetrics(const GetStorageMetricsRequest& req) override {
		StorageBytes sb = storage.getStorageBytes();
		metrics.getStorageMetrics(req,
		                          sb,
		                          counters.bytesInput.getRate(),
		                          versionLag,
		                          lastUpdate,
		                          counters.bytesDurable.getValue(),
		                          counters.bytesInput.getValue());
	}
	std::vector<std::pair<Version, KeyRange>> shardAssignmentHistory;
	Version trackShardAssignmentMinVersion; // == invalidVersion means tracking stopped

	std::string printShardAssignmentHistory() {
		std::string toPrint = "";
		for (const auto& [version, range] : shardAssignmentHistory) {
			toPrint = toPrint + std::to_string(version) + " ";
		}
		return toPrint;
	}

	void startTrackShardAssignment(Version startVersion) {
		ASSERT(startVersion != invalidVersion);
		ASSERT(trackShardAssignmentMinVersion == invalidVersion);
		trackShardAssignmentMinVersion = startVersion;
		return;
	}

	void stopTrackShardAssignment() { trackShardAssignmentMinVersion = invalidVersion; }

	std::vector<std::pair<Version, KeyRangeRef>> getShardAssignmentHistory(Version early, Version later) {
		std::vector<std::pair<Version, KeyRangeRef>> res;
		for (const auto& shardAssignment : shardAssignmentHistory) {
			if (shardAssignment.first >= early && shardAssignment.first <= later) {
				TraceEvent(SevVerbose, "ShardAssignmentHistoryGetOne", thisServerID)
				    .detail("Keys", shardAssignment.second)
				    .detail("Version", shardAssignment.first);
				res.push_back(shardAssignment);
			} else {
				TraceEvent(SevVerbose, "ShardAssignmentHistoryGetSkip", thisServerID)
				    .detail("Keys", shardAssignment.second)
				    .detail("Version", shardAssignment.first)
				    .detail("EarlyVersion", early)
				    .detail("LaterVersion", later);
			}
		}
		TraceEvent(SevVerbose, "ShardAssignmentHistoryGetDone", thisServerID)
		    .detail("EarlyVersion", early)
		    .detail("LaterVersion", later)
		    .detail("HistoryTotalSize", shardAssignmentHistory.size())
		    .detail("HistoryTotal", printShardAssignmentHistory());
		return res;
	}
};

const StringRef StorageServer::CurrentRunningFetchKeys::emptyString = ""_sr;
const KeyRangeRef StorageServer::CurrentRunningFetchKeys::emptyKeyRange =
    KeyRangeRef(StorageServer::CurrentRunningFetchKeys::emptyString,
                StorageServer::CurrentRunningFetchKeys::emptyString);

void StorageServer::byteSampleApplyMutation(MutationRef const& m, Version ver) {
	if (m.type == MutationRef::ClearRange)
		byteSampleApplyClear(KeyRangeRef(m.param1, m.param2), ver);
	else if (m.type == MutationRef::SetValue)
		byteSampleApplySet(KeyValueRef(m.param1, m.param2), ver);
	else
		ASSERT(false); // Mutation of unknown type modfying byte sample
}

void sampleBytes(StorageServer* data, KeyRef key, int64_t size) {
	data->metrics.sample(key, size);
}
void restoreSampledBytes(StorageServer* data, KeyRef key, int64_t size) {
	data->metrics.restore(key, size);
}

bool validateRange(StorageServer::VersionedData::ViewAtVersion const& view,
                   KeyRangeRef range,
                   Version version,
                   UID id,
                   Version minInsertVersion) {
	KeyRef k;
	bool ok = true;
	bool kIsClear = false;
	auto i = view.lower_bound(range.begin);
	if (i != view.begin())
		--i;
	for (; i != view.end() && i.key() < range.end; ++i) {
		ASSERT(i.insertVersion() > minInsertVersion);
		if (kIsClear && i->isClearTo() ? i.key() <= k : i.key() < k) {
			TraceEvent(SevError, "InvalidRange", id)
			    .detail("Key1", k)
			    .detail("Key2", i.key())
			    .detail("Version", version);
			ok = false;
		}
		kIsClear = i->isClearTo();
		k = kIsClear ? i->getEndKey() : i.key();
	}
	return ok;
}

void validate(StorageServer* data, bool force = false) {
	try {
		if (!data->shuttingDown && (force || (EXPENSIVE_VALIDATION))) {
			data->newestAvailableVersion.validateCoalesced();
			data->newestDirtyVersion.validateCoalesced();

			for (auto s = data->shards.ranges().begin(); s != data->shards.ranges().end(); ++s) {
				TraceEvent(SevVerbose, "ValidateShard", data->thisServerID)
				    .detail("Range", s->range())
				    .detail("ShardID", format("%016llx", s->value()->shardId))
				    .detail("DesiredShardID", format("%016llx", s->value()->desiredShardId))
				    .detail("ShardRange", s->value()->keys)
				    .detail("ShardState", s->value()->debugDescribeState())
				    .log();
				ASSERT(s->value()->keys == s->range());
				ASSERT(!s->value()->keys.empty());
				if (data->shardAware) {
					s->value()->validate();
					if (!s->value()->notAssigned()) {
						auto it = data->physicalShards.find(s->value()->desiredShardId);
						ASSERT(it != data->physicalShards.end());
						ASSERT(it->second.hasRange(s->value()));
					}
				}
			}

			for (auto s = data->shards.ranges().begin(); s != data->shards.ranges().end(); ++s) {
				if (s->value()->isReadable()) {
					auto ar = data->newestAvailableVersion.intersectingRanges(s->range());
					for (auto a = ar.begin(); a != ar.end(); ++a) {
						TraceEvent(SevVerbose, "ValidateShardReadable", data->thisServerID)
						    .detail("Range", s->range())
						    .detail("ShardRange", s->value()->keys)
						    .detail("ShardState", s->value()->debugDescribeState())
						    .detail("AvailableRange", a->range())
						    .detail("AvailableVersion", a->value())
						    .log();
						ASSERT(a->value() == latestVersion);
					}
				}
			}
			ASSERT(data->data().getOldestVersion() == data->storageVersion());
			ASSERT(data->data().getLatestVersion() == data->version.get() ||
			       data->data().getLatestVersion() == data->version.get() + 1 ||
			       (data->debug_inApplyUpdate && data->data().getLatestVersion() > data->version.get()));

			auto latest = data->data().atLatest();
			for (auto s = data->shards.ranges().begin(); s != data->shards.ranges().end(); ++s) {
				ShardInfo* shard = s->value().getPtr();
				if (!shard->isInVersionedData()) {
					auto beginNext = latest.lower_bound(s->begin());
					auto endNext = latest.lower_bound(s->end());
					if (beginNext != endNext) {
						TraceEvent(SevError, "VF", data->thisServerID)
						    .detail("LastValidTime", data->debug_lastValidateTime)
						    .detail("KeyBegin", s->begin())
						    .detail("KeyEnd", s->end())
						    .detail("DbgState", shard->debugDescribeState())
						    .detail("FirstKey", beginNext.key())
						    .detail("LastKey", endNext != latest.end() ? endNext.key() : "End"_sr)
						    .detail("FirstInsertV", beginNext.insertVersion())
						    .detail("LastInsertV", endNext != latest.end() ? endNext.insertVersion() : invalidVersion);
					}
					ASSERT(beginNext == endNext);
				}

				if (shard->assigned() && data->shardAware) {
					TraceEvent(SevVerbose, "ValidateAssignedShard", data->thisServerID)
					    .detail("Range", shard->keys)
					    .detailf("ShardID", "%016llx", shard->shardId)
					    .detailf("DesiredShardID", "%016llx", shard->desiredShardId)
					    .detail("State", shard->debugDescribeState());
					ASSERT(shard->shardId != 0UL && shard->desiredShardId != 0UL);
				}
			}

			latest.validate();
			validateRange(latest, allKeys, data->version.get(), data->thisServerID, data->durableVersion.get());

			data->debug_lastValidateTime = now();
		}
	} catch (...) {
		TraceEvent(SevError, "ValidationFailure", data->thisServerID)
		    .detail("LastValidTime", data->debug_lastValidateTime);
		throw;
	}
}

void updateProcessStats(StorageServer* self) {
	if (g_network->isSimulated()) {
		self->cpuUsage = 100.0;
		self->diskUsage = 100.0;
		return;
	}

	SystemStatistics sysStats = getSystemStatistics();
	if (sysStats.initialized) {
		self->cpuUsage = 100 * sysStats.processCPUSeconds / sysStats.elapsed;
		self->diskUsage = 100 * std::max(0.0, (sysStats.elapsed - sysStats.processDiskIdleSeconds) / sysStats.elapsed);
	}
}
Version getLatestCommitVersion(VersionVector& ssLatestCommitVersions, Tag& tag) {
	Version commitVersion =
	    ssLatestCommitVersions.hasVersion(tag) ? ssLatestCommitVersions.getVersion(tag) : invalidVersion;
	return commitVersion;
}

KeyRange getShardKeyRange(StorageServer* data, const KeySelectorRef& sel);
#include "CrustaceanStorageReads.h"

void StorageServer::checkTenantEntry(Version version, TenantInfo tenantInfo, bool lockAware) {
	if (tenantInfo.hasTenant()) {
		ASSERT(version == latestVersion || (version >= tenantMap.oldestVersion && version <= this->version.get()));
		auto view = tenantMap.at(version);
		auto itr = view.find(tenantInfo.tenantId);
		if (itr == view.end()) {
			TraceEvent(SevWarn, "StorageTenantNotFound", thisServerID)
			    .detail("Tenant", tenantInfo.tenantId)
			    .backtrace();
			throw tenant_not_found();
		} else if (!lockAware && itr->lockState == TenantAPI::TenantLockState::LOCKED) {
			throw tenant_locked();
		}
	}
}

std::vector<StorageServerShard> StorageServer::getStorageServerShards(KeyRangeRef range) {
	std::vector<StorageServerShard> res;
	for (auto t : this->shards.intersectingRanges(range)) {
		res.push_back(t.value()->toStorageServerShard());
	}
	return res;
}

std::shared_ptr<MoveInShard> StorageServer::getMoveInShard(const UID& dataMoveId, const Version version) {
	for (auto& [id, moveInShard] : this->moveInShards) {
		if (moveInShard->dataMoveId() == dataMoveId && moveInShard->meta->createVersion == version) {
			return moveInShard;
		}
	}

	const UID id = deterministicRandom()->randomUniqueID();
	std::shared_ptr<MoveInShard> shard = std::make_shared<MoveInShard>(this, id, dataMoveId, version);
	auto [it, inserted] = this->moveInShards.emplace(id, shard);
	ASSERT(inserted);
	TraceEvent(SevDebug, "SSNewMoveInShard", this->thisServerID).detail("MoveInShard", shard->toString());
	return shard;
}

#include "CrustaceanStorageWatches.h"
#include "CrustaceanStorageCheckpoints.h"

MutationsAndVersionRef filterMutations(Arena& arena,
                                       EncryptedMutationsAndVersionRef const& m,
                                       KeyRange const& range,
                                       bool encrypted,
                                       int commonPrefixLength) {
	if (m.mutations.size() == 1 && m.mutations.back().param1 == lastEpochEndPrivateKey) {
		return MutationsAndVersionRef(m.mutations, m.version, m.knownCommittedVersion);
	}

	VectorRef<MutationRef> const& sent = encrypted && m.encrypted.present() ? m.encrypted.get() : m.mutations;
	int whole = 0;
	while (whole < m.mutations.size() &&
	       clipMutation(range, m.mutations[whole]).visible == CrustaceanVisible::Whole) {
		++whole;
	}
	if (whole == m.mutations.size()) {
		return MutationsAndVersionRef(sent, m.version, m.knownCommittedVersion);
	}

	arena.dependsOn(range.arena());
	VectorRef<MutationRef> seen = sent.slice(0, whole);
	for (int i = whole; i < m.mutations.size(); ++i) {
		CrustaceanClip clip = clipMutation(range, m.mutations[i]);
		if (clip.visible == CrustaceanVisible::Whole) {
			seen.push_back(arena, sent[i]);
		} else if (clip.visible == CrustaceanVisible::Part) {
			MutationRef part(MutationRef::ClearRange, toRef(clip.range.begin), toRef(clip.range.end));
			bool encrypts = encrypted && m.encrypted.present() && m.encrypted.get()[i].isEncrypted();
			seen.push_back(arena, encrypts ? part.encrypt(m.cipherKeys[i], arena, BlobCipherMetrics::TLOG) : part);
		}
	}
	return MutationsAndVersionRef(seen, m.version, m.knownCommittedVersion);
}
#define DEBUG_CF_TRACE false
#define DO_DEBUG_CF_MISSING false
#define DEBUG_CF_MISSING_CF ""_sr
#define DEBUG_CF_MISSING_KEY ""_sr
#define DEBUG_CF_MISSING_VERSION invalidVersion
#define DEBUG_CF_MISSING(cfId, keyRange, beginVersion, lastVersion)                                                    \
	DO_DEBUG_CF_MISSING&& cfId.printable().substr(0, 6) ==                                                             \
	        DEBUG_CF_MISSING_CF&& keyRange.contains(DEBUG_CF_MISSING_KEY) &&                                           \
	    beginVersion <= DEBUG_CF_MISSING_VERSION&& lastVersion >= DEBUG_CF_MISSING_VERSION
static std::deque<Standalone<EncryptedMutationsAndVersionRef>>::const_iterator searchChangeFeedStart(
    std::deque<Standalone<EncryptedMutationsAndVersionRef>> const& mutations,
    Version beginVersion,
    bool atLatest) {

	if (mutations.empty() || beginVersion > mutations.back().version) {
		return mutations.end();
	} else if (beginVersion <= mutations.front().version) {
		return mutations.begin();
	}

	EncryptedMutationsAndVersionRef searchKey;
	searchKey.version = beginVersion;
	if (atLatest) {
		int jump = 1;
		auto lastEnd = mutations.end();
		auto currentEnd = mutations.end() - 1;
		while (currentEnd > mutations.begin()) {
			if (beginVersion >= currentEnd->version) {
				break;
			}
			lastEnd = currentEnd + 1;
			jump = std::min((int)(currentEnd - mutations.begin()), jump);
			currentEnd -= jump;
			jump <<= 1;
		}
		auto ret = std::lower_bound(currentEnd, lastEnd, searchKey, EncryptedMutationsAndVersionRef::OrderByVersion());
		if (ret != mutations.end()) {
			if (ret->version < beginVersion) {
				fmt::print("ERROR: {0}) {1} < {2}\n", ret - mutations.begin(), ret->version, beginVersion);
			}
			ASSERT(ret->version >= beginVersion);
		}
		if (ret != mutations.begin()) {
			if ((ret - 1)->version >= beginVersion) {
				fmt::print("ERROR: {0}) {1} >= {2}\n", (ret - mutations.begin()) - 1, (ret - 1)->version, beginVersion);
			}
			ASSERT((ret - 1)->version < beginVersion);
		}
		return ret;
	} else {
		return std::lower_bound(
		    mutations.begin(), mutations.end(), searchKey, EncryptedMutationsAndVersionRef::OrderByVersion());
	}
}
enum FeedDiskReadState { STARTING, NORMAL, DISK_CATCHUP };

#include "CrustaceanStorageFeedStreams.h"

#include "CrustaceanStorageOversight.h"

static inline void copyOptionalValue(Arena* a,
                                     GetValueReqAndResultRef& getValue,
                                     const Optional<Value>& optionalValue) {
	getValue.result = optionalValue.castTo<ValueRef>();
	if (optionalValue.present()) {
		a->dependsOn(optionalValue.get().arena());
	}
}

KeyRange getShardKeyRange(StorageServer* data, const KeySelectorRef& sel)
{
	auto i = sel.isBackward() ? data->shards.rangeContainingKeyBefore(sel.getKey())
	                          : data->shards.rangeContaining(sel.getKey());
	auto fullRange = data->shards.ranges();
	if (!i->value()->isReadable())
		throw wrong_shard_server();
	ASSERT(selectorInRange(sel, i->range()));
	Key begin, end;
	if (sel.isBackward()) {
		end = i->range().end;
		while (i != fullRange.begin() && i.value()->isReadable()) {
			begin = i->range().begin;
			--i;
		}
		if (i.value()->isReadable()) {
			begin = i->range().begin;
		}
	} else {
		begin = i->range().begin;
		while (i != fullRange.end() && i.value()->isReadable()) {
			end = i->range().end;
			++i;
		}
	}
	return KeyRangeRef(begin, end);
}

struct AuditGetShardInfoRes {
	Version readAtVersion;
	UID serverId;
	std::vector<KeyRange> ownRanges;
	AuditGetShardInfoRes() = default;
	AuditGetShardInfoRes(Version readAtVersion, UID serverId, std::vector<KeyRange> ownRanges)
	  : readAtVersion(readAtVersion), serverId(serverId), ownRanges(ownRanges) {}
};
AuditGetShardInfoRes getThisServerShardInfo(StorageServer* data, KeyRange range) {
	std::vector<KeyRange> ownRange;
	for (auto& t : data->shards.intersectingRanges(range)) {
		KeyRange alignedRange = t.value()->keys & range;
		if (alignedRange.empty()) {
			TraceEvent(g_network->isSimulated() ? SevError : SevWarnAlways,
			           "SSAuditStorageReadShardInfoEmptyAlignedRange",
			           data->thisServerID)
			    .detail("Range", range);
			throw audit_storage_cancelled();
		}
		TraceEvent(SevVerbose, "SSAuditStorageGetThisServerShardInfo", data->thisServerID)
		    .detail("AlignedRange", alignedRange)
		    .detail("Range", t.value()->keys)
		    .detail("AtVersion", data->version.get())
		    .detail("AuditServer", data->thisServerID)
		    .detail("ReadWrite", t.value()->readWrite ? "True" : "False")
		    .detail("Adding", t.value()->adding ? "True" : "False");
		if (t.value()->assigned()) {
			ownRange.push_back(alignedRange);
		}
	}
	return AuditGetShardInfoRes(data->version.get(), data->thisServerID, ownRange);
}
#include "CrustaceanStorageAudit.h"

#include "CrustaceanMapper.h"
#include "CrustaceanStorageTenants.h"

#include "CrustaceanStorageMappedReads.h"

void getQueuingMetrics(StorageServer* self, StorageQueuingMetricsRequest const& req) {
	StorageQueuingMetricsReply reply;
	reply.localTime = now();
	reply.instanceID = self->instanceID;
	reply.bytesInput = self->counters.bytesInput.getValue();
	reply.bytesDurable = self->counters.bytesDurable.getValue();

	reply.storageBytes = self->storage.getStorageBytes();
	reply.localRateLimit = self->currentRate();

	reply.version = self->version.get();
	reply.cpuUsage = self->cpuUsage;
	reply.diskUsage = self->diskUsage;
	reply.durableVersion = self->durableVersion.get();

	reply.busiestTags = self->transactionTagCounter.getBusiestTags();

	req.reply.send(reply);
}

struct CrustaceanSeer : NonCopyable {
	CrustaceanSeer(StorageServer* data, UpdateEagerReadInfo* eager) : data(data), eager(eager) {
		options.type = ReadType::EAGER;
		eager->settle();
	}

	StorageServer* const data;
	UpdateEagerReadInfo* const eager;
	ReadOptions options;
	Future<std::vector<Key>> nextKeys;
	Future<std::vector<Optional<Value>>> values;

	Future<Void> lookForKeys() {
		std::vector<Future<Key>> reads;
		for (size_t i = 0; i < eager->ends(); i++) {
			reads.push_back(data->storage.readNextKeyInclusive(eager->end(i), options));
		}
		data->counters.eagerReadsKeys += reads.size();
		nextKeys = getAll(reads);
		return success(nextKeys);
	}
	Future<Void> lookForValues() {
		std::vector<Future<Optional<Value>>> reads;
		for (size_t i = 0; i < eager->glimpses(); i++) {
			const CrustaceanGlimpse glimpse = eager->glimpse(i);
			reads.push_back(data->storage.readValuePrefix(toRef(glimpse.key), glimpse.prefix, options));
		}
		values = getAll(reads);
		return success(values);
	}
	void learnKeys() const {
		for (const auto& key : nextKeys.get()) {
			data->counters.kvScanBytes += key.expectedSize();
			eager->learnNextKey(key);
		}
	}
	void learnValues() const {
		for (const auto& value : values.get()) {
			data->counters.kvGetBytes += value.present() ? value.expectedSize() : 0;
			eager->learnValue(value);
		}
		data->counters.eagerReadsKeys += eager->glimpses();
	}
};

enum class CrustaceanGaze : uint32_t { NextKeys, Values };
extern "C" {
uint64_t crustacean_seer_hold(CrustaceanSeer*, int32_t widening, CrustaceanCompletion);
void crustacean_seer_drop(CrustaceanSeer* seer) {
	delete seer;
}
CrustaceanOperation* crustacean_seer_look(CrustaceanSeer* seer, CrustaceanGaze gaze) {
	return awaited(gaze == CrustaceanGaze::NextKeys ? seer->lookForKeys() : seer->lookForValues());
}
void crustacean_seer_learn(CrustaceanSeer* seer, CrustaceanGaze gaze) {
	gaze == CrustaceanGaze::NextKeys ? seer->learnKeys() : seer->learnValues();
}
}

Future<Void> doEagerReads(StorageServer* data, UpdateEagerReadInfo* eager) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_seer_hold(new CrustaceanSeer(data, eager), eager->enableClearRangeEagerReads, completion);
	});
}

bool changeDurableVersion(StorageServer* data, Version desiredDurableVersion) {

	auto& verData = data->mutableData();
	ASSERT(verData.getLatestVersion() == data->version.get() || verData.getLatestVersion() == data->version.get() + 1);

	Version nextDurableVersion = desiredDurableVersion;

	Version first = data->getJournal().firstVersion();
	if (first != invalidVersion && first <= desiredDurableVersion) {
		nextDurableVersion = first;
		if (verData.getLatestVersion() <= data->version.get()) {
			verData.createNewVersion(data->version.get() + 1);
		}
		CrustaceanStorageRetired retired = data->getJournal().retireFirst(verData);
		data->counters.bytesDurable +=
		    VERSION_OVERHEAD + int64_t(retired.writes) * mvccStorageBytes(0) + 2 * int64_t(retired.payload);
	}

	int64_t feedBytesDurable = 0;
	while (!data->feedMemoryBytesByVersion.empty() &&
	       data->feedMemoryBytesByVersion.front().first <= desiredDurableVersion) {
		feedBytesDurable += data->feedMemoryBytesByVersion.front().second;
		data->feedMemoryBytesByVersion.pop_front();
	}
	data->changeFeedMemoryBytes -= feedBytesDurable;
	if (SERVER_KNOBS->STORAGE_INCLUDE_FEED_STORAGE_QUEUE) {
		data->counters.bytesDurable += feedBytesDurable;
	}

	if (EXPENSIVE_VALIDATION) {
		auto view = data->data().atLatest();
		for (auto i = view.begin(); i != view.end(); ++i)
			ASSERT(i.insertVersion() > nextDurableVersion);
	}

	Future<Void> checkFatalError = data->otherError.getFuture();
	data->storageMinRecoverVersion = data->durableVersion.get();
	data->durableVersion.set(nextDurableVersion);
	setDataDurableVersion(data->thisServerID, data->durableVersion.get());
	if (checkFatalError.isReady())
		checkFatalError.get();
	validate(data);

	return nextDurableVersion == desiredDurableVersion;
}

void removeDataRange(StorageServer* ss,
                     StorageServer::LogEntry mLV,
                     KeyRangeMap<Reference<ShardInfo>>& shards,
                     KeyRangeRef range) {

	MutationRef clearRange(MutationRef::ClearRange, range.begin, range.end);
	clearRange = ss->addMutationToMutationLog(mLV, clearRange);

	auto& data = ss->mutableData();
	for (auto r = shards.rangeContaining(range.end); r != shards.ranges().end() && !r->value()->isInVersionedData();
	     ++r)
		range = KeyRangeRef(range.begin, r->end());

	Optional<KeyRef> overhang = data.overhang(range.end);
	if (overhang.present()) {
		ss->addMutationToMutationLog(mLV, MutationRef(MutationRef::ClearRange, range.end, overhang.get()));
		++ss->counters.kvSystemClearRanges;
	}
	data.exclude(range);
}

void setAvailableStatus(StorageServer* self, KeyRangeRef keys, bool available);
void setAssignedStatus(StorageServer* self, KeyRangeRef keys, bool nowAssigned);
void updateStorageShard(StorageServer* self, StorageServerShard shard);

#include "CrustaceanStorageMerging.h"

template <class T>
void addMutation(T& target,
                 Version version,
                 bool fromFetch,
                 MutationRef const& mutation,
                 MutationRefAndCipherKeys const& encryptedMutation) {
	target.addMutation(version, fromFetch, mutation, encryptedMutation);
}

template <class T>
void addMutation(Reference<T>& target,
                 Version version,
                 bool fromFetch,
                 MutationRef const& mutation,
                 MutationRefAndCipherKeys const& encryptedMutation) {
	addMutation(*target, version, fromFetch, mutation, encryptedMutation);
}

template <class T>
void splitMutations(StorageServer* data, KeyRangeMap<T>& map, VerUpdateRef const& update) {
	for (int i = 0; i < update.mutations.size(); i++) {
		splitMutation(data, map, update.mutations[i], MutationRefAndCipherKeys(), update.version, update.version);
	}
}

template <class T>
void splitMutation(StorageServer* data,
                   KeyRangeMap<T>& map,
                   MutationRef const& m,
                   MutationRefAndCipherKeys const& encryptedMutation,
                   Version ver,
                   bool fromFetch) {
	if (isSingleKeyMutation((MutationRef::Type)m.type)) {
		if (!SHORT_CIRCUT_ACTUAL_STORAGE || !normalKeys.contains(m.param1))
			addMutation(map.rangeContaining(m.param1)->value(), ver, fromFetch, m, encryptedMutation);
	} else if (m.type == MutationRef::ClearRange) {
		KeyRangeRef mKeys(m.param1, m.param2);
		if (!SHORT_CIRCUT_ACTUAL_STORAGE || !normalKeys.contains(mKeys)) {
			auto r = map.intersectingRanges(mKeys);
			for (auto i = r.begin(); i != r.end(); ++i) {
				KeyRangeRef k = mKeys & i->range();
				addMutation(i->value(),
				            ver,
				            fromFetch,
				            MutationRef((MutationRef::Type)m.type, k.begin, k.end),
				            encryptedMutation);
			}
		}
	} else
		ASSERT(false); // Unknown mutation type in splitMutations
}

class FetchKeysMetricReporter {
	const UID uid;
	const double startTime;
	int fetchedBytes;
	StorageServer::FetchKeysHistograms& histograms;
	StorageServer::CurrentRunningFetchKeys& currentRunning;
	Counter& bytesFetchedCounter;
	Counter& kvFetchedCounter;

public:
	FetchKeysMetricReporter(const UID& uid_,
	                        const double startTime_,
	                        const KeyRange& keyRange,
	                        StorageServer::FetchKeysHistograms& histograms_,
	                        StorageServer::CurrentRunningFetchKeys& currentRunning_,
	                        Counter& bytesFetchedCounter,
	                        Counter& kvFetchedCounter)
	  : uid(uid_), startTime(startTime_), fetchedBytes(0), histograms(histograms_), currentRunning(currentRunning_),
	    bytesFetchedCounter(bytesFetchedCounter), kvFetchedCounter(kvFetchedCounter) {

		currentRunning.recordStart(uid, keyRange);
	}

	void addFetchedBytes(const int bytes, const int kvCount) {
		fetchedBytes += bytes;
		bytesFetchedCounter += bytes;
		kvFetchedCounter += kvCount;
	}

	~FetchKeysMetricReporter() {
		double latency = now() - startTime;
		if (latency == 0)
			latency = 1e6;

		const uint32_t bandwidth = fetchedBytes / latency;

		histograms.latency->sampleSeconds(latency);
		histograms.bytes->sample(fetchedBytes);
		histograms.bandwidth->sample(bandwidth);

		currentRunning.recordFinish(uid);
	}
};
const Value changeFeedSSValue(KeyRangeRef const& range,
                              Version popVersion,
                              Version stopVersion,
                              Version metadataVersion) {
	BinaryWriter wr(IncludeVersion(ProtocolVersion::withChangeFeed()));
	wr << range;
	wr << popVersion;
	wr << stopVersion;
	wr << metadataVersion;
	return wr.toValue();
}

std::tuple<KeyRange, Version, Version, Version> decodeChangeFeedSSValue(ValueRef const& value) {
	KeyRange range;
	Version popVersion, stopVersion, metadataVersion;
	BinaryReader reader(value, IncludeVersion());
	reader >> range;
	reader >> popVersion;
	reader >> stopVersion;
	reader >> metadataVersion;
	return std::make_tuple(range, popVersion, stopVersion, metadataVersion);
}

#include "CrustaceanRangeReading.h"
#include "CrustaceanStorageFeedPop.h"
#include "CrustaceanStorageAcquisition.h"

AddingShard::AddingShard(StorageServer* server, KeyRangeRef const& keys)
  : keys(keys), server(server), transferredVersion(invalidVersion), fetchVersion(invalidVersion), phase(WaitPrevious) {
	fetchClient = fetchKeys(server, this);
}

void updateMoveInShardMetaData(StorageServer* data, MoveInShard* shard) {
	data->storage.writeKeyValue(KeyValueRef(persistMoveInShardKey(shard->id()), moveInShardValue(*shard->meta)));
	TraceEvent(shard->logSev, "UpdatedMoveInShardMetaData", data->thisServerID)
	    .detail("Shard", shard->toString())
	    .detail("ShardKey", persistMoveInShardKey(shard->id()))
	    .detail("DurableVersion", data->durableVersion.get());
}

void changeServerKeysWithPhysicalShards(StorageServer* data,
                                        const KeyRangeRef& keys,
                                        const UID& dataMoveId,
                                        bool nowAssigned,
                                        Version version,
                                        ChangeServerKeysContext context,
                                        EnablePhysicalShardMove enablePSM);

#include "CrustaceanStorageTransfer.h"

#include "CrustaceanMovingUpdatesDesk.h"

MoveInShard::MoveInShard(StorageServer* server,
                         const UID& id,
                         const UID& dataMoveId,
                         const Version version,
                         MoveInPhase phase)
  : meta(std::make_shared<MoveInShardMetaData>(id, dataMoveId, std::vector<KeyRange>(), version, phase)),
    server(server), updates(std::make_shared<MoveInUpdates>(id,
                                                            version,
                                                            server,
                                                            server->storage.getKeyValueStore(),
                                                            MoveInUpdatesSpilled::False)),
    isRestored(true) {
	if (phase != MoveInPhase::Pending) {
		fetchClient = fetchShard(server, this);
	} else {
		fetchClient = Void();
	}
}

MoveInShard::MoveInShard(StorageServer* server, const UID& id, const UID& dataMoveId, const Version version)
  : MoveInShard(server, id, dataMoveId, version, MoveInPhase::Fetching) {}

MoveInShard::MoveInShard(StorageServer* server, MoveInShardMetaData meta)
  : meta(std::make_shared<MoveInShardMetaData>(meta)), server(server),
    updates(std::make_shared<MoveInUpdates>(meta.id,
                                            meta.highWatermark,
                                            server,
                                            server->storage.getKeyValueStore(),
                                            MoveInUpdatesSpilled::True)),
    isRestored(true) {
	if (getPhase() != MoveInPhase::Pending) {
		fetchClient = fetchShard(server, this);
	} else {
		fetchClient = Void();
	}
}

MoveInShard::~MoveInShard() {
	if (!fetchComplete.isSet()) {
		fetchComplete.send(Void());
	}
	if (!readWrite.isSet()) {
		readWrite.send(Void());
	}
}

void MoveInShard::addRange(const KeyRangeRef range) {
	std::vector<KeyRange>& ranges = this->meta->ranges;
	const std::vector<CrustaceanSpan> spans = toSpans(ranges);
	const CrustaceanOutcome place = crustacean_moving_ranges_admit({ spans.data(), spans.size() },
	                                                               { toCrustacean(range.begin), toCrustacean(range.end) });
	demand(place);
	if (place.value) {
		ranges.insert(ranges.begin() + (place.value - 1), range);
	}
}

void MoveInShard::cancel(const MoveInFailed failed) {
	const Version version = this->server->data().getLatestVersion();
	TraceEvent(SevDebug, "MoveInCancelled", this->server->thisServerID)
	    .detail("MoveInShard", this->meta->toString())
	    .detail("Version", version);
	if (this->getPhase() == MoveInPhase::Error || this->getPhase() == MoveInPhase::Cancel) {
		return;
	}
	if (failed) {
		this->setPhase(MoveInPhase::Error);
		this->meta->error = "Error";
	} else {
		this->setPhase(MoveInPhase::Cancel);
		this->meta->error = "Cancelled";
	}
	this->updates->abandon();
	auto&& mLV = this->server->addVersionToMutationLog(version);
	this->server->addMutationToMutationLog(
	    mLV, MutationRef(MutationRef::SetValue, persistMoveInShardKey(this->id()), moveInShardValue(*this->meta)));
}

KeyRangeRef MoveInShard::getAffectedRange(const MutationRef& mutation) const {
	const std::vector<CrustaceanSpan> spans = toSpans(this->meta->ranges);
	const CrustaceanKey first = toCrustacean(mutation.param1);
	const CrustaceanOutcome place =
	    mutation.type == MutationRef::ClearRange
	        ? crustacean_moving_ranges_clear({ spans.data(), spans.size() }, { first, toCrustacean(mutation.param2) })
	    : isSingleKeyMutation((MutationRef::Type)mutation.type)
	        ? crustacean_moving_ranges_key({ spans.data(), spans.size() }, first)
	        : CrustaceanOutcome{ 0, CrustaceanState::Ready, 0, 0 };
	demand(place);
	return place.value ? KeyRangeRef(this->meta->ranges[place.value - 1]) : KeyRangeRef();
}
ShardInfo* ShardInfo::newShard(StorageServer* data, const StorageServerShard& shard) {
	TraceEvent(SevDebug, "NewShard", data->thisServerID).detail("StorageServerShard", shard.toString());
	ShardInfo* res = nullptr;
	switch (shard.getShardState()) {
	case StorageServerShard::NotAssigned:
		res = newNotAssigned(shard.range);
		break;
	case StorageServerShard::Adding:
		res = newAdding(data, shard.range);
		break;
	case StorageServerShard::ReadWritePending:
		TraceEvent(SevDebug, "CancellingAlmostReadyMoveInShard").detail("StorageServerShard", shard.toString());
		ASSERT(!shard.moveInShardId.present());
		res = newAdding(data, shard.range);
		break;
	case StorageServerShard::MovingIn: {
		ASSERT(shard.moveInShardId.present());
		const auto it = data->moveInShards.find(shard.moveInShardId.get());
		ASSERT(it != data->moveInShards.end());
		res = new ShardInfo(shard.range, it->second);
		break;
	}
	case StorageServerShard::ReadWrite:
		res = newReadWrite(shard.range, data);
		break;
	default:
		TraceEvent(SevError, "UnknownShardState").detail("StorageServerShard", shard.toString());
	}
	res->populateShard(shard);
	return res;
}
#include "CrustaceanStorageAssignment.h"

#include "CrustaceanStorageDelivery.h"

struct OrderByVersion {
	bool operator()(const VerUpdateRef& a, const VerUpdateRef& b) {
		if (a.version != b.version)
			return a.version < b.version;
		if (a.isPrivateData != b.isPrivateData)
			return a.isPrivateData;
		return false;
	}
};

#include "CrustaceanStorageUpdater.h"

void StorageServer::insertTenant(TenantMapEntry const& tenant, Version version, bool persist) {
	if (version >= tenantMap.getLatestVersion()) {
		TenantSSInfo tenantSSInfo{ tenant.tenantLockState };
		int64_t tenantId = TenantAPI::prefixToId(tenant.prefix);
		tenantMap.createNewVersion(version);
		tenantMap.insert(tenant.id, tenantSSInfo);

		if (persist) {
			auto&& mLV = addVersionToMutationLog(version);
			addMutationToMutationLog(mLV,
			                         MutationRef(MutationRef::SetValue,
			                                     tenant.prefix.withPrefix(persistTenantMapKeys.begin),
			                                     ObjectWriter::toValue(tenantSSInfo, IncludeVersion())));
		}

		TraceEvent("InsertTenant", thisServerID).detail("Tenant", tenantId).detail("Version", version);
	}
}

void StorageServer::clearTenants(StringRef startTenant, StringRef endTenant, Version version) {
	if (version >= tenantMap.getLatestVersion()) {
		tenantMap.createNewVersion(version);

		auto view = tenantMap.at(version);
		auto&& mLV = addVersionToMutationLog(version);
		std::set<int64_t> tenantsToClear;
		auto firstFrom = [&](StringRef tenant) {
			const CrustaceanTenants found = crustacean_storage_first_tenant_from(toCrustacean(tenant));
			return found.isSome ? view.lower_bound(found.first) : view.end();
		};
		auto startItr = firstFrom(startTenant);
		auto endItr = firstFrom(endTenant);
		for (auto itr = startItr; itr != endItr; ++itr) {
			auto mapKey = itr.key();
			TraceEvent("EraseTenant", thisServerID).detail("TenantID", mapKey).detail("Version", version);
			tenantWatches.sendError(mapKey, mapKey + 1, tenant_removed());
			tenantsToClear.insert(mapKey);
		}
		addMutationToMutationLog(mLV,
		                         MutationRef(MutationRef::ClearRange,
		                                     startTenant.withPrefix(persistTenantMapKeys.begin),
		                                     endTenant.withPrefix(persistTenantMapKeys.begin)));

		for (auto tenantId : tenantsToClear) {
			tenantMap.erase(tenantId);
		}
	}
}

Future<Void> tssDelayForever() {
	return crustaceanRounds([]() { return delay(5.0); }, []() { return !g_simulator->speedUpSimulation; });
}

#include "CrustaceanStorageIntake.h"

#include "CrustaceanStorageCheckpointCreation.h"

#include "CrustaceanStorageRounds.h"

void StorageServerDisk::makeNewStorageServerDurable(const bool shardAware) {
	if (shardAware) {
		storage->set(persistShardAwareFormat);
	} else {
		storage->set(persistFormat);
	}
	storage->set(KeyValueRef(persistID, BinaryWriter::toValue(data->thisServerID, Unversioned())));
	if (data->tssPairID.present()) {
		storage->set(KeyValueRef(persistTssPairID, BinaryWriter::toValue(data->tssPairID.get(), Unversioned())));
	}
	storage->set(KeyValueRef(persistVersion, BinaryWriter::toValue(data->version.get(), Unversioned())));

	if (shardAware) {
		storage->set(KeyValueRef(persistStorageServerShardKeys.begin.toString(),
		                         ObjectWriter::toValue(StorageServerShard::notAssigned(allKeys, 0), IncludeVersion())));
	} else {
		storage->set(KeyValueRef(persistShardAssignedKeys.begin.toString(), "0"_sr));
		storage->set(KeyValueRef(persistShardAvailableKeys.begin.toString(), "0"_sr));
	}

	auto view = data->tenantMap.atLatest();
	for (auto itr = view.begin(); itr != view.end(); ++itr) {
		auto val = ObjectWriter::toValue(*itr, IncludeVersion());
		storage->set(KeyValueRef(TenantAPI::idToPrefix(itr.key()).withPrefix(persistTenantMapKeys.begin), val));
	}
}

static void persistMark(StorageServer* self,
                        KeyRef prefix,
                        KeyRangeRef keys,
                        ValueRef here,
                        const Optional<Value>& beyond) {
	auto&& entry = self->addVersionToMutationLog(self->data().getLatestVersion());
	const KeyRange marked = keys.withPrefix(prefix);
	self->addMutationToMutationLog(entry, MutationRef(MutationRef::ClearRange, marked.begin, marked.end));
	++self->counters.kvSystemClearRanges;
	self->addMutationToMutationLog(entry, MutationRef(MutationRef::SetValue, marked.begin, here));
	if (beyond.present()) {
		self->addMutationToMutationLog(entry, MutationRef(MutationRef::SetValue, marked.end, beyond.get()));
	}
}

static void persistFlag(StorageServer* self, KeyRef prefix, KeyRangeRef keys, bool here, bool (ShardInfo::*isMarked)() const) {
	ASSERT(!keys.empty());
	const auto flag = [](bool isSet) { return isSet ? "1"_sr : "0"_sr; };
	const auto beyond = [&]() { return Value(flag(((*self->shards.rangeContaining(keys.end)->value()).*isMarked)())); };
	persistMark(self, prefix, keys, flag(here), keys.end == allKeys.end ? Optional<Value>() : beyond());
}

void setAvailableStatus(StorageServer* self, KeyRangeRef keys, bool available) {
	const Version version = self->data().getLatestVersion();
	persistFlag(self, persistShardAvailableKeys.begin, keys, available, &ShardInfo::isReadWritePending);
	if (BUGGIFY) {
		self->maybeInjectTargetedRestart(version);
	}
}

static Optional<Value> shardBeyond(StorageServer* data, KeyRef key, Version version) {
	Optional<Value> stored;
	if (key != allKeys.end) {
		StorageServerShard next = data->shards.rangeContaining(key)->value()->toStorageServerShard();
		if (next.getShardState() == StorageServerShard::ReadWritePending) {
			next.setShardState(StorageServerShard::ReadWrite);
		}
		TraceEvent(SevVerbose, "UpdateStorageServerShardEndShard", data->thisServerID)
		    .detail("Version", version)
		    .detail("Shard", next.toString())
		    .detail("ShardKey", key.withPrefix(persistStorageServerShardKeys.begin));
		stored = ObjectWriter::toValue(next, IncludeVersion());
	}
	return stored;
}

void updateStorageShard(StorageServer* data, StorageServerShard shard) {
	const Version version = data->data().getLatestVersion();
	TraceEvent(SevVerbose, "UpdateStorageServerShard", data->thisServerID)
	    .detail("Version", version)
	    .detail("Shard", shard.toString())
	    .detail("ShardKey", shard.range.begin.withPrefix(persistStorageServerShardKeys.begin));
	persistMark(data,
	            persistStorageServerShardKeys.begin,
	            shard.range,
	            ObjectWriter::toValue(shard, IncludeVersion()),
	            shardBeyond(data, shard.range.end, version));
}

void setAssignedStatus(StorageServer* self, KeyRangeRef keys, bool nowAssigned) {
	const Version version = self->data().getLatestVersion();
	persistFlag(self, persistShardAssignedKeys.begin, keys, nowAssigned, &ShardInfo::assigned);
	if (BUGGIFY) {
		self->maybeInjectTargetedRestart(version);
	}
}

void StorageServerDisk::clearRange(KeyRangeRef keys) {
	storage->clear(keys);
	++(*kvClearRanges);
	if (keys.singleKeyRange()) {
		++(*kvClearSingleKey);
	}
}

void StorageServerDisk::writeKeyValue(KeyValueRef kv) {
	storage->set(kv);
	*kvCommitLogicalBytes += kv.expectedSize();
}

void StorageServerDisk::writeMutation(MutationRef mutation) {
	switch (mutation.type) {
	case MutationRef::SetValue:
		storage->set(KeyValueRef(mutation.param1, mutation.param2));
		*kvCommitLogicalBytes += mutation.expectedSize();
		break;
	case MutationRef::ClearRange:
		clearRange(KeyRangeRef(mutation.param1, mutation.param2));
		break;
	default:
		ASSERT(false);
	}
}

void StorageServerDisk::writeMutationsBuggy(const VectorRef<MutationRef>& mutations,
                                            Version debugVersion,
                                            const char* debugContext) {
	auto bug = SimBugInjector().get<StorageCorruptionBug>(StorageCorruptionBugID());
	if (!bug) {
		writeMutations(mutations, debugVersion, debugContext);
		return;
	}
	int begin = 0;
	while (begin < mutations.size()) {
		int i;
		for (i = begin; i < mutations.size(); ++i) {
			if (deterministicRandom()->random01() < bug->corruptionProbability) {
				bug->hit();
				break;
			}
		}
		writeMutations(mutations.slice(begin, i), debugVersion, debugContext);
		begin = i + 1;
	}
}

void StorageServerDisk::writeMutations(const VectorRef<MutationRef>& mutations,
                                       Version debugVersion,
                                       const char* debugContext) {
	for (const auto& mutation : mutations) {
		DEBUG_MUTATION(debugContext, debugVersion, mutation, data->thisServerID);
		ASSERT(mutation.validateChecksum());
		if (mutation.type == MutationRef::SetValue || mutation.type == MutationRef::ClearRange) {
			writeMutation(mutation);
		}
	}
}

bool StorageServerDisk::makeVersionMutationsDurable(Version& prevStorageVersion,
                                                    Version newStorageVersion,
                                                    int64_t& bytesLeft,
                                                    UnlimitedCommitBytes unlimitedCommitBytes) {
	if (!unlimitedCommitBytes && bytesLeft <= 0)
		return true;
	Version next = data->getJournal().nextVersion(prevStorageVersion);
	if (next != invalidVersion && next <= newStorageVersion)
	{
		Standalone<VerUpdateRef> v = data->getJournal().read(next);
		ASSERT(v.version > prevStorageVersion && v.version <= newStorageVersion);
		if (!SimBugInjector().isEnabled()) {
			writeMutations(v.mutations, v.version, "makeVersionDurable");
		} else {
			writeMutationsBuggy(v.mutations, v.version, "makeVersionDurable");
		}
		for (const auto& m : v.mutations)
			bytesLeft -= mvccStorageBytes(m);
		prevStorageVersion = v.version;
		return false;
	} else {
		prevStorageVersion = newStorageVersion;
		return true;
	}
}
void StorageServerDisk::makeVersionDurable(Version version) {
	storage->set(KeyValueRef(persistVersion, BinaryWriter::toValue(version, Unversioned())));
	*kvCommitLogicalBytes += persistVersion.expectedSize() + sizeof(Version);
}
void StorageServerDisk::makeTssQuarantineDurable() {
	storage->set(KeyValueRef(persistTssQuarantine, "1"_sr));
}

void StorageServerDisk::changeLogProtocol(Version version, ProtocolVersion protocol) {
	data->addMutationToMutationLogOrStorage(
	    version,
	    MutationRef(MutationRef::SetValue, persistLogProtocol, BinaryWriter::toValue(protocol, Unversioned())));
}

#include "CrustaceanStorageRecollection.h"

Future<bool> StorageServerDisk::restoreDurableState() {
	return ::restoreDurableState(data, storage);
}
ByteSampleInfo isKeyValueInSample(const KeyRef key, int64_t totalKvSize) {
	ASSERT(totalKvSize >= key.size());
	return CrustaceanStorageMetrics::weigh(key, totalKvSize);
}

void StorageServer::addMutationToMutationLogOrStorage(Version ver, MutationRef m) {
	if (ver != invalidVersion) {
		addMutationToMutationLog(addVersionToMutationLog(ver), m);
	} else {
		storage.writeMutation(m);
		byteSampleApplyMutation(m, ver);
	}
}

static Future<Void> freeRemovedSamples(std::shared_ptr<CrustaceanRemovedSamples> removed) {
	const auto releaseSome = [removed]() { return crustacean_removed_release(removed.get(), 1000) == 1000; };
	return releaseSome() ? crustaceanRounds([]() { return yield(); }, releaseSome) : Future<Void>(Void());
}

struct CrustaceanSampledKey {
	StorageServer* data;
	KeyRef key;
	Version version;
	ByteSampleInfo info;

	void store(int64_t size) const {
		data->addMutationToMutationLogOrStorage(version,
		                                        MutationRef(MutationRef::SetValue,
		                                                    key.withPrefix(persistByteSampleKeys.begin),
		                                                    BinaryWriter::toValue(size, Unversioned())));
	}
};
struct CrustaceanSampledRange {
	StorageServer* data;
	KeyRangeRef range;
	Version version;

	void notifyWatchers() const {
		if (range.begin < allKeys.end) {
			auto& metrics = data->metrics;
			const KeyRangeRef searched(range.begin, std::min(range.end, allKeys.end));
			data->counters.sampledBytesCleared += metrics.bytes(searched);
			auto shards = metrics.waitMetricsMap.intersectingRanges(searched);
			for (auto shard = shards.begin(); shard != shards.end(); ++shard) {
				metrics.notifyBytes(shard, -metrics.bytes(shard.range() & range));
			}
		}
	}
};

static int32_t noteSampleClearance(StorageServer* data, KeyRangeRef range) {
	auto noted = data->byteSampleClears.intersectingRanges(range);
	const bool isNew = std::any_of(noted.begin(), noted.end(), [](auto piece) { return !piece.value(); });
	if (isNew) {
		data->byteSampleClears.insert(range, true);
		data->byteSampleClearsTooLarge.set(data->byteSampleClears.size() > SERVER_KNOBS->MAX_BYTE_SAMPLE_CLEAR_MAP_SIZE);
	}
	return isNew;
}
static void eraseSamples(StorageServer* data, KeyRangeRef range, Version version) {
	const KeyRange stored = range.withPrefix(persistByteSampleKeys.begin);
	data->addMutationToMutationLogOrStorage(version, MutationRef(MutationRef::ClearRange, stored.begin, stored.end));
	++data->counters.kvSystemClearRanges;
}

struct CrustaceanSampleSize {
	int64_t size;
	int32_t isSampled;
};
extern "C" {
void crustacean_sample_note_set(CrustaceanSampledKey*);
void crustacean_sample_note_clear(CrustaceanSampledRange*);

CrustaceanSampleSize crustacean_sampled_key_weigh(CrustaceanSampledKey* sampled) {
	return { sampled->info.sampledSize, sampled->info.inSample };
}
CrustaceanSampleSize crustacean_sampled_key_exchange(CrustaceanSampledKey* sampled) {
	const CrustaceanPrevious before = sampled->data->metrics.sample(sampled->key, sampled->info);
	return { before.amount, int32_t(before.known) };
}
int32_t crustacean_sampled_key_is_restored(CrustaceanSampledKey* sampled) {
	return sampled->data->byteSampleRecovery.isReady();
}
int32_t crustacean_sampled_key_note_clearance(CrustaceanSampledKey* sampled) {
	return noteSampleClearance(sampled->data, singleKeyRange(sampled->key));
}
void crustacean_sampled_key_store(CrustaceanSampledKey* sampled, int64_t size) {
	sampled->store(size);
}
void crustacean_sampled_key_erase(CrustaceanSampledKey* sampled) {
	eraseSamples(sampled->data, singleKeyRange(sampled->key), sampled->version);
}
void crustacean_sampled_key_notify(CrustaceanSampledKey* sampled, int64_t delta) {
	sampled->data->metrics.notifyBytes(sampled->key, delta);
}

void crustacean_sampled_range_notify_watchers(CrustaceanSampledRange* sampled) {
	sampled->notifyWatchers();
}
int64_t crustacean_sampled_range_bytes(CrustaceanSampledRange* sampled) {
	return sampled->data->metrics.bytes(sampled->range);
}
int32_t crustacean_sampled_range_is_restored(CrustaceanSampledRange* sampled) {
	return sampled->data->byteSampleRecovery.isReady();
}
int32_t crustacean_sampled_range_note_clearance(CrustaceanSampledRange* sampled) {
	return noteSampleClearance(sampled->data, sampled->range);
}
void crustacean_sampled_range_forget(CrustaceanSampledRange* sampled) {
	uncancellable(freeRemovedSamples(sampled->data->metrics.forget(sampled->range)));
}
void crustacean_sampled_range_erase(CrustaceanSampledRange* sampled) {
	eraseSamples(sampled->data, sampled->range, sampled->version);
}
}

void StorageServer::byteSampleApplySet(KeyValueRef kv, Version ver) {
	CrustaceanSampledKey sampled{ this, kv.key, ver, isKeyValueInSample(kv) };
	crustacean_sample_note_set(&sampled);
}
void StorageServer::byteSampleApplyClear(KeyRangeRef range, Version ver) {
	CrustaceanSampledRange sampled{ this, range, ver };
	crustacean_sample_note_clear(&sampled);
}

#include "CrustaceanStorageMetricsWatch.h"

#include "CrustaceanStorageMetricsDesk.h"

#include "CrustaceanStorageCore.h"
#include "CrustaceanStorageStartup.h"
