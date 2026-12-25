#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanBlobItems.h"
#include "CrustaceanBlobPlacedFile.h"

struct CrustaceanBlobProgress {
	uint64_t newFileBytes, bufferedBytes;
	int64_t buffered, pendingDelta, pendingSnapshot, committed, compactAfter;
	uint16_t newFiles;
};
struct CrustaceanBlobTuning {
	int32_t compactionBytes, snapshotBytes;
	double leastShare, decrease;
	uint32_t dynamic;
};
struct CrustaceanBlobUpdaterOrigin {
	int64_t reached, durableSnapshot, pendingSnapshot, ownFeedSince;
	const CrustaceanBlobPlacedFile* landed;
	size_t landedCount;
	int64_t snapshotBytes;
	int32_t split, inherited, snapshotting;
};
enum class CrustaceanBlobFeed : uint32_t { Parent, Own };
enum class CrustaceanBlobFileKind : uint32_t { Snapshot, Delta, Extension };
enum class CrustaceanBlobFinished : uint32_t { Snapshot, ParentDelta, OwnDelta };
enum class CrustaceanBlobCargo : uint32_t { Nothing, Changes, Rollback };
struct CrustaceanBlobArrival {
	int64_t version, amount;
	CrustaceanBlobCargo cargo;
};
struct CrustaceanBlobArrivals {
	const CrustaceanBlobArrival* first;
	size_t count;
};
struct CrustaceanBlobIndices {
	const size_t* first;
	size_t count;
};
struct CrustaceanBlobIndexSink {
	void* context;
	void (*accept)(void* context, CrustaceanBlobIndices);
};
struct CrustaceanBlobRewind {
	int32_t present = 0;
	CrustaceanBlobFeed feed;
	int64_t rereadAfter;
	size_t cancelled, buffered;
	uint32_t snapshotCancelled;
};
struct CrustaceanBlobFlush {
	int32_t present = 0;
	CrustaceanBlobFileKind kind;
	uint32_t completesParent;
	int64_t gathered, since, until;
	uint64_t bytes;
};
struct CrustaceanBlobCompaction {
	int32_t present = 0;
	uint32_t unneededPermission;
	int64_t versions;
	uint64_t bytes;
	size_t blocking;
};
struct CrustaceanBlobRawUpdater;

extern "C" {
CrustaceanBlobRawUpdater* crustacean_updater_new(const CrustaceanBlobUpdaterOrigin*,
                                             const CrustaceanBlobTuning*,
                                             CrustaceanBlobProgress*);
void crustacean_updater_drop(CrustaceanBlobRawUpdater*);
void crustacean_updater_inherit(CrustaceanBlobProgress*, int64_t snapshot, CrustaceanBlobItems<CrustaceanBlobPlacedFile> deltas);
CrustaceanBlobFeed crustacean_updater_feed(const CrustaceanBlobRawUpdater*);
int32_t crustacean_updater_finish(CrustaceanBlobRawUpdater*,
                                  const CrustaceanBlobPlacedFile*,
                                  int32_t storedBytes,
                                  CrustaceanBlobFinished*);
int64_t crustacean_updater_demand(CrustaceanBlobRawUpdater*, int64_t version);
int32_t crustacean_updater_leave_parent(CrustaceanBlobRawUpdater*, CrustaceanBlobProgress*, int64_t reached);
int32_t crustacean_updater_receive(CrustaceanBlobRawUpdater*,
                                   CrustaceanBlobProgress*,
                                   CrustaceanBlobArrivals,
                                   CrustaceanBlobIndexSink accepted,
                                   CrustaceanBlobRewind*);
int32_t crustacean_updater_flush(CrustaceanBlobRawUpdater*, CrustaceanBlobProgress*, int32_t readDriven, CrustaceanBlobFlush*);
int32_t crustacean_updater_compact(CrustaceanBlobRawUpdater*,
                                   CrustaceanBlobProgress*,
                                   int32_t readDriven,
                                   int64_t rollbackHorizon,
                                   CrustaceanBlobCompaction*);
}

class CrustaceanBlobUpdater {
public:
	static void inherit(GranuleMetadata& metadata) {
		const GranuleFiles& files = metadata.files;
		std::vector<CrustaceanBlobPlacedFile> deltas;
		for (const BlobFileIndex& file : files.deltaFiles) {
			deltas.push_back({ file.version, file.logicalSize });
		}
		if (!files.snapshotFiles.empty()) {
			Scope progress(metadata);
			crustacean_updater_inherit(progress.get(), files.snapshotFiles.back().version, toItems(deltas));
		}
	}

	void start(GranuleMetadata& metadata, const GranuleStartState& startState, Version reached, bool snapshotting) {
		const GranuleFiles& files = metadata.files;
		std::vector<CrustaceanBlobPlacedFile> landed;
		for (const BlobFileIndex& file : files.deltaFiles) {
			if (file.version > metadata.pendingSnapshotVersion) {
				landed.push_back({ file.version, file.logicalSize });
			}
		}
		CrustaceanBlobUpdaterOrigin origin{ reached,
			                            metadata.durableSnapshotVersion.get(),
			                            metadata.pendingSnapshotVersion,
			                            startState.changeFeedStartVersion,
			                            landed.data(),
			                            landed.size(),
			                            startState.doSnapshot ? -1 : files.snapshotFiles.back().length,
			                            startState.splitParentGranule.present(),
			                            startState.existingFiles.present(),
			                            snapshotting };
		CrustaceanBlobTuning tuning{ SERVER_KNOBS->BG_DELTA_BYTES_BEFORE_COMPACT,
			                     SERVER_KNOBS->BG_SNAPSHOT_FILE_TARGET_BYTES,
			                     SERVER_KNOBS->BG_DYNAMIC_WRITE_AMP_MIN_FACTOR,
			                     SERVER_KNOBS->BG_DYNAMIC_WRITE_AMP_DECREASE_FACTOR,
			                     SERVER_KNOBS->BG_ENABLE_DYNAMIC_WRITE_AMP };
		Scope progress(metadata);
		raw.reset(crustacean_updater_new(&origin, &tuning, progress.get()));
	}

	bool readsParent() const { return crustacean_updater_feed(raw.get()) == CrustaceanBlobFeed::Parent; }

	CrustaceanBlobFinished finish(const BlobFileIndex& file) {
		CrustaceanBlobPlacedFile placed{ file.version, file.logicalSize };
		CrustaceanBlobFinished finished;
		crustaceanThrow(crustacean_updater_finish(raw.get(), &placed, file.length, &finished));
		return finished;
	}

	Version demand(Version version) { return crustacean_updater_demand(raw.get(), version); }

	void leaveParent(GranuleMetadata& metadata, Version reached) {
		Scope progress(metadata);
		crustaceanThrow(crustacean_updater_leave_parent(raw.get(), progress.get(), reached));
	}

	CrustaceanBlobRewind receive(GranuleMetadata& metadata,
	                         const VectorRef<MutationsAndVersionRef>& batch,
	                         std::vector<size_t>& accepted) {
		std::vector<CrustaceanBlobArrival> arrivals;
		arrivals.reserve(batch.size());
		for (const MutationsAndVersionRef& arrival : batch) {
			arrivals.push_back(toArrival(arrival));
		}
		CrustaceanBlobRewind rewind;
		Scope progress(metadata);
		int32_t code = crustacean_updater_receive(
		    raw.get(),
		    progress.get(),
		    { arrivals.data(), arrivals.size() },
		    { &accepted,
		      [](void* accepted, CrustaceanBlobIndices indices) {
			      static_cast<std::vector<size_t>*>(accepted)->assign(indices.first, indices.first + indices.count);
		      } },
		    &rewind);
		crustaceanThrow(code);
		return rewind;
	}

	CrustaceanBlobFlush flush(GranuleMetadata& metadata) {
		CrustaceanBlobFlush flush;
		Scope progress(metadata);
		crustaceanThrow(crustacean_updater_flush(raw.get(), progress.get(), metadata.runRDC.isSet(), &flush));
		return flush;
	}

	CrustaceanBlobCompaction compact(GranuleMetadata& metadata) {
		CrustaceanBlobCompaction compaction;
		Scope progress(metadata);
		int32_t code = crustacean_updater_compact(raw.get(),
		                                          progress.get(),
		                                          metadata.runRDC.isSet(),
		                                          SERVER_KNOBS->MAX_READ_TRANSACTION_LIFE_VERSIONS,
		                                          &compaction);
		crustaceanThrow(code);
		return compaction;
	}

private:
	class Scope : NonCopyable {
	public:
		explicit Scope(GranuleMetadata& metadata)
		  : metadata(metadata), progress{ metadata.bytesInNewDeltaFiles,   metadata.bufferedDeltaBytes,
			                              metadata.bufferedDeltaVersion,   metadata.pendingDeltaVersion,
			                              metadata.pendingSnapshotVersion, metadata.knownCommittedVersion,
			                              metadata.forceCompactVersion,    metadata.newDeltaFileCount } {}
		~Scope() {
			metadata.bytesInNewDeltaFiles = progress.newFileBytes;
			metadata.bufferedDeltaBytes = progress.bufferedBytes;
			metadata.bufferedDeltaVersion = progress.buffered;
			metadata.pendingDeltaVersion = progress.pendingDelta;
			metadata.pendingSnapshotVersion = progress.pendingSnapshot;
			metadata.knownCommittedVersion = progress.committed;
			metadata.newDeltaFileCount = progress.newFiles;
		}
		CrustaceanBlobProgress* get() { return &progress; }

	private:
		GranuleMetadata& metadata;
		CrustaceanBlobProgress progress;
	};

	struct Drop {
		void operator()(CrustaceanBlobRawUpdater* updater) const { crustacean_updater_drop(updater); }
	};

	static CrustaceanBlobArrival toArrival(const MutationsAndVersionRef& arrival) {
		if (arrival.mutations.empty()) {
			return { arrival.version, 0, CrustaceanBlobCargo::Nothing };
		}
		if (arrival.mutations.size() == 1 && arrival.mutations.back().param1 == lastEpochEndPrivateKey) {
			Version rollback = BinaryReader::fromStringRef<Version>(arrival.mutations[0].param2, Unversioned());
			return { arrival.version, rollback, CrustaceanBlobCargo::Rollback };
		}
		int64_t bytes = 0;
		for (const MutationRef& mutation : arrival.mutations) {
			bytes += mutation.totalSize();
		}
		return { arrival.version, bytes, CrustaceanBlobCargo::Changes };
	}

	std::unique_ptr<CrustaceanBlobRawUpdater, Drop> raw;
};
