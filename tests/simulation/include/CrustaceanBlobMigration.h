#pragma once
#include "CrustaceanBlobRecord.h"

struct CrustaceanBlobPlace {
	int64_t epoch, seqNo, segmentNo;
};
struct CrustaceanBlobGap {
	int64_t epoch, seqNo, expected, found;
};
struct CrustaceanBlobTally {
	int64_t rows, segments, bytes;
};
struct CrustaceanBlobStored {
	Version version;
	int64_t bytes;
	uint32_t snapshot;
};
struct CrustaceanBlobRestorable {
	Version version;
	int64_t bytes;
};
struct CrustaceanBlobRestorableGranule {
	CrustaceanSpan range;
	CrustaceanBlobRestorable contents;
};
struct CrustaceanBlobMigrated {
	int64_t percent;
	uint32_t finished;
};
struct CrustaceanBlobLogs {
	Version first, last;
};
enum class CrustaceanBlobReadiness : uint32_t { Waiting, Ready, Overtaken };
enum class CrustaceanBlobReplay : uint32_t { Unneeded, Missing, Uncovered, Needed };
struct CrustaceanBlobRawSegments;
struct CrustaceanBlobRawMigration;

extern "C" {
int32_t crustacean_manifests_latest(CrustaceanBlobItems<CrustaceanBlobPlace>,
                                    CrustaceanBlobSink<CrustaceanBlobGap>,
                                    CrustaceanBlobSink<size_t> latest);
void crustacean_manifests_surplus(CrustaceanBlobItems<CrustaceanBlobPlace>, size_t retained, CrustaceanBlobSink<size_t>);
CrustaceanBlobRawSegments* crustacean_segments_new(int64_t largest);
void crustacean_segments_drop(CrustaceanBlobRawSegments*);
uint32_t crustacean_segments_append(CrustaceanBlobRawSegments*, int64_t bytes);
void crustacean_segments_flushed(CrustaceanBlobRawSegments*, int64_t bytes);
void crustacean_segments_restart(CrustaceanBlobRawSegments*);
void crustacean_segments_written(const CrustaceanBlobRawSegments*, CrustaceanBlobTally*, int64_t* next);
void crustacean_restorable(int64_t since, CrustaceanBlobItems<CrustaceanBlobStored>, CrustaceanBlobRestorable*);
CrustaceanBlobReadiness crustacean_restore_readiness(uint32_t phase);
CrustaceanBlobRawMigration* crustacean_migration_new(CrustaceanBlobItems<CrustaceanBlobRestorableGranule>);
void crustacean_migration_drop(CrustaceanBlobRawMigration*);
int64_t crustacean_migration_latest(const CrustaceanBlobRawMigration*);
int64_t crustacean_migration_bytes(const CrustaceanBlobRawMigration*, CrustaceanSpan range);
int32_t crustacean_migration_progress(const CrustaceanBlobRawMigration*,
                                      CrustaceanSpan whole,
                                      CrustaceanBlobItems<CrustaceanSpan> unfinished,
                                      CrustaceanBlobMigrated*);
uint32_t crustacean_migration_splits(const CrustaceanBlobRawMigration*,
                                     CrustaceanSpan range,
                                     int64_t least,
                                     size_t most,
                                     CrustaceanBlobSink<CrustaceanKey>);
CrustaceanBlobReplay crustacean_migration_replay(const CrustaceanBlobRawMigration*,
                                             int64_t target,
                                             const CrustaceanBlobLogs*,
                                             CrustaceanBlobSink<size_t>);
}

template <class File>
std::vector<CrustaceanBlobPlace> toPlaces(const std::vector<File>& files) {
	std::vector<CrustaceanBlobPlace> places;
	for (const File& file : files) {
		places.push_back({ file.epoch, file.seqNo, file.segmentNo });
	}
	return places;
}
template <class File>
auto pickFrom(const std::vector<File>& files, std::vector<File>& picked) {
	return [&files, &picked](CrustaceanBlobItems<size_t> chosen) {
		for (size_t index : chosen) {
			picked.push_back(files[index]);
		}
	};
}
template <class File>
Optional<std::vector<File>> latestManifest(const std::vector<File>& files) {
	std::vector<File> latest;
	auto report = [](CrustaceanBlobItems<CrustaceanBlobGap> gaps) {
		for (const CrustaceanBlobGap& gap : gaps) {
			TraceEvent("BlobRestoreMissingSegment")
			    .detail("Url", SERVER_KNOBS->BLOB_RESTORE_MANIFEST_URL)
			    .detail("Epoch", gap.epoch)
			    .detail("SeqNo", gap.seqNo)
			    .detail("Expected", gap.expected)
			    .detail("Current", gap.found);
		}
	};
	auto pick = pickFrom(files, latest);
	bool found = crustacean_manifests_latest(
	    toItems(toPlaces(files)), toSink<CrustaceanBlobGap>(report), toSink<size_t>(pick));
	return found ? latest : Optional<std::vector<File>>();
}
template <class File>
std::vector<File> surplusManifest(const std::vector<File>& files, int retained) {
	std::vector<File> surplus;
	auto pick = pickFrom(files, surplus);
	crustacean_manifests_surplus(toItems(toPlaces(files)), retained, toSink<size_t>(pick));
	return surplus;
}
template <class File>
CrustaceanBlobRestorable restorableContents(Version startVersion, const std::vector<File>& files) {
	std::vector<CrustaceanBlobStored> stored;
	for (const File& file : files) {
		stored.push_back({ file.version, file.sizeInBytes, file.fileType == BG_FILE_TYPE_SNAPSHOT });
	}
	CrustaceanBlobRestorable contents;
	crustacean_restorable(startVersion, toItems(stored), &contents);
	return contents;
}

class CrustaceanBlobSegments : NonCopyable {
public:
	explicit CrustaceanBlobSegments(int64_t largest) : raw(crustacean_segments_new(largest)) {}
	~CrustaceanBlobSegments() { crustacean_segments_drop(raw); }

	bool append(int64_t bytes) { return crustacean_segments_append(raw, bytes); }
	void flushed(int64_t bytes) { crustacean_segments_flushed(raw, bytes); }
	void restart() { crustacean_segments_restart(raw); }
	CrustaceanBlobTally written() const {
		CrustaceanBlobTally tally;
		int64_t next;
		crustacean_segments_written(raw, &tally, &next);
		return tally;
	}
	int64_t next() const {
		CrustaceanBlobTally tally;
		int64_t next;
		crustacean_segments_written(raw, &tally, &next);
		return next;
	}

private:
	CrustaceanBlobRawSegments* raw;
};

class CrustaceanBlobMigration {
public:
	void load(const BlobGranuleRestoreVersionVector& granules) {
		std::vector<CrustaceanBlobRestorableGranule> restorable;
		for (const BlobGranuleRestoreVersion& granule : granules) {
			restorable.push_back({ toCrustacean(granule.keyRange), { granule.version, granule.sizeInBytes } });
		}
		raw.reset(crustacean_migration_new(toItems(restorable)));
	}
	Version maxVersion() const { return crustacean_migration_latest(raw.get()); }
	int64_t sizeInBytes(const KeyRangeRef& range) const {
		return crustacean_migration_bytes(raw.get(), toCrustacean(range));
	}
	CrustaceanBlobMigrated progress(const std::vector<KeyRangeRef>& unfinished) const {
		std::vector<CrustaceanSpan> spans;
		for (const KeyRangeRef& range : unfinished) {
			spans.push_back(toCrustacean(range));
		}
		CrustaceanBlobMigrated progress;
		crustaceanThrow(crustacean_migration_progress(raw.get(), toCrustacean(normalKeys), toItems(spans), &progress));
		return progress;
	}
	bool split(const KeyRangeRef& range, int64_t least, int most, SplitMetricsReply& reply) const {
		auto collect = [&reply](CrustaceanBlobItems<CrustaceanKey> keys) {
			for (const CrustaceanKey& key : keys) {
				reply.splits.push_back_deep(reply.splits.arena(), toRef(key));
			}
		};
		return crustacean_migration_splits(
		    raw.get(), toCrustacean(range), least, most, toSink<CrustaceanKey>(collect));
	}
	CrustaceanBlobReplay replay(Version target, CrustaceanBlobLogs logs, std::vector<size_t>& granules) const {
		auto collect = [&granules](CrustaceanBlobItems<size_t> given) { granules.assign(given.begin(), given.end()); };
		return crustacean_migration_replay(raw.get(), target, &logs, toSink<size_t>(collect));
	}

private:
	struct Drop {
		void operator()(CrustaceanBlobRawMigration* raw) const { crustacean_migration_drop(raw); }
	};
	std::unique_ptr<CrustaceanBlobRawMigration, Drop> raw{ crustacean_migration_new({ nullptr, 0 }) };
};
