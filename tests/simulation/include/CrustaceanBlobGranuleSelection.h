#pragma once
#include "CrustaceanBytes.h"
#include "CrustaceanBlobPlacedFile.h"

enum class CrustaceanBlobGranuleStart : uint32_t { Snapshot, Changes, Cheapest };
enum class CrustaceanBlobGranulePurpose : uint32_t { Read, Summary };
struct CrustaceanBlobGranuleQuery {
	const CrustaceanBlobPlacedFile* snapshots;
	size_t snapshotCount;
	const CrustaceanBlobPlacedFile* deltas;
	size_t deltaCount;
	int64_t since, until;
	CrustaceanBlobGranuleStart start;
	CrustaceanBlobGranulePurpose purpose;
};
struct CrustaceanBlobGranuleSelection {
	int64_t snapshot, firstDelta, endDelta, included, deltaBytes;
};

extern "C" int32_t crustacean_granule_select(const CrustaceanBlobGranuleQuery*, CrustaceanBlobGranuleSelection*);

namespace {

std::vector<CrustaceanBlobPlacedFile> toPlaced(const std::vector<BlobFileIndex>& files) {
	std::vector<CrustaceanBlobPlacedFile> placed;
	placed.reserve(files.size());
	for (const BlobFileIndex& file : files) {
		placed.push_back({ file.version, file.length });
	}
	return placed;
}

CrustaceanBlobGranuleStart toStart(Version since, bool canCollapse) {
	if (since == 0) {
		return CrustaceanBlobGranuleStart::Snapshot;
	}
	return canCollapse ? CrustaceanBlobGranuleStart::Cheapest : CrustaceanBlobGranuleStart::Changes;
}

BlobFilePointerRef toPointer(Arena& arena, const BlobFileIndex& file, bool summarized) {
	return BlobFilePointerRef(arena,
	                          summarized ? "" : file.filename,
	                          file.offset,
	                          file.length,
	                          file.fullFileLength,
	                          file.version,
	                          summarized ? Optional<BlobGranuleCipherKeysMeta>() : file.cipherKeysMeta);
}

} // namespace

void GranuleFiles::getFiles(Version since,
                            Version until,
                            bool canCollapse,
                            BlobGranuleChunkRef& chunk,
                            Arena& arena,
                            int64_t& deltaBytes,
                            bool summarize) const {
	std::vector<CrustaceanBlobPlacedFile> snapshots = toPlaced(snapshotFiles);
	std::vector<CrustaceanBlobPlacedFile> deltas = toPlaced(deltaFiles);
	CrustaceanBlobGranuleQuery query{ snapshots.data(),
		                          snapshots.size(),
		                          deltas.data(),
		                          deltas.size(),
		                          since,
		                          until,
		                          toStart(since, canCollapse),
		                          summarize ? CrustaceanBlobGranulePurpose::Summary : CrustaceanBlobGranulePurpose::Read };
	CrustaceanBlobGranuleSelection selected;
	crustaceanThrow(crustacean_granule_select(&query, &selected));
	chunk.snapshotVersion = invalidVersion;
	if (selected.snapshot >= 0) {
		const BlobFileIndex& snapshot = snapshotFiles[selected.snapshot];
		chunk.snapshotVersion = snapshot.version;
		chunk.snapshotFile = toPointer(arena, snapshot, summarize);
	}
	for (int64_t i = selected.firstDelta; i < selected.endDelta; i++) {
		const BlobFileIndex& delta = deltaFiles[i];
		chunk.deltaFiles.push_back(arena, toPointer(arena, delta, summarize && delta.version != until));
	}
	deltaBytes += selected.deltaBytes;
	chunk.includedVersion = selected.included;
}
