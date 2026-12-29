#pragma once
#include "CrustaceanBlobItems.h"
#include <deque>

struct CrustaceanBlobGranuleWrapping {
	const BlobGranuleCipherKeysCtx* cipher;
	int64_t chunkBytes;
	int32_t filter;
};
enum class CrustaceanBlobGranuleChange : uint32_t { Set, ClearRange, ClearKey };
struct CrustaceanBlobGranuleMutation {
	int64_t version;
	CrustaceanBlobGranuleChange change;
	StringRef first, second;
};
struct CrustaceanBlobGranuleFile {
	CrustaceanKey contents;
	int64_t version;
	const BlobGranuleCipherKeysCtx* cipher;
};
struct CrustaceanBlobGranule {
	int64_t since, until;
	CrustaceanSpan range;
	const CrustaceanBlobGranuleFile* snapshot;
	CrustaceanBlobItems<CrustaceanBlobGranuleFile> deltas;
	CrustaceanBlobItems<CrustaceanBlobGranuleMutation> recent;
};
struct CrustaceanBlobGranuleTally {
	int32_t snapshotRows, cleared, inserted, updated;
};
struct CrustaceanStoredFile {
	CrustaceanKey name;
	int64_t offset, length, wholeLength, version;
	const BlobGranuleCipherKeysCtx* cipher;
};
struct CrustaceanStoredGranule {
	int64_t included;
	CrustaceanSpan range;
	const CrustaceanStoredFile* snapshot;
	CrustaceanBlobItems<CrustaceanStoredFile> deltas;
	CrustaceanBlobItems<CrustaceanBlobGranuleMutation> recent;
};
struct CrustaceanGranuleLoader {
	void* context;
	int64_t (*start)(const char*, int, int64_t, int64_t, int64_t, void*);
	uint8_t* (*contents)(int64_t, void*);
	void (*release)(int64_t, void*);
};
struct CrustaceanGranuleReceiver {
	void* context;
	void (*accept)(void*, const CrustaceanBlobGranuleTally&, CrustaceanBlobItems<KeyValueRef>);
};

extern "C" {
int32_t crustacean_granule_write_snapshot(CrustaceanBlobItems<KeyValueRef>,
                                          int32_t unsorted,
                                          const CrustaceanBlobGranuleWrapping*,
                                          CrustaceanBlobSink<CrustaceanKey>);
int32_t crustacean_granule_write_deltas(CrustaceanBlobItems<CrustaceanBlobGranuleMutation>,
                                        size_t versions,
                                        CrustaceanSpan range,
                                        const CrustaceanBlobGranuleWrapping*,
                                        CrustaceanBlobSink<CrustaceanKey>);
int32_t crustacean_granule_read_snapshot(CrustaceanKey file,
                                         const BlobGranuleCipherKeysCtx*,
                                         CrustaceanSpan range,
                                         CrustaceanBlobSink<KeyValueRef>);
int32_t crustacean_granule_read_history(CrustaceanKey file,
                                        const BlobGranuleCipherKeysCtx*,
                                        CrustaceanBlobSink<CrustaceanBlobGranuleMutation>);
int32_t crustacean_granule_materialize(const CrustaceanBlobGranule*,
                                       CrustaceanBlobGranuleTally*,
                                       CrustaceanBlobSink<KeyValueRef>);
int32_t crustacean_granules_load(CrustaceanBlobItems<CrustaceanStoredGranule>,
                                 int64_t since,
                                 int64_t until,
                                 size_t parallelism,
                                 const CrustaceanGranuleLoader*,
                                 CrustaceanGranuleReceiver);
}

static_assert(sizeof(StringRef) == 12);
static_assert(sizeof(KeyValueRef) == 24);
static_assert(sizeof(DeltaBoundaryRef) == 48);
static_assert(sizeof(ValueAndVersionRef) == 24);

namespace {

template <class Work>
int32_t errorOf(Work work) {
	try {
		work();
		return error_code_success;
	} catch (Error& e) {
		return e.code();
	}
}

void throwOn(int32_t code) {
	if (code == error_code_unsupported_format_version) {
		TraceEvent(SevWarn, "BlobGranuleFileInvalidFormatVersion").suppressFor(5.0);
	}
	crustaceanThrow(code);
}

CrustaceanSpan toSpan(const KeyRangeRef& range) {
	return { toCrustacean(range.begin), toCrustacean(range.end) };
}
const BlobGranuleCipherKeysCtx* toCipher(const Optional<BlobGranuleCipherKeysCtx>& cipher) {
	return cipher.present() ? &cipher.get() : nullptr;
}

Value joined(CrustaceanBlobItems<CrustaceanKey> parts) {
	size_t size = 0;
	for (const CrustaceanKey& part : parts) {
		size += part.count;
	}
	Value whole = makeString(size);
	uint8_t* target = mutateString(whole);
	for (const CrustaceanKey& part : parts) {
		target = std::copy_n(part.first, part.count, target);
	}
	return whole;
}

CrustaceanBlobSink<CrustaceanKey> sinkTo(Value& file) {
	return { &file, [](void* file, CrustaceanBlobItems<CrustaceanKey> parts) { *static_cast<Value*>(file) = joined(parts); } };
}

void copyRows(CrustaceanBlobItems<KeyValueRef> rows, RangeResult& target) {
	size_t size = 0;
	for (const KeyValueRef& row : rows) {
		size += row.key.size() + row.value.size();
	}
	uint8_t* bytes = new (target.arena()) uint8_t[size];
	auto copied = [&](const StringRef& text) {
		StringRef copy(bytes, text.size());
		bytes = std::copy(text.begin(), text.end(), bytes);
		return copy;
	};
	target.reserve(target.arena(), rows.count);
	for (const KeyValueRef& row : rows) {
		KeyRef key = copied(row.key);
		target.push_back(target.arena(), KeyValueRef(key, copied(row.value)));
	}
}

CrustaceanBlobSink<KeyValueRef> sinkTo(RangeResult& rows) {
	return { &rows, [](void* target, CrustaceanBlobItems<KeyValueRef> rows) {
		        copyRows(rows, *static_cast<RangeResult*>(target));
	        } };
}

std::vector<CrustaceanBlobGranuleMutation> toMutations(const GranuleDeltas& deltas) {
	std::vector<CrustaceanBlobGranuleMutation> mutations;
	mutations.reserve(deltas.size());
	for (const MutationsAndVersionRef& delta : deltas) {
		for (const MutationRef& mutation : delta.mutations) {
			ASSERT(mutation.type == MutationRef::SetValue || mutation.type == MutationRef::ClearRange);
			mutations.push_back({ delta.version,
			                      mutation.type == MutationRef::SetValue ? CrustaceanBlobGranuleChange::Set
			                                                             : CrustaceanBlobGranuleChange::ClearRange,
			                      mutation.param1,
			                      mutation.param2 });
		}
	}
	return mutations;
}

CrustaceanBlobGranuleWrapping toWrapping(int chunkBytes,
                                     const Optional<CompressionFilter>& filter,
                                     const Optional<BlobGranuleCipherKeysCtx>& cipher) {
	return { toCipher(cipher), chunkBytes, filter.present() ? int32_t(filter.get()) : -1 };
}

Value crustaceanSnapshotFile(const GranuleSnapshot& snapshot,
                             int chunkBytes,
                             const Optional<CompressionFilter>& filter,
                             const Optional<BlobGranuleCipherKeysCtx>& cipher,
                             bool sorted) {
	Value file;
	CrustaceanBlobGranuleWrapping wrapping = toWrapping(chunkBytes, filter, cipher);
	throwOn(crustacean_granule_write_snapshot(toItems(snapshot), !sorted, &wrapping, sinkTo(file)));
	return file;
}

Value crustaceanDeltaFile(const GranuleDeltas& deltas,
                          const KeyRangeRef& range,
                          int chunkBytes,
                          const Optional<CompressionFilter>& filter,
                          const Optional<BlobGranuleCipherKeysCtx>& cipher) {
	Value file;
	CrustaceanBlobGranuleWrapping wrapping = toWrapping(chunkBytes, filter, cipher);
	std::vector<CrustaceanBlobGranuleMutation> mutations = toMutations(deltas);
	throwOn(crustacean_granule_write_deltas(
	    toItems(mutations), deltas.size(), toSpan(range), &wrapping, sinkTo(file)));
	return file;
}

RangeResult crustaceanSnapshotRows(const StringRef& file,
                                   const KeyRangeRef& range,
                                   const Optional<BlobGranuleCipherKeysCtx>& cipher) {
	RangeResult rows;
	throwOn(crustacean_granule_read_snapshot(toCrustacean(file), toCipher(cipher), toSpan(range), sinkTo(rows)));
	return rows;
}

typedef Standalone<VectorRef<GranuleMutationRef>> GranuleMutations;

GranuleMutations crustaceanDeltaHistory(const StringRef& file,
                                        const Optional<KeyRef>& prefix,
                                        const Optional<BlobGranuleCipherKeysCtx>& cipher) {
	struct Target {
		KeyRef prefix;
		GranuleMutations mutations;
	} target{ prefix.orDefault(KeyRef()), {} };
	throwOn(crustacean_granule_read_history(
	    toCrustacean(file), toCipher(cipher), { &target, [](void* context, CrustaceanBlobItems<CrustaceanBlobGranuleMutation> items) {
		                                           Target* target = static_cast<Target*>(context);
		                                           GranuleMutations& mutations = target->mutations;
		                                           for (const CrustaceanBlobGranuleMutation& it : items) {
			                                           bool set = it.change == CrustaceanBlobGranuleChange::Set;
			                                           bool range = it.change == CrustaceanBlobGranuleChange::ClearRange;
			                                           KeyRef key = it.first.removePrefix(target->prefix);
			                                           StringRef second = set     ? it.second
			                                                              : range ? it.second.removePrefix(target->prefix)
			                                                                      : keyAfter(key, mutations.arena());
			                                           mutations.push_back_deep(
			                                               mutations.arena(),
			                                               GranuleMutationRef(
			                                                   set ? MutationRef::SetValue : MutationRef::ClearRange,
			                                                   it.version,
			                                                   key,
			                                                   second));
		                                           }
	                                           } }));
	return target.mutations;
}

CrustaceanBlobGranuleFile toFile(const StringRef& contents, const BlobFilePointerRef& pointer) {
	return { toCrustacean(contents), pointer.fileVersion, toCipher(pointer.cipherKeysCtx) };
}

bool isInVersionOrder(const BlobGranuleChunkRef& chunk) {
	std::vector<Version> versions{ 0 };
	if (chunk.snapshotFile.present()) {
		versions.push_back(chunk.snapshotFile.get().fileVersion);
	}
	for (const BlobFilePointerRef& delta : chunk.deltaFiles) {
		versions.push_back(delta.fileVersion);
	}
	if (!chunk.newDeltas.empty()) {
		versions.push_back(chunk.newDeltas.front().version);
	}
	return std::adjacent_find(versions.begin(), versions.end(), std::greater_equal<Version>()) == versions.end();
}

RangeResult crustaceanMaterialized(const BlobGranuleChunkRef& chunk,
                                   const KeyRangeRef& keys,
                                   Version beginVersion,
                                   Version readVersion,
                                   const Optional<StringRef>& snapshotData,
                                   const std::vector<StringRef>& deltaData,
                                   GranuleMaterializeStats& stats) {
	ASSERT(readVersion == chunk.includedVersion);
	ASSERT(snapshotData.present() == chunk.snapshotFile.present());
	ASSERT(deltaData.size() == chunk.deltaFiles.size());
	ASSERT_WE_THINK((chunk.deltaFiles.empty() && chunk.newDeltas.empty()) || isInVersionOrder(chunk));
	KeyRef prefix = chunk.tenantPrefix.orDefault(KeyRef());
	KeyRange range = keys.withPrefix(prefix);
	std::vector<CrustaceanBlobGranuleFile> deltas;
	deltas.reserve(deltaData.size());
	for (int i = 0; i < deltaData.size(); i++) {
		deltas.push_back(toFile(deltaData[i], chunk.deltaFiles[i]));
		stats.inputBytes += deltaData[i].size();
	}
	Optional<CrustaceanBlobGranuleFile> snapshot;
	if (snapshotData.present()) {
		snapshot = toFile(snapshotData.get(), chunk.snapshotFile.get());
		stats.inputBytes += snapshotData.get().size();
	}
	if (!chunk.newDeltas.empty()) {
		stats.inputBytes += chunk.newDeltas.expectedSize();
	}
	std::vector<CrustaceanBlobGranuleMutation> recent = toMutations(chunk.newDeltas);
	CrustaceanBlobGranule granule{ beginVersion,
		                       readVersion,
		                       toSpan(range),
		                       snapshot.present() ? &snapshot.get() : nullptr,
		                       toItems(deltas),
		                       toItems(recent) };
	CrustaceanBlobGranuleTally tally;
	RangeResult rows;
	throwOn(crustacean_granule_materialize(&granule, &tally, sinkTo(rows)));
	if (prefix.size()) {
		for (KeyValueRef& row : rows) {
			row.key = row.key.removePrefix(prefix);
		}
	}
	stats.outputBytes += rows.expectedSize();
	stats.snapshotRows += tally.snapshotRows;
	stats.rowsCleared += tally.cleared;
	stats.rowsInserted += tally.inserted;
	stats.rowsUpdated += tally.updated;
	return rows;
}

CrustaceanStoredFile toStored(const BlobFilePointerRef& file) {
	return { toCrustacean(file.filename), file.offset, file.length, file.fullFileLength, file.fileVersion,
		     toCipher(file.cipherKeysCtx) };
}

struct CrustaceanLoadingGranule : NonCopyable {
	CrustaceanLoadingGranule(const BlobGranuleChunkRef& chunk, const KeyRangeRef& keys)
	  : prefix(chunk.tenantPrefix.orDefault(KeyRef())), range(keys.withPrefix(prefix)),
	    recent(toMutations(chunk.newDeltas)), bytes(chunk.newDeltas.empty() ? 0 : chunk.newDeltas.expectedSize()) {
		if (chunk.snapshotFile.present()) {
			snapshot = toStored(chunk.snapshotFile.get());
			bytes += snapshot.get().length;
		}
		for (const BlobFilePointerRef& file : chunk.deltaFiles) {
			deltas.push_back(toStored(file));
			bytes += file.length;
		}
	}

	CrustaceanStoredGranule stored(Version included) const {
		return { included,
			     toSpan(range),
			     snapshot.present() ? &snapshot.get() : nullptr,
			     toItems(deltas),
			     toItems(recent) };
	}

	const KeyRef prefix;
	const KeyRange range;
	Optional<CrustaceanStoredFile> snapshot;
	std::vector<CrustaceanStoredFile> deltas;
	const std::vector<CrustaceanBlobGranuleMutation> recent;
	int64_t bytes;
};

struct CrustaceanLoadedGranules : NonCopyable {
	explicit CrustaceanLoadedGranules(GranuleMaterializeStats& stats) : stats(stats) {}

	void accept(const CrustaceanBlobGranuleTally& tally, CrustaceanBlobItems<KeyValueRef> loaded) {
		const CrustaceanLoadingGranule& granule = granules[done++];
		const int first = rows.size();
		copyRows(loaded, rows);
		for (int row = first; row < rows.size(); row++) {
			rows[row].key = rows[row].key.removePrefix(granule.prefix);
			stats.outputBytes += rows[row].expectedSize();
		}
		stats.inputBytes += granule.bytes;
		stats.snapshotRows += tally.snapshotRows;
		stats.rowsCleared += tally.cleared;
		stats.rowsInserted += tally.inserted;
		stats.rowsUpdated += tally.updated;
	}

	GranuleMaterializeStats& stats;
	std::deque<CrustaceanLoadingGranule> granules;
	size_t done = 0;
	RangeResult rows;
};

bool isSame(const GranuleMutationRef& one, const GranuleMutationRef& other) {
	return one.type == other.type && one.version == other.version && one.param1 == other.param1 &&
	       one.param2 == other.param2;
}

}

extern "C" {

int32_t crustacean_granule_compress(CrustaceanKey plain, Standalone<StringRef>** packed) {
	return errorOf([&]() {
		Arena arena;
		StringRef contents = CompressionUtils::compress(
		    CompressionFilter::ZSTD,
		    toRef(plain),
		    CompressionUtils::getDefaultCompressionLevel(CompressionFilter::ZSTD),
		    arena);
		*packed = new Standalone<StringRef>(contents, arena);
	});
}

int32_t crustacean_granule_expand(CrustaceanKey packed, Standalone<StringRef>** plain) {
	return errorOf([&]() {
		Arena arena;
		StringRef contents = CompressionUtils::decompress(CompressionFilter::ZSTD, toRef(packed), arena);
		*plain = new Standalone<StringRef>(contents, arena);
	});
}

int32_t crustacean_granule_seal(const BlobGranuleCipherKeysCtx* cipher,
                                CrustaceanKey plain,
                                Standalone<StringRef>** header,
                                Standalone<StringRef>** contents) {
	return errorOf([&]() {
		Arena arena;
		IndexBlobGranuleFileChunkRef chunk;
		chunk.buffer = toRef(plain);
		IndexBlobGranuleFileChunkRef::encrypt(*cipher, chunk, arena);
		*header = new Standalone<StringRef>(chunk.encryptHeaderRef.get(), arena);
		*contents = new Standalone<StringRef>(chunk.buffer, arena);
	});
}

int32_t crustacean_granule_open(const BlobGranuleCipherKeysCtx* cipher,
                                CrustaceanKey header,
                                CrustaceanKey contents,
                                Standalone<StringRef>** plain) {
	return errorOf([&]() {
		Arena arena;
		IndexBlobGranuleFileChunkRef chunk;
		chunk.encryptHeaderRef = toRef(header);
		chunk.buffer = toRef(contents);
		StringRef opened = IndexBlobGranuleFileChunkRef::decrypt(*cipher, chunk, arena);
		*plain = new Standalone<StringRef>(opened, arena);
	});
}
}

Value serializeChunkedSnapshot(const Standalone<StringRef>& fileName,
                               const Standalone<GranuleSnapshot>& snapshot,
                               int chunkBytes,
                               Optional<CompressionFilter> filter,
                               Optional<BlobGranuleCipherKeysCtx> cipher,
                               bool sorted) {
	Value ported = crustaceanSnapshotFile(snapshot, chunkBytes, filter, cipher, sorted);
#ifdef CRUSTACEAN_SHADOW
	Value original = upstream::serializeChunkedSnapshot(fileName, snapshot, chunkBytes, filter, cipher, sorted);
	UNSTOPPABLE_ASSERT(ported == original);
#endif
	return ported;
}

Value serializeChunkedDeltaFile(const Standalone<StringRef>& fileName,
                                const Standalone<GranuleDeltas>& deltas,
                                const KeyRangeRef& range,
                                int chunkBytes,
                                Optional<CompressionFilter> filter,
                                Optional<BlobGranuleCipherKeysCtx> cipher) {
	Value ported = crustaceanDeltaFile(deltas, range, chunkBytes, filter, cipher);
#ifdef CRUSTACEAN_SHADOW
	Value original = upstream::serializeChunkedDeltaFile(fileName, deltas, range, chunkBytes, filter, cipher);
	UNSTOPPABLE_ASSERT(ported == original);
#endif
	return ported;
}

RangeResult materializeBlobGranule(const BlobGranuleChunkRef& chunk,
                                   KeyRangeRef keys,
                                   Version beginVersion,
                                   Version readVersion,
                                   Optional<StringRef> snapshotData,
                                   const std::vector<StringRef>& deltaData,
                                   GranuleMaterializeStats& stats) {
#ifdef CRUSTACEAN_SHADOW
	GranuleMaterializeStats expected = stats;
	RangeResult original =
	    upstream::materializeBlobGranule(chunk, keys, beginVersion, readVersion, snapshotData, deltaData, expected);
#endif
	RangeResult ported =
	    crustaceanMaterialized(chunk, keys, beginVersion, readVersion, snapshotData, deltaData, stats);
#ifdef CRUSTACEAN_SHADOW
	UNSTOPPABLE_ASSERT(ported == original);
	UNSTOPPABLE_ASSERT(stats.inputBytes == expected.inputBytes && stats.outputBytes == expected.outputBytes);
	UNSTOPPABLE_ASSERT(stats.snapshotRows == expected.snapshotRows && stats.rowsCleared == expected.rowsCleared);
	UNSTOPPABLE_ASSERT(stats.rowsInserted == expected.rowsInserted && stats.rowsUpdated == expected.rowsUpdated);
#endif
	return ported;
}

ErrorOr<RangeResult> loadAndMaterializeBlobGranules(const Standalone<VectorRef<BlobGranuleChunkRef>>& files,
                                                    const KeyRangeRef& keys,
                                                    Version beginVersion,
                                                    Version readVersion,
                                                    ReadBlobGranuleContext context,
                                                    GranuleMaterializeStats& stats) {
	const int most = CLIENT_KNOBS->BG_MAX_GRANULE_PARALLELISM;
	const size_t parallelism = std::clamp(context.granuleParallelism, 1, most);
	const CrustaceanGranuleLoader loader{
		context.userContext, context.start_load_f, context.get_load_f, context.free_load_f
	};
	CrustaceanLoadedGranules loaded(stats);
	std::vector<CrustaceanStoredGranule> stored;
	const int32_t failure = errorOf([&]() {
		for (const BlobGranuleChunkRef& chunk : files) {
			ASSERT_WE_THINK((chunk.deltaFiles.empty() && chunk.newDeltas.empty()) || isInVersionOrder(chunk));
			loaded.granules.emplace_back(chunk, keys);
			stored.push_back(loaded.granules.back().stored(chunk.includedVersion));
		}
		const auto accept = [](void* context,
		                       const CrustaceanBlobGranuleTally& tally,
		                       CrustaceanBlobItems<KeyValueRef> rows) {
			static_cast<CrustaceanLoadedGranules*>(context)->accept(tally, rows);
		};
		throwOn(crustacean_granules_load(
		    toItems(stored), beginVersion, readVersion, parallelism, &loader, { &loaded, accept }));
	});
	if (failure != error_code_success) {
		return ErrorOr<RangeResult>(Error::fromCode(failure));
	}
	return ErrorOr<RangeResult>(loaded.rows);
}

RangeResult bgReadSnapshotFile(const StringRef& file,
                               Optional<KeyRef> prefix,
                               Optional<BlobGranuleCipherKeysCtx> cipher,
                               const KeyRangeRef& range) {
	RangeResult ported = crustaceanSnapshotRows(file, range, cipher);
	for (KeyValueRef& row : ported) {
		row.key = row.key.removePrefix(prefix.orDefault(KeyRef()));
	}
#ifdef CRUSTACEAN_SHADOW
	UNSTOPPABLE_ASSERT(ported == upstream::bgReadSnapshotFile(file, prefix, cipher, range));
#endif
	return ported;
}

GranuleMutations bgReadDeltaFile(const StringRef& file,
                                 Optional<KeyRef> prefix,
                                 Optional<BlobGranuleCipherKeysCtx> cipher) {
	GranuleMutations ported = crustaceanDeltaHistory(file, prefix, cipher);
#ifdef CRUSTACEAN_SHADOW
	GranuleMutations original = upstream::bgReadDeltaFile(file, prefix, cipher);
	UNSTOPPABLE_ASSERT(std::equal(ported.begin(), ported.end(), original.begin(), original.end(), isSame));
#endif
	return ported;
}
