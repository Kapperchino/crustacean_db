#pragma once
#include "CrustaceanBlobRecord.h"

struct CrustaceanBlobPastFiles {
	Future<GranuleFiles> loaded;
};
struct CrustaceanBlobPast {
	uint64_t id[2];
	CrustaceanSpan range;
	CrustaceanBlobPastFiles* files;
};
struct CrustaceanBlobPasts {
	const CrustaceanBlobPast* first;
	size_t count;

	const CrustaceanBlobPast* begin() const { return first; }
	const CrustaceanBlobPast* end() const { return first + count; }
};
struct CrustaceanBlobPastSink {
	void* context;
	void (*accept)(void* context, CrustaceanBlobPasts);
};
struct CrustaceanBlobRawLineage;
struct CrustaceanBlobRawWalk;

extern "C" {
CrustaceanBlobRawLineage* crustacean_lineage_new();
void crustacean_lineage_drop(CrustaceanBlobRawLineage*);
int32_t crustacean_lineage_visit(const CrustaceanBlobRawLineage*,
                                 CrustaceanSpan range,
                                 int64_t granuleSince,
                                 int64_t read,
                                 CrustaceanBlobPastSink touched,
                                 CrustaceanBlobPastSink covering);
CrustaceanBlobRawWalk* crustacean_walk_new(const CrustaceanBlobRecord* active);
void crustacean_walk_drop(CrustaceanBlobRawWalk*);
int32_t crustacean_walk_wanted(CrustaceanBlobRawWalk*, const CrustaceanBlobRawLineage*, CrustaceanBlobAncestor*);
int32_t crustacean_walk_supply(CrustaceanBlobRawWalk*, const CrustaceanBlobRecord* parent);
int32_t crustacean_walk_place(CrustaceanBlobRawWalk*, CrustaceanBlobRawLineage*);

CrustaceanBlobPastFiles* crustacean_past_files_new() {
	return new CrustaceanBlobPastFiles();
}
void crustacean_past_files_drop(CrustaceanBlobPastFiles* files) {
	delete files;
}
}

typedef std::pair<KeyRange, Future<GranuleFiles>> CrustaceanBlobPastChunk;

class CrustaceanBlobLineage : NonCopyable {
public:
	CrustaceanBlobLineage() : raw(crustacean_lineage_new()) {}
	~CrustaceanBlobLineage() { crustacean_lineage_drop(raw); }

	template <class Load>
	std::vector<CrustaceanBlobPastChunk> visit(const KeyRangeRef& range, Version granuleSince, Version read, Load load) const {
		std::vector<CrustaceanBlobPastChunk> chunks;
		int32_t code = crustacean_lineage_visit(
		    raw,
		    { toCrustacean(range.begin), toCrustacean(range.end) },
		    granuleSince,
		    read,
		    { &load, [](void* load, CrustaceanBlobPasts pasts) { ensureLoaded(*static_cast<Load*>(load), pasts); } },
		    { &chunks, [](void* chunks, CrustaceanBlobPasts pasts) {
			     for (const CrustaceanBlobPast& past : pasts) {
				     KeyRangeRef range(toRef(past.range.begin), toRef(past.range.end));
				     static_cast<std::vector<CrustaceanBlobPastChunk>*>(chunks)->emplace_back(range, past.files->loaded);
			     }
		     } });
		crustaceanThrow(code);
		return chunks;
	}

	CrustaceanBlobRawLineage* raw;

private:
	template <class Load>
	static void ensureLoaded(Load& load, CrustaceanBlobPasts pasts) {
		for (const CrustaceanBlobPast& past : pasts) {
			Future<GranuleFiles>& loaded = past.files->loaded;
			if (!loaded.isValid() || loaded.isError()) {
				loaded = load(UID(past.id[0], past.id[1]));
			}
		}
	}
};

class CrustaceanBlobWalk {
public:
	void start(const GranuleHistory& active) {
		withRecord(active, [this](const CrustaceanBlobRecord* record) { raw.reset(crustacean_walk_new(record)); });
	}
	bool wants(const CrustaceanBlobLineage& lineage) { return crustacean_walk_wanted(raw.get(), lineage.raw, &wanted); }
	bool place(CrustaceanBlobLineage& lineage) { return crustacean_walk_place(raw.get(), lineage.raw); }

	Key wantedKey() const { return blobGranuleHistoryKeyFor(wantedRange(), wanted.since); }

	void supply(const Optional<Value>& stored) {
		if (!stored.present()) {
			crustaceanThrow(crustacean_walk_supply(raw.get(), nullptr));
			return;
		}
		GranuleHistory parent(wantedRange(), wanted.since, decodeBlobGranuleHistoryValue(stored.get()));
		withRecord(parent, [this](const CrustaceanBlobRecord* record) {
			crustaceanThrow(crustacean_walk_supply(raw.get(), record));
		});
	}

private:
	KeyRangeRef wantedRange() const { return KeyRangeRef(toRef(wanted.range.begin), toRef(wanted.range.end)); }

	struct Drop {
		void operator()(CrustaceanBlobRawWalk* walk) const { crustacean_walk_drop(walk); }
	};

	std::unique_ptr<CrustaceanBlobRawWalk, Drop> raw;
	CrustaceanBlobAncestor wanted;
};
