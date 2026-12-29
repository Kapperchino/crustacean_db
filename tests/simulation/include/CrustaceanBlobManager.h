#pragma once
#include "CrustaceanBlobRecord.h"

struct CrustaceanBlobListing {
	CrustaceanKey begin;
	int32_t blobbed;
};
struct CrustaceanBlobRawManager;

extern "C" {
CrustaceanBlobRawManager* crustacean_manager_new();
void crustacean_manager_drop(CrustaceanBlobRawManager*);
void crustacean_manager_list(CrustaceanBlobRawManager*,
                             CrustaceanBlobItems<CrustaceanBlobListing>,
                             CrustaceanBlobSink<CrustaceanSpan> added,
                             CrustaceanBlobSink<CrustaceanSpan> removed);
void crustacean_manager_listings(const CrustaceanBlobRawManager*, CrustaceanBlobSink<CrustaceanBlobListing>);
}

struct CrustaceanBlobManager : NonCopyable {
	CrustaceanBlobManager() : raw(crustacean_manager_new()) {}
	~CrustaceanBlobManager() { crustacean_manager_drop(raw); }

	CrustaceanBlobRawManager* const raw;
};

inline auto appendTo(Arena& arena, VectorRef<KeyRangeRef>* ranges) {
	return [&arena, ranges](CrustaceanBlobItems<CrustaceanSpan> spans) {
		for (const CrustaceanSpan& span : spans) {
			ranges->push_back_deep(arena, toRef(span));
		}
	};
}

inline void updateClientBlobRanges(int64_t,
                                   CrustaceanBlobManager* manager,
                                   const RangeResult& rows,
                                   Arena& arena,
                                   VectorRef<KeyRangeRef>* added,
                                   VectorRef<KeyRangeRef>* removed) {
	std::vector<CrustaceanBlobListing> listings;
	for (const KeyValueRef& row : rows) {
		listings.push_back({ toCrustacean(row.key), isBlobRangeActive(row.value) });
	}
	auto add = appendTo(arena, added);
	auto remove = appendTo(arena, removed);
	crustacean_manager_list(
	    manager->raw, toItems(listings), toSink<CrustaceanSpan>(add), toSink<CrustaceanSpan>(remove));
}

inline void getRanges(std::vector<std::pair<KeyRangeRef, bool>>& ranges, const CrustaceanBlobManager& manager) {
	auto collect = [&ranges](CrustaceanBlobItems<CrustaceanBlobListing> listings) {
		for (size_t index = 0; index < listings.count; index++) {
			KeyRef end = index + 1 < listings.count ? toRef(listings.first[index + 1].begin) : normalKeys.end;
			KeyRangeRef range(toRef(listings.first[index].begin), end);
			ranges.emplace_back(range, listings.first[index].blobbed);
		}
	};
	crustacean_manager_listings(manager.raw, toSink<CrustaceanBlobListing>(collect));
}
