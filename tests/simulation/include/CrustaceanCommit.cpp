#include "CrustaceanCommit.h"

template <class T>
static CrustaceanItems<T> items(const VectorRef<T>& values) {
	return { values.begin(), size_t(values.size()) };
}

template <class R, class T>
static CrustaceanCollector<R> into(std::vector<T>& collected) {
	return { &collected, [](void* collected, R item) {
		        static_cast<std::vector<T>*>(collected)->push_back(T(item));
	        } };
}

struct CrustaceanPlacedPair {
	Standalone<StringRef> first, second;
	explicit CrustaceanPlacedPair(const CrustaceanPlaced& placed)
	  : first(toRef(placed.first)), second(toRef(placed.second)) {}
};

Optional<KeyRef> crustaceanOverlap(const VectorRef<KeyRangeRef>& writes, const VectorRef<KeyRangeRef>& reads) {
	const CrustaceanKey begin = crustacean_commit_overlap(items(writes), items(reads));
	return begin.first ? Optional<KeyRef>(toRef(begin)) : Optional<KeyRef>();
}

static VectorRef<KeyRangeRef> placeConflicts(Arena& arena, const VectorRef<KeyRangeRef>& ranges, const KeyRef& prefix) {
	std::vector<CrustaceanPlacedPair> placed;
	placed.reserve(ranges.size());
	crustacean_commit_place_conflicts(
	    toCrustacean(prefix), items(ranges), into<CrustaceanPlaced, CrustaceanPlacedPair>(placed));
	VectorRef<KeyRangeRef> updated;
	updated.reserve(arena, ranges.size());
	for (const auto& range : placed) {
		updated.push_back(arena, KeyRangeRef(KeyRef(arena, range.first), KeyRef(arena, range.second)));
	}
	return updated;
}

void crustaceanApplyTenantPrefix(CommitTransactionRequest& req, const KeyRef& prefix) {
	std::vector<CrustaceanPlacedPair> placed;
	placed.reserve(req.transaction.mutations.size());
	crustacean_commit_place_mutations(toCrustacean(prefix),
	                                  items(req.transaction.mutations),
	                                  into<CrustaceanPlaced, CrustaceanPlacedPair>(placed));
	VectorRef<MutationRef> updated;
	updated.reserve(req.arena, placed.size());
	for (int i = 0; i < placed.size(); i++) {
		updated.push_back(req.arena,
		                  MutationRef(MutationRef::Type(req.transaction.mutations[i].type),
		                              StringRef(req.arena, placed[i].first),
		                              StringRef(req.arena, placed[i].second)));
	}
	req.transaction.mutations = updated;
	req.transaction.read_conflict_ranges = placeConflicts(req.arena, req.transaction.read_conflict_ranges, prefix);
	req.transaction.write_conflict_ranges = placeConflicts(req.arena, req.transaction.write_conflict_ranges, prefix);
}

Key crustaceanReportedConflict(const KeyRef& key, const KeyRef& prefix) {
	Key reported;
	crustacean_commit_reported(toCrustacean(prefix), toCrustacean(key), { &reported, [](void* reported, CrustaceanKey key) {
		                                                                     *static_cast<Key*>(reported) = toRef(key);
	                                                                     } });
	return reported;
}

std::vector<CrustaceanExpectedContent> crustaceanExpectedContents(const VectorRef<MutationRef>& mutations) {
	std::vector<CrustaceanExpectedContent> contents;
	crustacean_commit_expected(
	    items(mutations), { &contents, [](void* contents, CrustaceanExpected piece) {
		                       static_cast<std::vector<CrustaceanExpectedContent>*>(contents)->push_back(
		                           { KeyRangeRef(toRef(piece.begin), toRef(piece.end)),
		                             piece.cleared != 0,
		                             toRef(piece.value) });
	                       } });
	return contents;
}
