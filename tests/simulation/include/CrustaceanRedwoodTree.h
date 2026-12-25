#pragma once
#include "CrustaceanFlow.h"

struct CrustaceanBTree;
struct CrustaceanTreeSearch;
struct CrustaceanTreeRangeSink;
struct CrustaceanTreeValueSink;

struct CrustaceanBTreeOptions {
	CrustaceanKey name;
	int32_t isWitnessed;
	int32_t imbalance;
	double largestSlack, slackSpread;
	int64_t cachedFromHeight;
	int64_t sweptAtOnce, fewestSwept, mostSwept;
};
struct CrustaceanTreeRangeQuery {
	CrustaceanSpan range;
	int64_t rows, bytes;
	uint32_t reason;
	int32_t isBackward, bypassesCache, prefetches;
};
struct CrustaceanTreePosition {
	CrustaceanKey key, value;
	int32_t isPlaced;
};

extern "C" {
CrustaceanBTree* crustacean_btree_open(class VersionedBTree* host, int64_t* meter, const CrustaceanBTreeOptions*);
void crustacean_btree_close(CrustaceanBTree*);
uint64_t crustacean_btree_opened(const CrustaceanBTree*, CrustaceanCompletion);
void crustacean_btree_set(const CrustaceanBTree*, CrustaceanKey key, CrustaceanKey value);
void crustacean_btree_clear_key(const CrustaceanBTree*, CrustaceanKey);
void crustacean_btree_clear(const CrustaceanBTree*, CrustaceanSpan);
void crustacean_btree_retain_from(const CrustaceanBTree*, int64_t version);
uint64_t crustacean_btree_commit(const CrustaceanBTree*, int64_t version, CrustaceanCompletion);
uint64_t crustacean_btree_clear_and_audit(const CrustaceanBTree*, CrustaceanCompletion);
uint64_t crustacean_btree_read_range(const CrustaceanBTree*,
                                     const CrustaceanTreeRangeQuery*,
                                     CrustaceanTreeRangeSink*,
                                     CrustaceanCompletion);
uint64_t crustacean_btree_read_value(const CrustaceanBTree*,
                                     CrustaceanKey,
                                     int32_t bypassesCache,
                                     CrustaceanTreeValueSink*,
                                     CrustaceanCompletion);

CrustaceanTreeSearch* crustacean_btree_search(const CrustaceanBTree*,
                                          int64_t version,
                                          uint32_t reason,
                                          int32_t bypassesCache,
                                          CrustaceanOutcome*);
void crustacean_tree_search_close(CrustaceanTreeSearch*);
uint64_t crustacean_tree_search_open(const CrustaceanTreeSearch*, CrustaceanCompletion);
uint64_t crustacean_tree_search_seek(const CrustaceanTreeSearch*, CrustaceanKey, CrustaceanCompletion);
uint64_t crustacean_tree_search_at_least(const CrustaceanTreeSearch*, CrustaceanKey, CrustaceanCompletion);
uint64_t crustacean_tree_search_less_than(const CrustaceanTreeSearch*, CrustaceanKey, CrustaceanCompletion);
uint64_t crustacean_tree_search_step(const CrustaceanTreeSearch*, int32_t isBackward, CrustaceanCompletion);
CrustaceanTreePosition crustacean_tree_search_position(const CrustaceanTreeSearch*);
const ArenaPage* crustacean_tree_search_page(const CrustaceanTreeSearch*);
CrustaceanOutcome crustacean_tree_search_prefetch(const CrustaceanTreeSearch*,
                                                  CrustaceanKey limit,
                                                  int32_t isBackward,
                                                  int64_t rows,
                                                  int64_t bytes);

void crustacean_tree_decoding_release(const void*);
size_t crustacean_tree_witness_samples(CrustaceanKey name);
CrustaceanKey crustacean_tree_witness_sample(CrustaceanKey name, size_t index);
}

struct CrustaceanTreeDecoding : ReferenceCounted<CrustaceanTreeDecoding>, NonCopyable {
	explicit CrustaceanTreeDecoding(const void* cache) : cache(cache) {}
	~CrustaceanTreeDecoding() {
		if (cache) {
			crustacean_tree_decoding_release(cache);
		}
	}
	const void* cache;
};

struct CrustaceanTreeRangeSink : ReferenceCounted<CrustaceanTreeRangeSink>, NonCopyable {
	RangeResult result;
};
struct CrustaceanTreeValueSink : ReferenceCounted<CrustaceanTreeValueSink>, NonCopyable {
	Optional<Value> result;
};

class DecodeBoundaryVerifier {
public:
	struct Samples {
		std::string name;
		size_t size() const { return crustacean_tree_witness_samples(toCrustacean(StringRef(name))); }
		bool empty() const { return size() == 0; }
	} boundarySamples;

	static DecodeBoundaryVerifier* getVerifier(std::string name) {
		static std::map<std::string, DecodeBoundaryVerifier> verifiers;
		if (g_network->isSimulated() && !g_simulator->restarted) {
			auto verifier = &verifiers[name];
			verifier->boundarySamples.name = name;
			return verifier;
		}
		return nullptr;
	}

	void setKeyProvider(Reference<IPageEncryptionKeyProvider>) {}

	Key getSample() const {
		return boundarySamples.empty() ? Key() : sample(deterministicRandom()->randomInt(0, boundarySamples.size()));
	}

private:
	Key sample(int index) const {
		return toRef(crustacean_tree_witness_sample(toCrustacean(StringRef(boundarySamples.name)), index));
	}
};

class CrustaceanBTreeCursor {
public:
	struct Cache {
		Arena arena;
	};
	struct Position {
		Cache* cache;
	};
	struct PathEntry {
		Position cursor;
		Reference<const ArenaPage> page;
	};

	Future<Void> init(CrustaceanTreeSearch* opened) {
		search = makeReference<Search>(opened);
		return run<Void>([&](auto completion) { return crustacean_tree_search_open(opened, completion); });
	}
	bool intialized() const { return search.isValid(); }
	bool isValid() const { return position().isPlaced; }

	RedwoodRecordRef get() {
		CrustaceanTreePosition current = position();
		return RedwoodRecordRef(KeyRef(cache.arena, toRef(current.key)), toRef(current.value));
	}
	PathEntry back() {
		auto page = crustacean_tree_search_page(search->raw);
		return { { &cache }, Reference<const ArenaPage>::addRef(page) };
	}

	Future<int> seek(RedwoodRecordRef query) {
		return run<int>([&](auto completion) {
			return crustacean_tree_search_seek(search->raw, toCrustacean(query.key), completion);
		});
	}
	Future<Void> seekGTE(RedwoodRecordRef query) {
		return run<Void>([&](auto completion) {
			return crustacean_tree_search_at_least(search->raw, toCrustacean(query.key), completion);
		});
	}
	Future<Void> seekLT(RedwoodRecordRef query) {
		return run<Void>([&](auto completion) {
			return crustacean_tree_search_less_than(search->raw, toCrustacean(query.key), completion);
		});
	}
	Future<Void> moveNext() { return step(0); }
	Future<Void> movePrev() { return step(1); }

	void prefetch(KeyRef rangeEnd, bool directionForward, int recordLimit, int byteLimit) {
		auto outcome = crustacean_tree_search_prefetch(
		    search->raw, toCrustacean(rangeEnd), !directionForward, recordLimit, byteLimit);
		if (outcome.state == CrustaceanState::Failed) {
			throw toError(outcome);
		}
	}

private:
	struct Search : ReferenceCounted<Search>, NonCopyable {
		explicit Search(CrustaceanTreeSearch* raw) : raw(raw) {}
		~Search() { crustacean_tree_search_close(raw); }
		CrustaceanTreeSearch* raw;
	};

	CrustaceanTreePosition position() const { return crustacean_tree_search_position(search->raw); }

	Future<Void> step(int32_t isBackward) {
		return run<Void>(
		    [&](auto completion) { return crustacean_tree_search_step(search->raw, isBackward, completion); });
	}

	template <class T, class Start>
	Future<T> run(Start start) {
		cache.arena = Arena();
		return CrustaceanActor<T>::run(start);
	}

	Reference<Search> search;
	Cache cache;
};
