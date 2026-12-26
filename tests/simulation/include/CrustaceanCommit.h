#pragma once
#include "CrustaceanBytes.h"
#include "fdbclient/CommitProxyInterface.h"

static_assert(sizeof(KeyRangeRef) == 24);
static_assert(sizeof(MutationRef) == 44);

struct CrustaceanPlaced {
	CrustaceanKey first, second;
};
struct CrustaceanExpected {
	CrustaceanKey begin, end, value;
	int32_t cleared;
};

struct CrustaceanCommitLoad {
	uint64_t mutations, writeConflicts, bytes, mutationBytes, limit;
	int32_t countsEverything, isReadOnly;
};

enum class CrustaceanDeparture : int32_t { Leaving, Empty, Forbidden, TooLarge };

extern "C" {
CrustaceanDeparture crustacean_commit_departure(CrustaceanCommitLoad load);
CrustaceanKey crustacean_commit_overlap(CrustaceanItems<KeyRangeRef> writes, CrustaceanItems<KeyRangeRef> reads);
void crustacean_commit_place_mutations(CrustaceanKey prefix,
                                       CrustaceanItems<MutationRef>,
                                       CrustaceanCollector<CrustaceanPlaced>);
void crustacean_commit_place_conflicts(CrustaceanKey prefix,
                                       CrustaceanItems<KeyRangeRef>,
                                       CrustaceanCollector<CrustaceanPlaced>);
void crustacean_commit_reported(CrustaceanKey prefix, CrustaceanKey key, CrustaceanCollector<CrustaceanKey>);
void crustacean_commit_expected(CrustaceanItems<MutationRef>, CrustaceanCollector<CrustaceanExpected>);
}

struct CrustaceanExpectedContent {
	KeyRange range;
	bool cleared;
	ValueRef setValue;
};

Optional<KeyRef> crustaceanOverlap(const VectorRef<KeyRangeRef>& writes, const VectorRef<KeyRangeRef>& reads);
void crustaceanApplyTenantPrefix(CommitTransactionRequest&, const KeyRef& prefix);
Key crustaceanReportedConflict(const KeyRef& key, const KeyRef& prefix);
std::vector<CrustaceanExpectedContent> crustaceanExpectedContents(const VectorRef<MutationRef>&);
