#pragma once
#include "CrustaceanBytes.h"

extern "C" {
struct CrustaceanSpans {
	const CrustaceanSpan* first;
	size_t count;
};
struct CrustaceanTransaction {
	int64_t readVersion;
	CrustaceanSpans reads, writes;
};
struct CrustaceanBatch {
	const CrustaceanTransaction* first;
	size_t count;
};
struct CrustaceanObserver {
	void* context;
	void (*committed)(void*, size_t);
	void (*tooOld)(void*, size_t);
	void (*conflicted)(void*, size_t, size_t);
};
void* crustacean_conflicts_create();
void crustacean_conflicts_destroy(void*);
size_t crustacean_conflicts_count(const void*);
void crustacean_conflicts_resolve(void*, int64_t version, int64_t horizon, CrustaceanBatch, CrustaceanObserver);
}

struct CrustaceanHistory : NonCopyable {
	CrustaceanHistory() : handle(crustacean_conflicts_create()) {}
	~CrustaceanHistory() { crustacean_conflicts_destroy(handle); }
	int count() const { return crustacean_conflicts_count(handle); }

	void* const handle;
};

struct ConflictSet {
	CrustaceanHistory versionHistory;
};

ConflictSet* newConflictSet() {
	return new ConflictSet;
}
void destroyConflictSet(ConflictSet* cs) {
	delete cs;
}

ConflictBatch::ConflictBatch(ConflictSet* cs,
                             std::map<int, VectorRef<int>>* conflictingKeyRangeMap,
                             Arena* resolveBatchReplyArena)
  : cs(cs), transactionCount(0), conflictingKeyRangeMap(conflictingKeyRangeMap),
    resolveBatchReplyArena(resolveBatchReplyArena) {}

ConflictBatch::~ConflictBatch() {}

struct TransactionInfo {
	Version readVersion;
	VectorRef<CrustaceanSpan> reads, writes;
	bool tooOld;
	bool reportConflictingKeys;
};

bool ConflictBatch::ignoreTooOld() const {
	return bugs && deterministicRandom()->random01() < bugs->ignoreTooOldProbability;
}
bool ConflictBatch::ignoreReadSet() const {
	return bugs && deterministicRandom()->random01() < bugs->ignoreReadSetProbability;
}
bool ConflictBatch::ignoreWriteSet() const {
	return bugs && deterministicRandom()->random01() < bugs->ignoreWriteSetProbability;
}

static VectorRef<CrustaceanSpan> crustaceanSpans(Arena& arena, const VectorRef<KeyRangeRef>& ranges) {
	VectorRef<CrustaceanSpan> spans;
	spans.reserve(arena, ranges.size());
	for (const KeyRangeRef& range : ranges) {
		spans.push_back(arena,
		                CrustaceanSpan{ toCrustacean(range.begin), toCrustacean(range.end) });
	}
	return spans;
}

void ConflictBatch::addTransaction(const CommitTransactionRef& tr, Version newOldestVersion) {
	const int t = transactionCount++;
	Arena& arena = transactionInfo.arena();
	TransactionInfo* info = new (arena) TransactionInfo;
	info->readVersion = tr.read_snapshot;
	info->reportConflictingKeys = tr.report_conflicting_keys;
	info->tooOld = tr.read_snapshot < newOldestVersion && tr.read_conflict_ranges.size();
	if (info->tooOld && ignoreTooOld()) {
		bugs->hit();
		info->tooOld = false;
		info->readVersion = newOldestVersion;
	}
	if (info->tooOld || !ignoreReadSet()) {
		info->reads = crustaceanSpans(arena, tr.read_conflict_ranges);
	} else {
		bugs->hit();
	}
	if (info->tooOld || !ignoreWriteSet()) {
		info->writes = crustaceanSpans(arena, tr.write_conflict_ranges);
	} else {
		bugs->hit();
	}
	if (!info->tooOld && info->reportConflictingKeys && info->reads.size()) {
		(*conflictingKeyRangeMap)[t];
	}
	transactionInfo.push_back(arena, info);
}

void ConflictBatch::GetTooOldTransactions(std::vector<int>& tooOldTransactions) {
	for (int i = 0; i < transactionInfo.size(); i++) {
		if (transactionInfo[i]->tooOld) {
			tooOldTransactions.push_back(i);
		}
	}
}

void ConflictBatch::detectConflicts(Version now,
                                    Version newOldestVersion,
                                    std::vector<int>& nonConflicting,
                                    std::vector<int>* tooOldTransactions) {
	struct Outcome {
		std::vector<int>& nonConflicting;
		std::vector<int>* tooOld;
		std::function<void(int, int)> conflicted;
	};
	Outcome outcome{ nonConflicting, tooOldTransactions, [this](int transaction, int read) {
		                if (transactionInfo[transaction]->reportConflictingKeys) {
			                (*conflictingKeyRangeMap)[transaction].push_back(*resolveBatchReplyArena, read);
		                }
	                } };
	std::vector<CrustaceanTransaction> transactions;
	transactions.reserve(transactionInfo.size());
	for (const TransactionInfo* info : transactionInfo) {
		transactions.push_back({ info->readVersion,
		                         { info->reads.begin(), size_t(info->reads.size()) },
		                         { info->writes.begin(), size_t(info->writes.size()) } });
	}
	CrustaceanObserver observer{
		&outcome,
		[](void* context, size_t transaction) {
			static_cast<Outcome*>(context)->nonConflicting.push_back(transaction);
		},
		[](void* context, size_t transaction) {
			Outcome* outcome = static_cast<Outcome*>(context);
			if (outcome->tooOld) {
				outcome->tooOld->push_back(transaction);
			}
		},
		[](void* context, size_t transaction, size_t read) {
			static_cast<Outcome*>(context)->conflicted(transaction, read);
		},
	};
	crustacean_conflicts_resolve(
	    cs->versionHistory.handle, now, newOldestVersion, { transactions.data(), transactions.size() }, observer);
}
