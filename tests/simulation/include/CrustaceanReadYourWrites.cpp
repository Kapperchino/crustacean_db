#include "CrustaceanReadYourWrites.h"
#include "CrustaceanDatabase.h"

struct CrustaceanReadStep {
	uint32_t operation;
	int32_t clears, claims;
	CrustaceanKey first, second;
};

static KeySelector toSelector(const CrustaceanReadSelector& selector) {
	return KeySelector(KeySelectorRef(toRef(selector.key), selector.after, selector.offset));
}

static void apply(Transaction& transaction, const CrustaceanReadStep& step) {
	const StringRef first = toRef(step.first), second = toRef(step.second);
	if (step.claims) {
		transaction.addWriteConflictRange(KeyRangeRef(first, second));
	} else if (step.clears && step.second.first) {
		transaction.clear(KeyRangeRef(first, second), AddConflictRange::False);
	} else if (step.clears) {
		transaction.clear(first, AddConflictRange::False);
	} else if (step.operation == MutationRef::SetValue) {
		transaction.set(first, second, AddConflictRange::False);
	} else {
		transaction.atomicOp(first, second, MutationRef::Type(step.operation), AddConflictRange::False);
	}
}

extern "C" {
CrustaceanOperation* crustacean_own_writes_get(Transaction* transaction, CrustaceanKey key) {
	return awaited(guarded([&]() -> Future<Optional<Value>> { return transaction->get(toRef(key), Snapshot::True); }));
}
CrustaceanOperation* crustacean_own_writes_scan(Transaction* transaction, const CrustaceanReadQuery* query) {
	GetRangeLimits limits(query->rows, query->bytes);
	limits.minRows = query->leastRows;
	return new CrustaceanAwaited<RangeResult>(guarded([&]() -> Future<RangeResult> {
		return transaction->getRange(
		    toSelector(query->begin), toSelector(query->end), limits, Snapshot::True, Reverse{ query->reverse != 0 });
	}));
}
void crustacean_own_writes_page(const RangeResult* page,
                                void* visit,
                                void (*take)(void* visit, const CrustaceanReadResult*)) {
	std::vector<CrustaceanReadRow> rows;
	rows.reserve(page->size());
	for (const auto& row : *page) {
		rows.push_back({ toCrustacean(row.key), toCrustacean(row.value) });
	}
	const StringRef through = page->readThrough.orDefault(StringRef());
	const CrustaceanReadResult result{ { rows.data(), rows.size() }, toCrustacean(through),
		                               page->readThrough.present(),  page->more,
		                               page->readToBegin,            page->readThroughEnd };
	take(visit, &result);
}
void crustacean_own_writes_page_drop(RangeResult* page) {
	delete page;
}
CrustaceanOutcome crustacean_own_writes_apply(Transaction* transaction, const CrustaceanReadStep* step) {
	return attempted([&] { apply(*transaction, *step); });
}
}
