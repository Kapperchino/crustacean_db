#pragma once
#include "CrustaceanFlow.h"
#include "fdbclient/NativeAPI.actor.h"

struct CrustaceanLedger;

struct CrustaceanReadSelector {
	CrustaceanKey key;
	int32_t after, offset;
};

struct CrustaceanReadQuery {
	CrustaceanReadSelector begin, end;
	int32_t rows, leastRows, bytes, reverse;
};

struct CrustaceanReadRow {
	CrustaceanKey key, value;
};

struct CrustaceanReadRows {
	const CrustaceanReadRow* first;
	size_t count;
};

struct CrustaceanReadResult {
	CrustaceanReadRows rows;
	CrustaceanKey through;
	int32_t goesThrough, more, toBegin, toEnd;
};

struct CrustaceanOwnReading {
	CrustaceanLedger* ledger;
	Transaction* transaction;
	CrustaceanKey last;
	size_t ordinaryKey, systemKey;
	int32_t mostBytes, merges, serializable, unguarded;
	CrustaceanOperation* interruption;
	int64_t* size;
};

template <class Item>
struct CrustaceanReadCollector {
	void* collected;
	void (*collect)(void* collected, Item item);
};

struct CrustaceanWriteChange {
	int32_t operation, absent;
	CrustaceanKey operand;
};
struct CrustaceanWriteSegment {
	CrustaceanKey begin, end;
	int32_t kind, settled, conflicting, unreadable;
	CrustaceanItems<CrustaceanWriteChange> changes;
};
struct CrustaceanLook {
	int32_t unreadable, kind;
	CrustaceanKey value;
};

extern "C" {
CrustaceanOutcome crustacean_own_ledger_segments(CrustaceanLedger*,
                                                 CrustaceanKey begin,
                                                 CrustaceanCollector<CrustaceanWriteSegment>);
CrustaceanOutcome crustacean_own_ledger_look(CrustaceanLedger*, CrustaceanKey, CrustaceanCollector<CrustaceanLook>);
CrustaceanLedger* crustacean_own_ledger_open();
void crustacean_own_ledger_close(CrustaceanLedger*);
int32_t crustacean_own_ledger_unused(CrustaceanLedger*);
size_t crustacean_own_ledger_take_read_size(CrustaceanLedger*);
CrustaceanOutcome crustacean_own_ledger_mutate(CrustaceanLedger*, uint8_t type, CrustaceanReadRow, int32_t conflicting);
CrustaceanOutcome crustacean_own_ledger_clear(CrustaceanLedger*, CrustaceanSpan, int32_t conflicting);
CrustaceanOutcome crustacean_own_ledger_obscure(CrustaceanLedger*, CrustaceanSpan);
CrustaceanOutcome crustacean_own_ledger_claim(CrustaceanLedger*, CrustaceanSpan);
CrustaceanOutcome crustacean_own_ledger_note_read(CrustaceanLedger*, CrustaceanSpan);
CrustaceanOutcome crustacean_own_ledger_note_mapped_key(CrustaceanLedger*, CrustaceanKey);
CrustaceanOutcome crustacean_own_ledger_note_mapped_range(CrustaceanLedger*,
                                                      const CrustaceanReadQuery*,
                                                      const CrustaceanReadResult*,
                                                      CrustaceanKey last);
void crustacean_own_ledger_read_ranges(CrustaceanLedger*, CrustaceanReadCollector<CrustaceanSpan>);
void crustacean_own_ledger_read_stretches(CrustaceanLedger*, CrustaceanSpan, CrustaceanReadCollector<CrustaceanReadRow>);
CrustaceanOutcome crustacean_own_ledger_claimed(CrustaceanLedger*, CrustaceanSpan, CrustaceanReadCollector<CrustaceanSpan>);
CrustaceanOutcome crustacean_own_ledger_claims(CrustaceanLedger*, CrustaceanSpan, CrustaceanReadCollector<CrustaceanSpan>);
CrustaceanOutcome crustacean_own_ledger_replay(CrustaceanLedger*, CrustaceanSpan, Transaction*);
uint64_t crustacean_own_ledger_get(const CrustaceanOwnReading*, CrustaceanKey, CrustaceanCompletion);
uint64_t crustacean_own_ledger_find(const CrustaceanOwnReading*, const CrustaceanReadSelector*, CrustaceanCompletion);
uint64_t crustacean_own_ledger_scan(const CrustaceanOwnReading*, const CrustaceanReadQuery*, CrustaceanCompletion);
}

static inline CrustaceanSpan toCrustacean(const KeyRangeRef& range) {
	return { toCrustacean(range.begin), toCrustacean(range.end) };
}
inline KeyRangeRef toRange(const CrustaceanSpan& span) {
	return KeyRangeRef(toRef(span.begin), toRef(span.end));
}
inline CrustaceanReadSelector toCrustacean(const KeySelectorRef& selector) {
	return { toCrustacean(selector.getKey()), selector.orEqual, selector.offset };
}
inline CrustaceanReadQuery toCrustacean(const KeySelectorRef& begin,
                                        const KeySelectorRef& end,
                                        const GetRangeLimits& limits,
                                        bool reverse) {
	return { toCrustacean(begin), toCrustacean(end), limits.rows, limits.minRows, limits.bytes, reverse };
}

struct CrustaceanOwnValue {
	static Optional<Value> decode(uint64_t value) {
		return value ? Optional<Value>(Value(toRef(*reinterpret_cast<const CrustaceanKey*>(value)))) : Optional<Value>();
	}
};

struct CrustaceanOwnRows {
	static RangeResult decode(uint64_t value) {
		auto& found = *reinterpret_cast<const CrustaceanReadResult*>(value);
		RangeResult result;
		result.reserve(result.arena(), found.rows.count);
		for (size_t i = 0; i < found.rows.count; ++i) {
			auto& row = found.rows.first[i];
			result.push_back_deep(result.arena(), KeyValueRef(toRef(row.key), toRef(row.value)));
		}
		result.more = found.more;
		result.readToBegin = found.toBegin;
		result.readThroughEnd = found.toEnd;
		return result;
	}
};

class CrustaceanOwnWrites {
public:
	CrustaceanOwnWrites() : ledger(crustacean_own_ledger_open()) {}
	CrustaceanOwnWrites(const CrustaceanOwnWrites&) = delete;
	~CrustaceanOwnWrites() { crustacean_own_ledger_close(ledger); }

	bool unused() const { return crustacean_own_ledger_unused(ledger); }
	int64_t takeReadSize() { return crustacean_own_ledger_take_read_size(ledger); }

	void mutate(KeyRef key, MutationRef::Type type, ValueRef value, bool conflicting) {
		demand(crustacean_own_ledger_mutate(ledger, type, { toCrustacean(key), toCrustacean(value) }, conflicting));
	}
	void clear(KeyRangeRef range, bool conflicting) {
		demand(crustacean_own_ledger_clear(ledger, toCrustacean(range), conflicting));
	}
	void obscure(KeyRangeRef range) { demand(crustacean_own_ledger_obscure(ledger, toCrustacean(range))); }
	void claim(KeyRangeRef range) { demand(crustacean_own_ledger_claim(ledger, toCrustacean(range))); }
	void noteRead(KeyRangeRef range) { demand(crustacean_own_ledger_note_read(ledger, toCrustacean(range))); }
	CrustaceanOutcome noteMapped(KeyRef key) { return crustacean_own_ledger_note_mapped_key(ledger, toCrustacean(key)); }

	template <class Result>
	CrustaceanOutcome noteMapped(const KeySelectorRef& begin,
	                             const KeySelectorRef& end,
	                             bool reverse,
	                             const Result& result,
	                             KeyRef last) {
		auto query = toCrustacean(begin, end, GetRangeLimits(), reverse);
		std::vector<CrustaceanReadRow> rows;
		if (result.size()) {
			rows.push_back({ toCrustacean(result[0].key), toCrustacean(StringRef()) });
			rows.push_back({ toCrustacean(result.end()[-1].key), toCrustacean(StringRef()) });
		}
		CrustaceanReadResult found{ { rows.data(), rows.size() }, {},          0,
			                        result.more,                  result.readToBegin, result.readThroughEnd };
		return crustacean_own_ledger_note_mapped_range(ledger, &query, &found, toCrustacean(last));
	}

	template <class Segment>
	std::vector<Segment> segments(KeyRef begin) {
		std::vector<Segment> segments;
		demand(crustacean_own_ledger_segments(
		    ledger, toCrustacean(begin), { &segments, [](void* segments, CrustaceanWriteSegment segment) {
			                                  static_cast<std::vector<Segment>*>(segments)->emplace_back(segment);
		                                  } }));
		return segments;
	}
	template <class Look>
	Look look(KeyRef key) {
		Look look;
		demand(crustacean_own_ledger_look(ledger, toCrustacean(key), { &look, [](void* look, CrustaceanLook found) {
			                                                              *static_cast<Look*>(look) = Look(found);
		                                                              } }));
		return look;
	}

	std::vector<KeyRange> readRanges() {
		std::vector<KeyRange> ranges;
		crustacean_own_ledger_read_ranges(ledger, { &ranges, addRange });
		return ranges;
	}
	std::vector<KeyRange> claimed(KeyRangeRef within) {
		std::vector<KeyRange> ranges;
		demand(crustacean_own_ledger_claimed(ledger, toCrustacean(within), { &ranges, addRange }));
		return ranges;
	}
	std::vector<KeyRange> claims(KeyRangeRef within) {
		std::vector<KeyRange> ranges;
		demand(crustacean_own_ledger_claims(ledger, toCrustacean(within), { &ranges, addRange }));
		return ranges;
	}
	std::vector<KeyValue> readStretches(KeyRangeRef within) {
		std::vector<KeyValue> rows;
		crustacean_own_ledger_read_stretches(ledger, toCrustacean(within), { &rows, addRow });
		return rows;
	}
	void replay(KeyRangeRef within, Transaction& transaction) {
		demand(crustacean_own_ledger_replay(ledger, toCrustacean(within), &transaction));
	}

	CrustaceanOwnReading reading(Transaction& transaction,
	                             KeyRef last,
	                             bool merges,
	                             bool serializable,
	                             bool unguarded,
	                             const Future<Void>& interruption,
	                             int64_t& size) {
		return { ledger,
			     &transaction,
			     toCrustacean(last),
			     size_t(getMaxReadKeySize(""_sr)),
			     size_t(getMaxReadKeySize(systemKeys.begin)),
			     int32_t(CLIENT_KNOBS->REPLY_BYTE_LIMIT),
			     merges,
			     serializable,
			     unguarded,
			     toOperation(interruption),
			     &size };
	}

private:
	static void addRange(void* ranges, CrustaceanSpan span) {
		static_cast<std::vector<KeyRange>*>(ranges)->push_back(toRange(span));
	}
	static void addRow(void* rows, CrustaceanReadRow row) {
		static_cast<std::vector<KeyValue>*>(rows)->push_back(KeyValueRef(toRef(row.key), toRef(row.value)));
	}

	CrustaceanLedger* const ledger;
};

inline Future<Optional<Value>> crustaceanRead(const CrustaceanOwnReading& reading, const Key& key) {
	return CrustaceanActor<Optional<Value>, CrustaceanOwnValue>::run([&](CrustaceanCompletion completion) {
		return crustacean_own_ledger_get(&reading, toCrustacean(key), completion);
	});
}
inline Future<Key> crustaceanRead(const CrustaceanOwnReading& reading, const KeySelector& selector) {
	return CrustaceanActor<Key>::run([&](CrustaceanCompletion completion) {
		auto sought = toCrustacean(selector);
		return crustacean_own_ledger_find(&reading, &sought, completion);
	});
}
inline Future<RangeResult> crustaceanRead(const CrustaceanOwnReading& reading, const CrustaceanReadQuery& query) {
	return CrustaceanActor<RangeResult, CrustaceanOwnRows>::run([&](CrustaceanCompletion completion) {
		return crustacean_own_ledger_scan(&reading, &query, completion);
	});
}
