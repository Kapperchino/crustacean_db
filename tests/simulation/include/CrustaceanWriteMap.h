#pragma once
#include "CrustaceanReadYourWrites.h"
#include "fdbclient/RYWIterator.h"

struct CrustaceanWriteStretch {
	Key begin, end;
	Standalone<VectorRef<ValueRef>> operands;
	OperationStack changes;
	int32_t kind = 0;
	bool settled = false, conflicting = false, unreadable = false;

	CrustaceanWriteStretch() = default;
	explicit CrustaceanWriteStretch(const CrustaceanWriteSegment& segment)
	  : begin(toRef(segment.begin)), end(toRef(segment.end)), kind(segment.kind), settled(segment.settled),
	    conflicting(segment.conflicting), unreadable(segment.unreadable) {
		for (size_t i = 0; i < segment.changes.count; i++) {
			const auto& change = segment.changes.first[i];
			operands.push_back_deep(operands.arena(), toRef(change.operand));
			const RYWMutation mutation(change.absent ? Optional<ValueRef>() : Optional<ValueRef>(operands.back()),
			                           MutationRef::Type(change.operation));
			if (i) {
				changes.push(mutation);
			} else {
				changes = OperationStack(mutation);
			}
		}
	}
};

class CrustaceanWriteMap {
public:
	explicit CrustaceanWriteMap(Arena*) {}

	bool empty() { return own.unused(); }
	void mutate(KeyRef key, MutationRef::Type type, ValueRef value, bool addConflict) {
		own.mutate(key, type, value, addConflict);
	}
	void clear(KeyRangeRef keys, bool addConflict) { own.clear(keys, addConflict); }
	void addUnmodifiedAndUnreadableRange(KeyRangeRef keys) { own.obscure(keys); }
	void addConflictRange(KeyRangeRef keys) { own.claim(keys); }

	static void coalesceOver(OperationStack& stack, RYWMutation entry, Arena& arena) {
		WriteMap::coalesceOver(stack, entry, arena);
	}

	struct iterator {
		explicit iterator(CrustaceanWriteMap* map) : own(&map->own) {}

		void skip(KeyRef key) {
			stretches = own->segments<CrustaceanWriteStretch>(key);
			at = 0;
		}
		iterator& operator++() {
			++at;
			return *this;
		}
		bool is_unmodified_range() const { return stretch().kind == 0; }
		bool is_cleared_range() const { return stretch().kind == 1; }
		bool is_operation() const { return stretch().kind == 2; }
		bool is_conflict_range() const { return stretch().conflicting; }
		bool is_unreadable() const { return stretch().unreadable; }
		bool is_independent() const {
			ASSERT(is_operation());
			return stretch().settled;
		}
		ExtStringRef beginKey() const { return at < stretches.size() ? stretch().begin : allKeys.end; }
		ExtStringRef endKey() const { return stretch().end; }
		OperationStack const& op() const {
			ASSERT(is_operation());
			return stretch().changes;
		}

	private:
		const CrustaceanWriteStretch& stretch() const { return stretches.at(at); }

		CrustaceanOwnWrites* own;
		std::vector<CrustaceanWriteStretch> stretches;
		size_t at = 0;
	};

private:
	friend class CrustaceanMergedIterator;
	CrustaceanOwnWrites own;
};

class CrustaceanMergedIterator {
public:
	CrustaceanMergedIterator(SnapshotCache*, CrustaceanWriteMap* writes) : own(&writes->own) {}

	void bypassUnreadableProtection() {}
	void skip(KeyRef key) {
		at = key;
		found = own->look<Found>(key);
	}
	bool is_unreadable() const { return found.unreadable; }
	bool is_kv() const { return found.kind == 2; }
	const KeyValueRef* kv(Arena&) {
		row = KeyValueRef(at, found.value);
		return &row;
	}

private:
	struct Found {
		int32_t unreadable = 0, kind = 0;
		Value value;

		Found() = default;
		explicit Found(const CrustaceanLook& look)
		  : unreadable(look.unreadable), kind(look.kind), value(toRef(look.value)) {}
	};

	CrustaceanOwnWrites* own;
	Key at;
	Found found;
	KeyValueRef row;
};
