#include "CrustaceanMoveTransaction.h"
#include "CrustaceanShards.h"
#include "CrustaceanSpans.h"
#include "fdbclient/DatabaseContext.h"
#include "flow/actorcompiler.h"

struct CrustaceanMoveSelector {
	CrustaceanKey key;
	int32_t after;
	int32_t offset;
};
struct CrustaceanMoveSelection {
	CrustaceanMoveSelector begin, end;
	int32_t rows;
	int32_t bytes;
	int32_t leastRows;
	int32_t snapshot;
	int32_t backward;
};

namespace {

Transaction& nativeOf(Transaction& transaction) {
	return transaction;
}
Transaction& nativeOf(ReadYourWritesTransaction& transaction) {
	return transaction.getTransaction();
}
Future<Void> watchKey(Transaction& transaction, const Key& key) {
	return transaction.watch(makeReference<Watch>(key));
}
Future<Void> watchKey(ReadYourWritesTransaction& transaction, const Key& key) {
	return transaction.watch(key);
}
Future<RangeResult> keptRows(Future<RangeResult> stored) {
	return holdWhile(stored, map(safeThreadFutureToFuture(stored), [](const RangeResult& rows) {
		                 return RangeResult(static_cast<const RangeResultRef&>(rows));
	                 }));
}

template <class Owner>
class MoveBegun final : public CrustaceanMoveTransaction {
public:
	explicit MoveBegun(Owner transaction) : transaction(std::move(transaction)) {}

	CrustaceanMoveTransaction* direct() override { return new MoveBegun<Transaction*>(native()); }
	Transaction* native() override { return &nativeOf(*transaction); }
	void setOption(FDBTransactionOptions::Option option) override { transaction->setOption(option); }
	void setPriority(TaskPriority priority) override { native()->trState->taskID = priority; }
	Future<Optional<Value>> get(const Key& key) override { return transaction->get(key); }
	Future<RangeResult> getRange(const KeySelector& begin,
	                             const KeySelector& end,
	                             GetRangeLimits limits,
	                             Snapshot snapshot,
	                             Reverse reverse) override {
		return transaction->getRange(begin, end, limits, snapshot, reverse);
	}
	Future<RangeResult> properties(const KeySelector& begin,
	                               const KeySelector& end,
	                               GetRangeLimits limits,
	                               Snapshot snapshot,
	                               Reverse reverse) override {
		return keptRows(getRange(begin, end, limits, snapshot, reverse));
	}
	Future<Version> getReadVersion() override { return transaction->getReadVersion(); }
	void set(KeyRef key, ValueRef value) override { transaction->set(key, value); }
	void clear(KeyRangeRef range) override { transaction->clear(range); }
	void addReadConflictRange(KeyRangeRef range) override { transaction->addReadConflictRange(range); }
	void addWriteConflictRange(KeyRangeRef range) override { transaction->addWriteConflictRange(range); }
	void makeSelfConflicting() override { transaction->makeSelfConflicting(); }
	Future<Void> commit() override { return transaction->commit(); }
	Version getCommittedVersion() override { return transaction->getCommittedVersion(); }
	Future<Void> onError(const Error& error) override { return transaction->onError(error); }
	void reset() override { transaction->reset(); }
	Future<Void> watch(const Key& key) override { return watchKey(*transaction, key); }

private:
	Owner transaction;
};

KeySelector toSelector(const CrustaceanMoveSelector& selector) {
	return KeySelector(KeySelectorRef(toRef(selector.key), selector.after, selector.offset));
}
GetRangeLimits toLimits(const CrustaceanMoveSelection& selection) {
	GetRangeLimits limits(selection.rows ? selection.rows : CLIENT_KNOBS->TOO_MANY, selection.bytes);
	limits.minRows = selection.leastRows;
	return limits;
}

} // namespace

CrustaceanMoveTransaction* toCrustacean(Transaction* transaction) {
	return new MoveBegun<Transaction*>(transaction);
}
CrustaceanMoveTransaction* toCrustacean(const Reference<ReadYourWritesTransaction>& transaction) {
	return new MoveBegun<Reference<ReadYourWritesTransaction>>(transaction);
}

extern "C" {

CrustaceanMoveTransaction* crustacean_move_transaction_begin(DatabaseContext* context, int32_t readsItsWrites) {
	Database database(Reference<DatabaseContext>::addRef(context));
	return readsItsWrites ? toCrustacean(makeReference<ReadYourWritesTransaction>(database))
	                      : new MoveBegun<std::unique_ptr<Transaction>>(std::make_unique<Transaction>(database));
}
CrustaceanMoveTransaction* crustacean_move_transaction_direct(CrustaceanMoveTransaction* transaction) {
	return transaction->direct();
}
void crustacean_blank_spend(int32_t server) {
	server ? void(StorageServerInterface()) : void(Transaction());
}
void crustacean_move_transaction_end(CrustaceanMoveTransaction* transaction) {
	delete transaction;
}
void crustacean_move_transaction_end_span(CrustaceanMoveTransaction* transaction) {
	crustaceanEndSpan(*transaction->native());
}
void crustacean_move_transaction_claim(CrustaceanMoveTransaction* transaction, int32_t privilege) {
	transaction->setOption(FDBTransactionOptions::Option(privilege));
}
void crustacean_move_transaction_hurry(CrustaceanMoveTransaction* transaction, int32_t priority) {
	transaction->setPriority(TaskPriority(priority));
}
void crustacean_move_transaction_trace(CrustaceanMoveTransaction* transaction, CrustaceanId id) {
	transaction->native()->debugTransaction(UID(id.part[0], id.part[1]));
}
CrustaceanOperation* crustacean_move_transaction_get(CrustaceanMoveTransaction* transaction, CrustaceanKey key) {
	return toOperation(guarded([&] { return transaction->get(Key(toRef(key))); }));
}
CrustaceanOperation* crustacean_move_transaction_select(CrustaceanMoveTransaction* transaction,
                                                        const CrustaceanMoveSelection* selection) {
	return toOperation(guarded([&] {
		return transaction->getRange(toSelector(selection->begin),
		                             toSelector(selection->end),
		                             toLimits(*selection),
		                             Snapshot(selection->snapshot != 0),
		                             Reverse(selection->backward != 0));
	}));
}
CrustaceanOperation* crustacean_move_transaction_properties(CrustaceanMoveTransaction* transaction,
                                                            const CrustaceanMoveSelection* selection) {
	return toOperation(guarded([&] {
		return transaction->properties(toSelector(selection->begin),
		                               toSelector(selection->end),
		                               toLimits(*selection),
		                               Snapshot(selection->snapshot != 0),
		                               Reverse(selection->backward != 0));
	}));
}
CrustaceanOperation* crustacean_move_transaction_read_version(CrustaceanMoveTransaction* transaction) {
	return toOperation(guarded([&] { return transaction->getReadVersion(); }));
}
void crustacean_move_transaction_set(CrustaceanMoveTransaction* transaction, CrustaceanKey key, CrustaceanKey value) {
	transaction->set(toRef(key), toRef(value));
}
void crustacean_move_transaction_clear(CrustaceanMoveTransaction* transaction, CrustaceanSpan span) {
	transaction->clear(toRange(span));
}
void crustacean_move_transaction_guard_reads(CrustaceanMoveTransaction* transaction, CrustaceanSpan span) {
	transaction->addReadConflictRange(toRange(span));
}
void crustacean_move_transaction_guard_writes(CrustaceanMoveTransaction* transaction, CrustaceanSpan span) {
	transaction->addWriteConflictRange(toRange(span));
}
void crustacean_move_transaction_conflict(CrustaceanMoveTransaction* transaction) {
	transaction->makeSelfConflicting();
}
CrustaceanOperation* crustacean_move_transaction_commit(CrustaceanMoveTransaction* transaction) {
	return toOperation(guarded([&] { return transaction->commit(); }));
}
int64_t crustacean_move_transaction_committed(CrustaceanMoveTransaction* transaction) {
	return transaction->getCommittedVersion();
}
CrustaceanOperation* crustacean_move_transaction_recover(CrustaceanMoveTransaction* transaction,
                                                         CrustaceanOutcome outcome) {
	return toOperation(guarded([&] { return transaction->onError(toError(outcome)); }));
}
void crustacean_move_transaction_reset(CrustaceanMoveTransaction* transaction) {
	transaction->reset();
}
CrustaceanOperation* crustacean_move_transaction_watch(CrustaceanMoveTransaction* transaction, CrustaceanKey key) {
	return toOperation(guarded([&] { return transaction->watch(Key(toRef(key))); }));
}
}
