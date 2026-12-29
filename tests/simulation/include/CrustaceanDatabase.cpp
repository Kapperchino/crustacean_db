#include "CrustaceanDatabase.h"
#include "CrustaceanSpans.h"
#include "fdbclient/DatabaseContext.h"
#include "fdbclient/ReadYourWrites.h"
#include "flow/ThreadHelper.actor.h"
#include <memory>
#include "flow/actorcompiler.h"

template <class T>
class CrustaceanDeferredRead {
public:
	virtual ~CrustaceanDeferredRead() {}
	virtual Future<T> claim() = 0;
};
using CrustaceanDeferred = CrustaceanDeferredRead<Optional<Value>>;
using CrustaceanDeferredRows = CrustaceanDeferredRead<RangeResult>;

class CrustaceanBackupTransaction {
public:
	virtual ~CrustaceanBackupTransaction() {}
	virtual ReadYourWritesTransaction* readYourWrites() = 0;
	virtual Transaction& native() = 0;
	virtual ITransaction* threaded() { return nullptr; }
	virtual void setOption(FDBTransactionOptions::Option, Optional<StringRef> value = Optional<StringRef>()) = 0;
	virtual void debugTransaction(UID) = 0;
	virtual Future<Optional<Value>> get(const Key&) = 0;
	virtual Future<Optional<Value>> glance(const Key&) = 0;
	virtual Future<Optional<Value>> property(const Key&) = 0;
	virtual Future<RangeResult> properties(const KeyRange&, int limit) = 0;
	virtual Future<RangeResult> properties(const KeySelector& begin,
	                                       const KeySelector& end,
	                                       GetRangeLimits,
	                                       Snapshot,
	                                       Reverse) = 0;
	virtual CrustaceanDeferred* defer(const Key&) = 0;
	virtual CrustaceanDeferredRows* defer(const KeyRange&, int limit) = 0;
	virtual Future<RangeResult> getRange(const KeyRange&, int limit) = 0;
	virtual Future<RangeResult> getRange(const KeySelector& begin,
	                                     const KeySelector& end,
	                                     GetRangeLimits,
	                                     Snapshot,
	                                     Reverse) = 0;
	virtual Future<Key> getKey(const KeySelector&, Snapshot) = 0;
	virtual Future<Version> getReadVersion() = 0;
	virtual Future<int64_t> estimatedBytes(const KeyRange& range) = 0;
	virtual Future<Void> watch(const Key&) = 0;
	virtual void set(KeyRef, ValueRef) = 0;
	virtual void add(KeyRef, ValueRef) = 0;
	virtual void stamp(KeyRef, ValueRef) = 0;
	virtual void append(KeyRef, ValueRef) = 0;
	virtual void clear(KeyRangeRef) = 0;
	virtual void erase(KeyRef) = 0;
	virtual void addReadConflictRange(KeyRangeRef) = 0;
	virtual void addWriteConflictRange(KeyRangeRef) = 0;
	virtual Future<Void> commit() = 0;
	virtual Future<Void> commitWith(bool deceptive) = 0;
	virtual Version getCommittedVersion() = 0;
	virtual Future<Void> onError(const Error&) = 0;
	virtual void reset() = 0;
	virtual void renew() = 0;
	virtual void widen() = 0;
};


namespace {

Future<Void> watchKey(Transaction& transaction, const Key& key) {
	return transaction.watch(makeReference<Watch>(key));
}
Future<Void> watchKey(ReadYourWritesTransaction& transaction, const Key& key) {
	return transaction.watch(key);
}

void renewed(Transaction& transaction) {
	transaction.fullReset();
}
void renewed(ReadYourWritesTransaction& transaction) {
	transaction.reset();
}

Transaction& nativeOf(Transaction& transaction) {
	return transaction;
}
Transaction& nativeOf(ReadYourWritesTransaction& transaction) {
	return transaction.getTransaction();
}
void widened(Transaction& transaction) {
	transaction.trState->options.sizeLimit = 2 * CLIENT_KNOBS->TRANSACTION_SIZE_LIMIT;
}

ReadYourWritesTransaction* readYourWritesOf(Transaction&) {
	return nullptr;
}
ReadYourWritesTransaction* readYourWritesOf(ReadYourWritesTransaction& transaction) {
	return &transaction;
}

Optional<Value> copied(const Optional<Value>& value) {
	return value.present() ? Optional<Value>(Value(value.get().contents())) : Optional<Value>();
}

RangeResult copiedRows(const RangeResult& rows) {
	return RangeResult(static_cast<const RangeResultRef&>(rows));
}

Key copiedKey(const Key& key) {
	return Key(key.contents());
}

template <class T, class Stored>
Future<T> kept(Stored stored, T (*copy)(const T&)) {
	return holdWhile(stored, map(safeThreadFutureToFuture(stored), copy));
}

template <class T, class Stored>
class Deferred final : public CrustaceanDeferredRead<T> {
public:
	Deferred(Stored stored, T (*copy)(const T&)) : stored(stored), copy(copy) {}
	Future<T> claim() override { return kept<T>(stored, copy); }

private:
	Stored stored;
	T (*const copy)(const T&);
};

template <class Owner>
class Begun final : public CrustaceanBackupTransaction {
public:
	explicit Begun(Owner transaction) : transaction(std::move(transaction)) {}

	ReadYourWritesTransaction* readYourWrites() override { return readYourWritesOf(*transaction); }
	Transaction& native() override { return nativeOf(*transaction); }
	void setOption(FDBTransactionOptions::Option option, Optional<StringRef> value) override {
		transaction->setOption(option, value);
	}
	void debugTransaction(UID id) override { transaction->debugTransaction(id); }
	Future<Optional<Value>> get(const Key& key) override { return transaction->get(key); }
	Future<Optional<Value>> glance(const Key& key) override { return transaction->get(key, Snapshot::True); }
	Future<Optional<Value>> property(const Key& key) override {
		return kept<Optional<Value>>(transaction->get(key), &copied);
	}
	Future<RangeResult> properties(const KeyRange& range, int limit) override {
		return kept<RangeResult>(transaction->getRange(range, limit), &copiedRows);
	}
	Future<RangeResult> properties(const KeySelector& begin,
	                               const KeySelector& end,
	                               GetRangeLimits limits,
	                               Snapshot snapshot,
	                               Reverse reverse) override {
		return kept<RangeResult>(transaction->getRange(begin, end, limits, snapshot, reverse), &copiedRows);
	}
	CrustaceanDeferred* defer(const Key& key) override {
		return new Deferred<Optional<Value>, Future<Optional<Value>>>(transaction->get(key), &copied);
	}
	CrustaceanDeferredRows* defer(const KeyRange& range, int limit) override {
		return new Deferred<RangeResult, Future<RangeResult>>(transaction->getRange(range, limit), &copiedRows);
	}
	Future<RangeResult> getRange(const KeyRange& range, int limit) override {
		return transaction->getRange(range, limit);
	}
	Future<RangeResult> getRange(const KeySelector& begin,
	                             const KeySelector& end,
	                             GetRangeLimits limits,
	                             Snapshot snapshot,
	                             Reverse reverse) override {
		return transaction->getRange(begin, end, limits, snapshot, reverse);
	}
	Future<Key> getKey(const KeySelector& selector, Snapshot snapshot) override {
		return transaction->getKey(selector, snapshot);
	}
	Future<Version> getReadVersion() override { return transaction->getReadVersion(); }
	Future<int64_t> estimatedBytes(const KeyRange& range) override {
		ASSERT(readYourWrites());
		return readYourWrites()->getEstimatedRangeSizeBytes(range);
	}
	Future<Void> watch(const Key& key) override { return watchKey(*transaction, key); }
	void set(KeyRef key, ValueRef value) override { transaction->set(key, value); }
	void add(KeyRef key, ValueRef amount) override { transaction->atomicOp(key, amount, MutationRef::AddValue); }
	void stamp(KeyRef key, ValueRef value) override {
		transaction->atomicOp(key, value, MutationRef::SetVersionstampedValue);
	}
	void append(KeyRef key, ValueRef value) override {
		transaction->atomicOp(key, value, MutationRef::AppendIfFits);
	}
	void clear(KeyRangeRef range) override { transaction->clear(range); }
	void erase(KeyRef key) override { transaction->clear(key); }
	void addReadConflictRange(KeyRangeRef range) override { transaction->addReadConflictRange(range); }
	void addWriteConflictRange(KeyRangeRef range) override { transaction->addWriteConflictRange(range); }
	Future<Void> commit() override { return transaction->commit(); }
	Future<Void> commitWith(bool deceptive) override { return buggifiedCommit(&*transaction, deceptive); }
	Version getCommittedVersion() override { return transaction->getCommittedVersion(); }
	Future<Void> onError(const Error& error) override { return transaction->onError(error); }
	void reset() override { transaction->reset(); }
	void renew() override { renewed(*transaction); }
	void widen() override { widened(nativeOf(*transaction)); }

private:
	Owner transaction;
};

class Threaded final : public CrustaceanBackupTransaction {
public:
	explicit Threaded(Reference<ITransaction> transaction) : transaction(transaction) {}

	ReadYourWritesTransaction* readYourWrites() override { UNREACHABLE(); }
	Transaction& native() override { UNREACHABLE(); }
	ITransaction* threaded() override { return transaction.getPtr(); }
	void setOption(FDBTransactionOptions::Option option, Optional<StringRef> value) override {
		transaction->setOption(option, value);
	}
	void debugTransaction(UID) override { UNREACHABLE(); }
	Future<Optional<Value>> get(const Key& key) override { return kept<Optional<Value>>(transaction->get(key, false), &copied); }
	Future<Optional<Value>> glance(const Key& key) override { return kept<Optional<Value>>(transaction->get(key, true), &copied); }
	Future<Optional<Value>> property(const Key& key) override { return get(key); }
	Future<RangeResult> properties(const KeyRange& range, int limit) override { return getRange(range, limit); }
	Future<RangeResult> properties(const KeySelector& begin,
	                               const KeySelector& end,
	                               GetRangeLimits limits,
	                               Snapshot snapshot,
	                               Reverse reverse) override {
		return getRange(begin, end, limits, snapshot, reverse);
	}
	CrustaceanDeferred* defer(const Key& key) override {
		return new Deferred<Optional<Value>, ThreadFuture<Optional<Value>>>(transaction->get(key, false), &copied);
	}
	CrustaceanDeferredRows* defer(const KeyRange& range, int limit) override {
		return new Deferred<RangeResult, ThreadFuture<RangeResult>>(transaction->getRange(range, limit), &copiedRows);
	}
	Future<RangeResult> getRange(const KeyRange& range, int limit) override {
		return kept<RangeResult>(transaction->getRange(range, limit), &copiedRows);
	}
	Future<RangeResult> getRange(const KeySelector& begin,
	                             const KeySelector& end,
	                             GetRangeLimits limits,
	                             Snapshot snapshot,
	                             Reverse reverse) override {
		return kept<RangeResult>(transaction->getRange(begin, end, limits, snapshot, reverse), &copiedRows);
	}
	Future<Key> getKey(const KeySelector& selector, Snapshot snapshot) override {
		return kept<Key>(transaction->getKey(selector, snapshot), &copiedKey);
	}
	Future<Version> getReadVersion() override { return safeThreadFutureToFuture(transaction->getReadVersion()); }
	Future<int64_t> estimatedBytes(const KeyRange& range) override {
		return safeThreadFutureToFuture(transaction->getEstimatedRangeSizeBytes(range));
	}
	Future<Void> watch(const Key& key) override { return safeThreadFutureToFuture(transaction->watch(key)); }
	void set(KeyRef key, ValueRef value) override { transaction->set(key, value); }
	void add(KeyRef key, ValueRef amount) override { transaction->atomicOp(key, amount, MutationRef::AddValue); }
	void stamp(KeyRef key, ValueRef value) override {
		transaction->atomicOp(key, value, MutationRef::SetVersionstampedValue);
	}
	void append(KeyRef key, ValueRef value) override {
		transaction->atomicOp(key, value, MutationRef::AppendIfFits);
	}
	void clear(KeyRangeRef range) override { transaction->clear(range); }
	void erase(KeyRef key) override { transaction->clear(key); }
	void addReadConflictRange(KeyRangeRef range) override { transaction->addReadConflictRange(range); }
	void addWriteConflictRange(KeyRangeRef range) override { transaction->addWriteConflictRange(range); }
	Future<Void> commit() override { return safeThreadFutureToFuture(transaction->commit()); }
	Future<Void> commitWith(bool deceptive) override { return buggifiedCommit(transaction, deceptive); }
	Version getCommittedVersion() override { return transaction->getCommittedVersion(); }
	Future<Void> onError(const Error& error) override { return safeThreadFutureToFuture(transaction->onError(error)); }
	void reset() override { transaction->reset(); }
	void renew() override { transaction->reset(); }
	void widen() override { UNREACHABLE(); }

private:
	Reference<ITransaction> transaction;
};

KeyRange toRange(const CrustaceanSpan& span) {
	return KeyRange(KeyRangeRef(toRef(span.begin), toRef(span.end)));
}

} // namespace

struct CrustaceanTraceId {
	uint64_t part[2];
};

struct CrustaceanOperationPair {
	CrustaceanOperation *first, *second;
};
struct CrustaceanBackupRow {
	CrustaceanKey key, value;
};
struct CrustaceanBackupSelector {
	CrustaceanKey key;
	int32_t after;
	int32_t offset;
};
struct CrustaceanBackupSelection {
	CrustaceanBackupSelector begin, end;
	int32_t rows;
	int32_t bytes;
	int32_t leastRows;
	int32_t snapshot;
	int32_t reverse;
};

static KeySelector toSelector(const CrustaceanBackupSelector& selector) {
	return KeySelector(KeySelectorRef(toRef(selector.key), selector.after, selector.offset));
}

CrustaceanBackupTransaction* toBackupTransaction(Transaction* transaction) {
	return new Begun<Transaction*>(transaction);
}
CrustaceanBackupTransaction* toBackupTransaction(const Reference<ReadYourWritesTransaction>& transaction) {
	return new Begun<Reference<ReadYourWritesTransaction>>(transaction);
}
CrustaceanBackupTransaction* toBackupTransaction(const Reference<ITransaction>& transaction) {
	return new Threaded(transaction);
}
CrustaceanBackupTransaction* toBackupTransaction(ReadYourWritesTransaction* transaction) {
	return new Begun<ReadYourWritesTransaction*>(transaction);
}
CrustaceanBackupTransaction* toBackupTransaction(ITransaction* transaction) {
	return toBackupTransaction(Reference<ITransaction>::addRef(transaction));
}
Reference<ITransaction> toThreaded(CrustaceanBackupTransaction* transaction) {
	return Reference<ITransaction>::addRef(transaction->threaded());
}
Transaction& nativeTransaction(CrustaceanBackupTransaction* transaction) {
	return transaction->native();
}
Transaction& toNative(CrustaceanBackupTransaction* transaction) {
	return transaction->native();
}
Reference<ReadYourWritesTransaction> toReadYourWrites(CrustaceanBackupTransaction* transaction) {
	return Reference<ReadYourWritesTransaction>::addRef(transaction->readYourWrites());
}

FDBTransactionOptions::Option crustaceanOption(int32_t privilege) {
	constexpr FDBTransactionOptions::Option options[] = { FDBTransactionOptions::PRIORITY_SYSTEM_IMMEDIATE,
		                                                  FDBTransactionOptions::ACCESS_SYSTEM_KEYS,
		                                                  FDBTransactionOptions::LOCK_AWARE,
		                                                  FDBTransactionOptions::READ_SYSTEM_KEYS,
		                                                  FDBTransactionOptions::READ_LOCK_AWARE,
		                                                  FDBTransactionOptions::PRIORITY_BATCH,
		                                                  FDBTransactionOptions::COMMIT_ON_FIRST_PROXY,
		                                                  FDBTransactionOptions::NEXT_WRITE_NO_WRITE_CONFLICT_RANGE,
		                                                  FDBTransactionOptions::USE_PROVISIONAL_PROXIES,
		                                                  FDBTransactionOptions::CAUSAL_WRITE_RISKY,
		                                                  FDBTransactionOptions::RAW_ACCESS,
		                                                  FDBTransactionOptions::SPECIAL_KEY_SPACE_ENABLE_WRITES,
		                                                  FDBTransactionOptions::CAUSAL_READ_RISKY,
		                                                  FDBTransactionOptions::INITIALIZE_NEW_DATABASE };
	return options[privilege];
}

extern "C" {

void crustacean_database_retain(DatabaseContext* database) {
	database->addref();
}
void crustacean_database_release(DatabaseContext* database) {
	database->delref();
}

CrustaceanBackupTransaction* crustacean_transaction_begin(DatabaseContext* context, int32_t readsItsWrites) {
	Database database(Reference<DatabaseContext>::addRef(context));
	return readsItsWrites ? toBackupTransaction(makeReference<ReadYourWritesTransaction>(database))
	                      : new Begun<std::unique_ptr<Transaction>>(std::make_unique<Transaction>(database));
}
void crustacean_transaction_discard_unbound(int32_t readsItsWrites) {
	if (readsItsWrites) {
		ReadYourWritesTransaction unbound;
	} else {
		Transaction unbound;
	}
}
void crustacean_transaction_end(CrustaceanBackupTransaction* transaction) {
	delete transaction;
}
void crustacean_transaction_end_span(CrustaceanBackupTransaction* transaction) {
	crustaceanEndSpan(transaction->native());
}
CrustaceanOutcome crustacean_transaction_claim(CrustaceanBackupTransaction* transaction, int32_t privilege) {
	return attempted([&] { transaction->setOption(crustaceanOption(privilege)); });
}
CrustaceanOutcome crustacean_transaction_choose(CrustaceanBackupTransaction* transaction,
                                                int32_t option,
                                                const CrustaceanKey* value) {
	return attempted([&] {
		transaction->setOption(FDBTransactionOptions::Option(option),
		                       value ? Optional<StringRef>(toRef(*value)) : Optional<StringRef>());
	});
}
CrustaceanOutcome crustacean_transaction_erase(CrustaceanBackupTransaction* transaction, CrustaceanKey key) {
	return attempted([&] { transaction->erase(toRef(key)); });
}
CrustaceanOutcome crustacean_transaction_trace(CrustaceanBackupTransaction* transaction, CrustaceanTraceId id) {
	return attempted([&] { transaction->debugTransaction(UID(id.part[0], id.part[1])); });
}
CrustaceanOperation* crustacean_transaction_get(CrustaceanBackupTransaction* transaction, CrustaceanKey key) {
	return toOperation(guarded([&] { return transaction->get(Key(toRef(key))); }));
}
CrustaceanOperation* crustacean_transaction_glance(CrustaceanBackupTransaction* transaction, CrustaceanKey key) {
	return toOperation(guarded([&] { return transaction->glance(Key(toRef(key))); }));
}
CrustaceanOperation* crustacean_transaction_property(CrustaceanBackupTransaction* transaction, CrustaceanKey key) {
	return toOperation(guarded([&] { return transaction->property(Key(toRef(key))); }));
}
CrustaceanDeferred* crustacean_transaction_defer(CrustaceanBackupTransaction* transaction, CrustaceanKey key) {
	return transaction->defer(Key(toRef(key)));
}
CrustaceanOperation* crustacean_deferred_claim(CrustaceanDeferred* deferred) {
	return toOperation(guarded([&] { return deferred->claim(); }));
}
void crustacean_deferred_drop(CrustaceanDeferred* deferred) {
	delete deferred;
}
CrustaceanDeferredRows* crustacean_transaction_defer_rows(CrustaceanBackupTransaction* transaction,
                                                          CrustaceanSpan span,
                                                          int32_t rows) {
	return transaction->defer(toRange(span), rows);
}
CrustaceanOperation* crustacean_deferred_rows_claim(CrustaceanDeferredRows* deferred) {
	return toOperation(guarded([&] { return deferred->claim(); }));
}
void crustacean_deferred_rows_drop(CrustaceanDeferredRows* deferred) {
	delete deferred;
}
CrustaceanOperation* crustacean_transaction_commit_with(CrustaceanBackupTransaction* transaction, int32_t deceptive) {
	return toOperation(guarded([&] { return transaction->commitWith(deceptive); }));
}
CrustaceanOperation* crustacean_transaction_scan(CrustaceanBackupTransaction* transaction, CrustaceanSpan span, int32_t rows) {
	return toOperation(guarded([&] { return transaction->getRange(toRange(span), rows); }));
}
CrustaceanOperation* crustacean_transaction_properties(CrustaceanBackupTransaction* transaction,
                                                       CrustaceanSpan span,
                                                       int32_t rows) {
	return toOperation(guarded([&] { return transaction->properties(toRange(span), rows); }));
}
CrustaceanOperationPair crustacean_transaction_paired_properties(CrustaceanBackupTransaction* transaction,
                                                                 CrustaceanSpan first,
                                                                 CrustaceanSpan second,
                                                                 int32_t rows) {
	const std::unique_ptr<CrustaceanDeferredRows> firstRows(transaction->defer(toRange(first), rows));
	const std::unique_ptr<CrustaceanDeferredRows> secondRows(transaction->defer(toRange(second), rows));
	return { crustacean_deferred_rows_claim(firstRows.get()), crustacean_deferred_rows_claim(secondRows.get()) };
}
CrustaceanOperation* crustacean_transaction_select(CrustaceanBackupTransaction* transaction,
                                                   const CrustaceanBackupSelection* selection) {
	return toOperation(guarded([&] {
		GetRangeLimits limits(selection->rows, selection->bytes);
		limits.minRows = selection->leastRows;
		return transaction->getRange(toSelector(selection->begin),
		                             toSelector(selection->end),
		                             limits,
		                             Snapshot(selection->snapshot != 0),
		                             Reverse(selection->reverse != 0));
	}));
}
CrustaceanOperation* crustacean_transaction_select_properties(CrustaceanBackupTransaction* transaction,
                                                   const CrustaceanBackupSelection* selection) {
	return toOperation(guarded([&] {
		GetRangeLimits limits(selection->rows, selection->bytes);
		limits.minRows = selection->leastRows;
		return transaction->properties(toSelector(selection->begin),
		                               toSelector(selection->end),
		                               limits,
		                               Snapshot(selection->snapshot != 0),
		                               Reverse(selection->reverse != 0));
	}));
}
CrustaceanOperation* crustacean_transaction_resolve(CrustaceanBackupTransaction* transaction,
                                                    CrustaceanBackupSelector selector,
                                                    int32_t snapshot) {
	return toOperation(guarded([&] { return transaction->getKey(toSelector(selector), Snapshot(snapshot != 0)); }));
}
CrustaceanOperation* crustacean_transaction_estimate(CrustaceanBackupTransaction* transaction, CrustaceanSpan range) {
	return toOperation(guarded([&] { return transaction->estimatedBytes(KeyRange(toRange(range))); }));
}
CrustaceanOperation* crustacean_transaction_read_version(CrustaceanBackupTransaction* transaction) {
	return toOperation(guarded([&] { return transaction->getReadVersion(); }));
}
CrustaceanOperation* crustacean_transaction_watch(CrustaceanBackupTransaction* transaction, CrustaceanKey key) {
	return toOperation(guarded([&] { return transaction->watch(Key(toRef(key))); }));
}
CrustaceanOutcome crustacean_transaction_set(CrustaceanBackupTransaction* transaction, CrustaceanKey key, CrustaceanKey value) {
	return attempted([&] { transaction->set(toRef(key), toRef(value)); });
}
CrustaceanOutcome crustacean_transaction_add(CrustaceanBackupTransaction* transaction, CrustaceanKey key, int64_t amount) {
	return attempted([&] { transaction->add(toRef(key), BinaryWriter::toValue(amount, Unversioned())); });
}
CrustaceanOutcome crustacean_transaction_stamp(CrustaceanBackupTransaction* transaction,
                                               CrustaceanKey key,
                                               CrustaceanKey value) {
	return attempted([&] { transaction->stamp(toRef(key), toRef(value)); });
}
CrustaceanOutcome crustacean_transaction_append(CrustaceanBackupTransaction* transaction,
                                                CrustaceanKey key,
                                                CrustaceanKey value) {
	return attempted([&] { transaction->append(toRef(key), toRef(value)); });
}
CrustaceanOutcome crustacean_transaction_clear(CrustaceanBackupTransaction* transaction, CrustaceanSpan span) {
	return attempted([&] { transaction->clear(toRange(span)); });
}
CrustaceanOutcome crustacean_transaction_guard_reads(CrustaceanBackupTransaction* transaction, CrustaceanSpan span) {
	return attempted([&] { transaction->addReadConflictRange(toRange(span)); });
}
CrustaceanOutcome crustacean_transaction_guard_writes(CrustaceanBackupTransaction* transaction, CrustaceanSpan span) {
	return attempted([&] { transaction->addWriteConflictRange(toRange(span)); });
}
CrustaceanOperation* crustacean_transaction_commit(CrustaceanBackupTransaction* transaction) {
	return toOperation(guarded([&] { return transaction->commit(); }));
}
int64_t crustacean_transaction_committed_version(CrustaceanBackupTransaction* transaction) {
	return transaction->getCommittedVersion();
}
CrustaceanOperation* crustacean_transaction_recover(CrustaceanBackupTransaction* transaction, CrustaceanOutcome outcome) {
	return toOperation(guarded([&] { return transaction->onError(toError(outcome)); }));
}
CrustaceanOutcome crustacean_transaction_reset(CrustaceanBackupTransaction* transaction) {
	return attempted([&] { transaction->reset(); });
}
void crustacean_replica_widen(CrustaceanBackupTransaction* transaction) {
	transaction->widen();
}
CrustaceanOutcome crustacean_transaction_renew(CrustaceanBackupTransaction* transaction) {
	return attempted([&] { transaction->renew(); });
}

size_t crustacean_rows_count(const RangeResult* rows) {
	return rows->size();
}
int32_t crustacean_rows_more(const RangeResult* rows) {
	return rows->more;
}
CrustaceanBackupRow crustacean_rows_at(const RangeResult* rows, size_t index) {
	const KeyValueRef& row = (*rows)[index];
	return { toCrustacean(row.key), toCrustacean(row.value) };
}
void crustacean_rows_drop(RangeResult* rows) {
	delete rows;
}
}
